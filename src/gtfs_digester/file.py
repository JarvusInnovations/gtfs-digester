"""GTFSFile: holds a canonical Arrow table and computes per-file fingerprint.

All data stays as strings in Arrow. Numeric casting is only done temporarily for sorting.
Supports both known files (with schema) and unknown files (preserved verbatim with
lexicographic sorting).
"""

from __future__ import annotations

import csv
import io
import re
import warnings
from collections.abc import Iterator

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv

from .fingerprint import hash_chunks
from .normalize import normalize_table
from .schema import FileSchema


class GTFSFile:
    """Represents a single canonicalized GTFS file.

    For known files (with a FileSchema), columns are reordered per spec,
    unknown columns are preserved after spec columns in alphabetical order,
    and rows are sorted by primary key.

    For unknown files (no schema), all columns are preserved in alphabetical
    order and rows are sorted lexicographically.
    """

    def __init__(self, filename: str, table: pa.Table, schema: FileSchema | None = None) -> None:
        self._filename = filename
        self._schema = schema
        self._table = table
        self._hash: str | None = None

    @property
    def schema(self) -> FileSchema | None:
        return self._schema

    @property
    def table(self) -> pa.Table:
        return self._table

    @property
    def filename(self) -> str:
        return self._filename

    @property
    def row_count(self) -> int:
        return self._table.num_rows

    @property
    def columns(self) -> list[str]:
        return self._table.column_names

    @staticmethod
    def from_csv_bytes(
        filename: str,
        data: bytes,
        schema: FileSchema | None = None,
    ) -> GTFSFile:
        """Parse CSV bytes into a canonical GTFSFile.

        If schema is provided (known file):
        1. Reorder columns: spec order first, then unknown columns alphabetically
        2. Normalize values
        3. Sort by primary key
        4. Validate primary key uniqueness

        If schema is None (unknown file):
        1. Sort columns alphabetically
        2. Normalize values (whitespace only, no time zero-padding)
        3. Sort rows lexicographically

        The bytes are read in place, never copied whole. The caller's reference
        keeps them alive for the whole parse; from_zip and from_directory hold
        no reference of their own, so there each file's bytes are released as
        soon as pyarrow has parsed them.
        """
        return _file_from_csv(filename, [data], schema)

    @staticmethod
    def from_arrow_table(
        filename: str,
        table: pa.Table,
        schema: FileSchema | None = None,
    ) -> GTFSFile:
        """Build a canonical GTFSFile from a string-per-column Arrow table.

        Runs the same column-ordering + normalization + PK sort as from_csv_bytes
        but avoids the CSV serialize/parse round-trip. This is the fast path for
        callers that already have GTFS data as Arrow (e.g. from a polars
        DataFrame via `df.to_arrow()`).

        All columns must be of type `pa.string()` (GTFS convention — all fields
        are strings until interpreted).
        """
        return _canonical_file(filename, [table], schema)

    def fingerprint_hash(self) -> str:
        """Compute the BLAKE3 hash of this file's canonical CSV serialization.

        The canonical CSV is hashed as it streams, a slice of rows at a time,
        so the whole serialization is never held in memory.
        """
        if self._hash is None:
            self._hash = hash_chunks(self.iter_canonical_csv())
        return self._hash

    def iter_canonical_csv(self) -> Iterator[bytes | memoryview]:
        """Yield the canonical CSV serialization in pieces (see to_canonical_csv)."""
        return _iter_canonical_csv(self._table)

    def to_canonical_csv(self) -> bytes:
        """Serialize to canonical CSV: QUOTE_MINIMAL, LF line endings, no trailing newline.

        The dialect is the one Python's ``csv.writer(lineterminator="\n",
        quoting=csv.QUOTE_MINIMAL)`` writes; the README's "Canonical CSV"
        section states it rule by rule.
        """
        return b"".join(self.iter_canonical_csv())


# Rows serialized per slice. Bounds the polars copy of the table held at once.
CANONICAL_CSV_CHUNK_ROWS = 200_000


def _iter_canonical_csv(table: pa.Table) -> Iterator[bytes | memoryview]:
    """Stream canonical CSV bytes from an Arrow table without Python row objects.

    The header row is written by Python's csv.writer, as the reference writes
    it, so column names come out exactly (polars would rename an empty name to
    ``column_N``). The data rows go through polars'
    ``write_csv(quote_style="necessary", include_header=False)`` one zero-copy
    slice of the Arrow table at a time. Polars quotes a field exactly when
    Python's csv.writer does (it contains a comma, a double quote, CR or LF),
    with one difference: polars writes an empty string as ``""`` and a null as
    nothing, while csv.writer writes an empty string as nothing unless it is the
    only field in the row. So in tables with more than one column empty strings
    become null before writing, and in single-column tables nulls become empty
    strings. The final line terminator is dropped.
    """
    if table.num_columns == 0:
        return
    if not _is_streamable(table):
        yield _reference_canonical_csv(table)
        return

    header = io.StringIO()
    csv.writer(header, lineterminator="\n", quoting=csv.QUOTE_MINIMAL).writerow(table.column_names)
    yield header.getvalue()[:-1].encode("utf-8")

    # Positional names keep polars from renaming or rejecting empty and
    # repeated names (repeated names reach here only through the GTFSFile
    # constructor), so those tables stream the reference bytes; string_view columns become large_string because polars
    # cannot import chunked string_view arrays reliably.
    table = table.rename_columns([f"c{i}" for i in range(table.num_columns)])
    if any(pa.types.is_string_view(t) for t in table.schema.types):
        table = table.cast(
            pa.schema(
                [
                    pa.field(f.name, pa.large_string() if pa.types.is_string_view(f.type) else f.type)
                    for f in table.schema
                ]
            )
        )

    multi_column = table.num_columns > 1
    for offset in range(0, table.num_rows, CANONICAL_CSV_CHUNK_ROWS):
        part = pl.from_arrow(table.slice(offset, CANONICAL_CSV_CHUNK_ROWS), rechunk=False)
        assert isinstance(part, pl.DataFrame)
        if multi_column:
            part = part.with_columns(pl.all().replace("", None))
        else:
            part = part.fill_null("")
        buf = io.BytesIO()
        part.write_csv(buf, include_header=False, quote_style="necessary", line_terminator="\n")
        del part
        data = buf.getbuffer()
        if not data:
            continue
        yield b"\n"
        # Every slice ends with the line terminator; hold it back so the
        # serialization has no trailing newline.
        yield data[:-1] if data[-1:] == b"\n" else data


def _is_streamable(table: pa.Table) -> bool:
    """True when the streamed writer reproduces the reference bytes for this table.

    The streamed writer handles tables whose columns are all strings, which is
    every table GTFSFile builds; anything else uses the reference serializer.
    """
    return all(
        pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t)
        for t in table.schema.types
    )


def _reference_canonical_csv(table: pa.Table) -> bytes:
    """Canonical CSV through Python's csv.writer: the reference serializer.

    Defines the canonical bytes. Used for tables the streamed writer does not
    handle and by the tests as the oracle; it builds Python lists of every
    column, so it is slow and memory-heavy on large tables.
    """
    output = io.StringIO()
    writer = csv.writer(output, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)

    writer.writerow(table.column_names)

    col_lists = [table.column(i).to_pylist() for i in range(table.num_columns)]
    for i in range(table.num_rows):
        writer.writerow(val if val is not None else "" for val in (cols[i] for cols in col_lists))

    result = output.getvalue()
    if result.endswith("\n"):
        result = result[:-1]

    return result.encode("utf-8")


_BOM = b"\xef\xbb\xbf"

# The bytes bytes.strip() removes: ASCII space, tab, LF, CR, VT and FF.
_WHITESPACE = b" \t\n\r\x0b\x0c"
_NON_WHITESPACE = re.compile(rb"[^ \t\n\r\x0b\x0c]")


def _file_from_csv(filename: str, contents: list[bytes], schema: FileSchema | None) -> GTFSFile:
    """Parse one CSV file's bytes into a canonical GTFSFile (see from_csv_bytes).

    ``contents`` is a one-item list holding the bytes. They are taken out of the
    list, so the caller keeps no reference of its own, and they are released as
    soon as pyarrow has parsed them, before canonicalization. The bytes are read
    in place: the BOM, the empty-file check and the header row use offsets into
    them, never a stripped or sliced copy of the whole file.
    """
    data = contents.pop()
    start = len(_BOM) if data.startswith(_BOM) else 0

    # Empty or header-only file (no LF between the first and last
    # non-whitespace bytes): an empty table, not canonicalized.
    match = _NON_WHITESPACE.search(data, start)
    if match is None:
        return GTFSFile(filename=filename, table=pa.table({}), schema=schema)
    first = match.start()
    del match  # a match object keeps a reference to the bytes
    end = len(data)
    while data[end - 1] in _WHITESPACE:
        end -= 1
    headers = _get_csv_headers(data, start)
    if data.find(b"\n", first, end) == -1:
        empty_table = pa.table({h: pa.array([], type=pa.string()) for h in headers})
        return GTFSFile(filename=filename, table=empty_table, schema=schema)

    # Parse CSV — all values as strings. The parsed table holds no reference
    # to the bytes, so they are freed here.
    buffer = pa.py_buffer(data)
    if start:
        buffer = buffer.slice(start)
    tables = [
        pyarrow.csv.read_csv(
            pa.BufferReader(buffer),
            convert_options=pyarrow.csv.ConvertOptions(
                strings_can_be_null=False,
                column_types={col: pa.string() for col in headers},
            ),
        )
    ]
    del data, buffer
    return _canonical_file(filename, tables, schema)


def _canonical_file(filename: str, tables: list[pa.Table], schema: FileSchema | None) -> GTFSFile:
    """Canonicalize a string-per-column Arrow table (see from_arrow_table).

    ``tables`` is a one-item list holding the table; it is taken out of the
    list so that, when the caller keeps no reference either, the input table is
    released once its values are normalized and the normalized table once the
    rows are sorted. At most two full copies of the table are held at once.
    """
    table = tables.pop()

    # Validate + normalize column types. Accept pa.string(),
    # pa.large_string() (polars `to_arrow()`) and pa.string_view() (the
    # polars Arrow stream export); reject other types since GTFS fields
    # are strings until interpreted.
    cast_needed = False
    for field in table.schema:
        if pa.types.is_large_string(field.type) or pa.types.is_string_view(field.type):
            cast_needed = True
        elif not pa.types.is_string(field.type):
            raise TypeError(
                f"from_arrow_table expects all columns to be pa.string() "
                f"or pa.large_string(), got {field.type} for column "
                f"{field.name!r} in {filename}. Convert typed columns "
                f"to strings before calling."
            )
    if cast_needed:
        target_schema = pa.schema([pa.field(f.name, pa.string()) for f in table.schema])
        table = table.cast(target_schema)

    # Short-circuit truly empty tables — matches from_csv_bytes behavior
    if table.num_columns == 0:
        return GTFSFile(filename=filename, table=table, schema=schema)

    # Strip column name whitespace
    clean_names = [name.strip() for name in table.column_names]
    if clean_names != table.column_names:
        arrays = [table.column(i) for i in range(table.num_columns)]
        table = pa.table(dict(zip(clean_names, arrays)))

    if schema is not None:
        table = _normalize_known_file(table, schema)
        table = _sort_by_primary_key(table, schema)
        # Warn on duplicate primary keys (real feeds often violate PK constraints)
        if schema.primary_key:
            _check_unique_keys(table, schema)
    else:
        table = _normalize_unknown_file(table)
        table = _sort_unknown_file(table)

    return GTFSFile(filename=filename, table=table, schema=schema)


def _get_csv_headers(data: bytes, start: int = 0) -> list[str]:
    """Extract CSV header names from raw bytes, reading the first line from ``start``."""
    end = data.find(b"\n", start)
    first_line = data[start:end if end != -1 else len(data)].rstrip(b"\r")
    reader = csv.reader([first_line.decode("utf-8")])
    return [h.strip() for h in next(reader)]


def _normalize_known_file(table: pa.Table, schema: FileSchema) -> pa.Table:
    """Reorder the columns of a file with a known schema (unknowns preserved) and normalize values."""
    input_cols = set(table.column_names)
    known_cols = set(schema.columns)

    # Spec columns in spec order (only those present in input)
    ordered = [c for c in schema.columns if c in input_cols]

    # Unknown columns alphabetically after spec columns
    unknown = sorted(input_cols - known_cols)
    if unknown:
        warnings.warn(
            f"Preserving unknown columns in {schema.filename}: {unknown}"
        )

    table = table.select(ordered + unknown)

    # Replace nulls with empty string
    new_arrays = {}
    for name in table.column_names:
        col = table.column(name)
        if col.null_count > 0:
            col = pc.if_else(pc.is_null(col), "", col)
        new_arrays[name] = col
    table = pa.table(new_arrays)

    # Normalize values
    return normalize_table(table)


def _normalize_unknown_file(table: pa.Table) -> pa.Table:
    """Sort the columns of a file with no known schema alphabetically and normalize values."""
    # Sort columns alphabetically
    table = table.select(sorted(table.column_names))

    # Replace nulls with empty string
    new_arrays = {}
    for name in table.column_names:
        col = table.column(name)
        if col.null_count > 0:
            col = pc.if_else(pc.is_null(col), "", col)
        new_arrays[name] = col
    table = pa.table(new_arrays)

    # Normalize (whitespace only — no time zero-padding for unknown files)
    return normalize_table(table, time_columns=frozenset())


def _sort_unknown_file(table: pa.Table) -> pa.Table:
    """Sort all rows of a file with no known schema lexicographically by all columns."""
    if table.num_rows > 0 and table.num_columns > 0:
        sort_keys = [(col, "ascending") for col in table.column_names]
        table = table.sort_by(sort_keys)

    return table


def _sort_by_primary_key(table: pa.Table, schema: FileSchema) -> pa.Table:
    """Sort table by primary key, using numeric comparison for numeric sort columns."""
    if not schema.primary_key:
        return table

    # Add temporary sort keys for numeric columns
    temp_cols = []
    for col_name, col_type in schema.numeric_sort_columns.items():
        if col_name in table.column_names:
            sort_key_name = f"_sort_{col_name}"
            sort_key = pc.cast(table[col_name], col_type)
            table = table.append_column(sort_key_name, sort_key)
            temp_cols.append(sort_key_name)

    # Build sort specification: PK columns first (only those present), then remaining
    sort_keys = []
    present_pk = [col for col in schema.primary_key if col in table.column_names]
    for col in present_pk:
        if col in schema.numeric_sort_columns and f"_sort_{col}" in table.column_names:
            sort_keys.append((f"_sort_{col}", "ascending"))
        else:
            sort_keys.append((col, "ascending"))

    all_cols = [c for c in table.column_names if not c.startswith("_sort_")]
    for col in all_cols:
        if col not in present_pk:
            if col in schema.numeric_sort_columns and f"_sort_{col}" in table.column_names:
                sort_keys.append((f"_sort_{col}", "ascending"))
            else:
                sort_keys.append((col, "ascending"))

    table = table.sort_by(sort_keys)

    # Drop temporary columns
    if temp_cols:
        table = table.drop(temp_cols)

    return table


def _check_unique_keys(table: pa.Table, schema: FileSchema) -> None:
    """Warn if duplicate primary keys exist. Real feeds often violate PK constraints.

    Uses a polars hashed-group-by for multi-column PKs and pyarrow's count_distinct
    for single-column PKs. Both are vectorized — no Python row loops.
    """
    present_pk = [col for col in schema.primary_key if col in table.column_names]
    if not present_pk:
        return

    if len(present_pk) == 1:
        col = table.column(present_pk[0])
        n_unique = pc.count_distinct(col).as_py()
        if n_unique < table.num_rows:
            warnings.warn(
                f"Duplicate primary keys in {schema.filename} "
                f"(column: {present_pk[0]}): "
                f"{table.num_rows} rows but only {n_unique} unique keys"
            )
    else:
        import polars as pl
        df = pl.from_arrow(table.select(present_pk))
        n_unique = df.n_unique()
        if n_unique < table.num_rows:
            # Find one duplicated row for a useful warning message
            dup_mask = df.is_duplicated()
            if dup_mask.any():
                first_dup = df.filter(dup_mask).row(0, named=True)
                warnings.warn(
                    f"Duplicate primary key in {schema.filename}: {first_dup}"
                )
                return  # warn once per file, not per duplicate
            seen.add(key)
