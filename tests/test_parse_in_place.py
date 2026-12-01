"""The CSV parse reads each file's bytes in place and gives 0.5.0's results.

GTFSFile.from_csv_bytes and GTFSArchive.from_zip no longer hold a stripped or
sliced copy of each file's bytes. These tests compare the parse with the 0.5.0
logic (kept below as the oracle) on the inputs where the offsets replace a copy:
BOMs, empty and whitespace-only files, header-only files, and every whitespace
byte bytes.strip() removes.
"""

from __future__ import annotations

import csv
import io
import sys
import warnings
import zipfile

import pyarrow as pa
import pyarrow.csv
import pytest

from gtfs_digester import GTFSArchive, GTFSFile, get_schema
from gtfs_digester.file import _file_from_csv, _get_csv_headers


def _from_csv_bytes_0_5_0(filename: str, data: bytes, schema) -> GTFSFile:
    """GTFSFile.from_csv_bytes as gtfs-digester 0.5.0 wrote it (copies the bytes)."""
    if data.startswith(b"\xef\xbb\xbf"):
        data = data[3:]
    stripped = data.strip()
    if not stripped or b"\n" not in stripped:
        if stripped:
            first_line = data.split(b"\n", 1)[0].rstrip(b"\r")
            headers = [h.strip() for h in next(csv.reader([first_line.decode("utf-8")]))]
            empty_table = pa.table({h: pa.array([], type=pa.string()) for h in headers})
        else:
            empty_table = pa.table({})
        return GTFSFile(filename=filename, table=empty_table, schema=schema)
    first_line = data.split(b"\n", 1)[0].rstrip(b"\r")
    headers = [h.strip() for h in next(csv.reader([first_line.decode("utf-8")]))]
    table = pyarrow.csv.read_csv(
        io.BytesIO(data),
        convert_options=pyarrow.csv.ConvertOptions(
            strings_can_be_null=False,
            column_types={col: pa.string() for col in headers},
        ),
    )
    return GTFSFile.from_arrow_table(filename, table, schema)


BOM = b"\xef\xbb\xbf"
STOPS = b"stop_id,stop_name,stop_lat,stop_lon\nS2,Oak,40.1,-75.1\nS1,Main,40.0,-75.0"

CASES = {
    "empty": b"",
    "whitespace-only": b" \t\r\n\x0b\x0c ",
    "bom-only": BOM,
    "bom-whitespace": BOM + b"\r\n \t",
    "two-boms": BOM + BOM + STOPS,
    "header-only": b"stop_id,stop_name",
    "header-only-lf": b"stop_id,stop_name\n",
    "header-only-crlf-blank-lines": b"stop_id,stop_name\r\n  \r\n\r\n",
    "header-only-trailing-vt-ff": b"stop_id,stop_name\x0b\n\x0c",
    "header-only-leading-blank-lines": b"\n\nstop_id,stop_name\n",
    "header-only-bom": BOM + b"stop_id,stop_name\r\n",
    "header-only-padded-names": b" stop_id , stop_name \n",
    "rows": STOPS,
    "rows-bom": BOM + STOPS,
    "rows-crlf": STOPS.replace(b"\n", b"\r\n") + b"\r\n",
    "rows-leading-blank-lines": b"\n\r\n" + STOPS,
    "rows-leading-whitespace": b" \t\x0b" + STOPS,
    "rows-trailing-whitespace": STOPS + b"\n\n \t\x0b\x0c\r\n",
    "rows-padded-header": b" stop_id ,stop_name\nS1,Main\n",
    "rows-quoted-newline": b'stop_id,stop_desc\nS1,"line one\nline two"\n',
    "rows-cr-only": b"stop_id,stop_name\rS1,Main\rS2,Oak",
    "rows-non-utf8": b"stop_id,stop_name\nS1,\xff\xfe\n",
    "rows-short-row": b"stop_id,stop_name\nS1\n",
    "rows-nul-in-value": b"stop_id,stop_name\nS1,Ma\x00in\nS2,Oak\n",
    "rows-duplicate-headers": b"stop_id,stop_name,stop_name\nS1,Main,Oak\n",
    "rows-non-utf8-header": b"stop_id,stop_\xffname\nS1,Main\n",
    "rows-quoted-header-newline": b'stop_id,"stop\nname"\nS1,Main\n',
}

FILENAMES = ["stops.txt", "custom_extension.txt"]


def _outcome(parse, filename: str, data: bytes):
    """A parse's table, schema and digest, or the type of error it raised."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            f = parse(filename, data, get_schema(filename))
        except Exception as e:  # noqa: BLE001 - compare whatever the parse raises
            return ("error", type(e))
    return ("ok", f.table.schema, f.table.to_pydict(), f.fingerprint_hash())


@pytest.mark.parametrize("filename", FILENAMES)
@pytest.mark.parametrize("case", sorted(CASES))
def test_from_csv_bytes_matches_0_5_0(case, filename):
    data = CASES[case]
    assert _outcome(GTFSFile.from_csv_bytes, filename, data) == _outcome(
        _from_csv_bytes_0_5_0, filename, data
    )


@pytest.mark.parametrize("case", sorted(CASES))
def test_from_zip_matches_0_5_0(case):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("stops.txt", CASES[case])
        zf.writestr("agency.txt", b"agency_id,agency_name\nA1,Test\n")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        archive = GTFSArchive.from_zip(buf.getvalue())
    expected = _outcome(_from_csv_bytes_0_5_0, "stops.txt", CASES[case])
    if expected[0] == "error":
        assert "stops.txt" not in archive
    else:
        assert _outcome(lambda *_: archive["stops.txt"], "stops.txt", b"") == expected


def test_header_reads_from_the_offset():
    assert _get_csv_headers(BOM + b" a , b \r\n1,2", 3) == ["a", "b"]
    assert _get_csv_headers(b"a,b") == ["a", "b"]


def test_the_parse_takes_the_bytes_and_keeps_no_reference():
    """The parse takes the bytes out of the caller's list and holds none of them."""
    data = b"".join([BOM, STOPS, b"\n"])  # a fresh object, not an interned constant
    before = sys.getrefcount(data)
    contents = [data]
    f = _file_from_csv("stops.txt", contents, get_schema("stops.txt"))
    assert contents == []
    assert f.row_count == 2
    assert sys.getrefcount(data) == before


def test_from_zip_sources_agree(tmp_path):
    """A path, bytes and a BytesIO give the same archive."""
    path = tmp_path / "feed.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("stops.txt", STOPS)
        zf.writestr("nested/agency.txt", b"agency_id,agency_name\nA1,Test\n")
    from_path = GTFSArchive.from_zip(path)
    assert sorted(from_path.filenames) == ["agency.txt", "stops.txt"]
    for source in (str(path), path.read_bytes(), io.BytesIO(path.read_bytes())):
        assert GTFSArchive.from_zip(source).fingerprint == from_path.fingerprint
