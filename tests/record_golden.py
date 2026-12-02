"""Record fixtures/golden_digests.json and fixtures/golden_parquet.json.

Run only to add a new fixture, and only on code whose digests already match the
committed file: the golden digests are the compatibility contract for every
stored v1 fingerprint, and re-recording them after a serializer change hides
exactly the break the test exists to catch. The parquet hashes hold the same
rule for the bytes write_exploded writes; re-record them only to add a fixture
or to move them to a new pyarrow version, from code whose parquet hashes match
the committed file under the recorded version.

    uv run python tests/record_golden.py
"""

from __future__ import annotations

import json
from importlib.metadata import version

import pyarrow as pa
from golden_cases import (
    ARROW_CASES,
    EDGE_CASES,
    FEED_SOURCES,
    FEEDS_RETRIEVED,
    GOLDEN,
    GOLDEN_PARQUET,
    digests,
    load_arrow_case,
    load_edge,
    load_feed,
    parquet_digests,
)


def main() -> None:
    out = {
        "fingerprint_algorithm": "v1",
        "recorded_with": "gtfs-digester 0.4.0 (Python csv.writer serializer)",
        "feeds_retrieved": FEEDS_RETRIEVED,
        "feeds": {
            name: {**meta, **digests(load_feed(name))}
            for name, meta in FEED_SOURCES.items()
        },
        "edge": {name: digests(load_edge(name)) for name in EDGE_CASES},
        "arrow": {name: digests(load_arrow_case(name)) for name in ARROW_CASES},
    }
    GOLDEN.write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n")
    print(f"wrote {GOLDEN}")

    parquet = {
        "recorded_with": f"gtfs-digester {version('gtfs-digester')}",
        "pyarrow": pa.__version__,
        "feeds": {name: parquet_digests(load_feed(name)) for name in FEED_SOURCES},
        "edge": {name: parquet_digests(load_edge(name)) for name in EDGE_CASES},
        "arrow": {name: parquet_digests(load_arrow_case(name)) for name in ARROW_CASES},
    }
    GOLDEN_PARQUET.write_text(json.dumps(parquet, indent=2) + "\n")
    print(f"wrote {GOLDEN_PARQUET}")


if __name__ == "__main__":
    main()
