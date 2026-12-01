"""Golden-digest test: fingerprints of the committed fixtures must never move.

The expected digests were recorded before the streamed serializer replaced the
Python csv.writer one (see golden_cases.py). Any change to canonical CSV bytes,
normalization, column order or row order fails here.
"""

from __future__ import annotations

import json
import os

import pyarrow as pa
import pytest
from golden_cases import (
    ARROW_CASES,
    EDGE_CASES,
    FEED_SOURCES,
    GOLDEN,
    GOLDEN_PARQUET,
    digests,
    load_arrow_case,
    load_edge,
    load_edge_zip,
    load_feed,
    parquet_digests,
)

EXPECTED = json.loads(GOLDEN.read_text())
EXPECTED_PARQUET = json.loads(GOLDEN_PARQUET.read_text())


def _assert_same(actual: dict, expected: dict) -> None:
    assert actual["files"] == expected["files"]
    assert actual["root"] == expected["root"]


class TestGoldenDigests:
    def test_every_fixture_has_a_golden_entry(self):
        assert sorted(EXPECTED["feeds"]) == sorted(FEED_SOURCES)
        assert sorted(EXPECTED["edge"]) == sorted(EDGE_CASES)
        assert sorted(EXPECTED["arrow"]) == sorted(ARROW_CASES)

    @pytest.mark.parametrize("name", sorted(FEED_SOURCES))
    def test_public_feed(self, name):
        _assert_same(digests(load_feed(name)), EXPECTED["feeds"][name])

    @pytest.mark.parametrize("name", EDGE_CASES)
    def test_edge_case(self, name):
        _assert_same(digests(load_edge(name)), EXPECTED["edge"][name])

    @pytest.mark.parametrize("name", sorted(ARROW_CASES))
    def test_arrow_case(self, name):
        _assert_same(digests(load_arrow_case(name)), EXPECTED["arrow"][name])

    def test_null_and_empty_string_digest_alike(self):
        """trips.txt with nulls (Arrow input) matches trips.txt with empty fields (CSV)."""
        assert (
            EXPECTED["arrow"]["arrow-empty-vs-null"]["files"]["trips.txt"]
            == EXPECTED["edge"]["empty-vs-null"]["files"]["trips.txt"]
        )


class TestEdgeCasesFromZip:
    """The edge cases loaded from a zip give the same digests as from the directory."""

    @pytest.mark.parametrize("name", EDGE_CASES)
    def test_edge_case_zip(self, name):
        _assert_same(digests(load_edge_zip(name)), EXPECTED["edge"][name])


def test_every_fixture_has_a_golden_parquet_entry():
    assert sorted(EXPECTED_PARQUET["feeds"]) == sorted(FEED_SOURCES)
    assert sorted(EXPECTED_PARQUET["edge"]) == sorted(EDGE_CASES)
    assert sorted(EXPECTED_PARQUET["arrow"]) == sorted(ARROW_CASES)


# Set by the CI jobs that install the locked dependencies. There the installed
# pyarrow must be the recorded one, so a lock upgrade fails the parquet tests
# instead of skipping them; re-record golden_parquet.json under the new version.
LOCKED = os.environ.get("GTFS_DIGESTER_LOCKED") == "1"


class TestGoldenParquet:
    """write_exploded writes the same parquet bytes as the recorded version.

    Recorded from gtfs-digester 0.5.0, before the parse stopped holding a
    second copy of each file's bytes. Parquet files carry the pyarrow version
    that wrote them, so the hashes hold only under the recorded version: with
    another version the tests fail under GTFS_DIGESTER_LOCKED=1 and skip
    otherwise.
    """

    @pytest.fixture(autouse=True)
    def _recorded_pyarrow(self):
        recorded = EXPECTED_PARQUET["pyarrow"]
        if pa.__version__ == recorded:
            return
        message = (
            f"parquet hashes recorded under pyarrow {recorded}, installed {pa.__version__}"
        )
        if LOCKED:
            pytest.fail(message + "; re-record tests/fixtures/golden_parquet.json")
        pytest.skip(message)

    @pytest.mark.parametrize("name", sorted(FEED_SOURCES))
    def test_public_feed(self, name):
        assert parquet_digests(load_feed(name)) == EXPECTED_PARQUET["feeds"][name]

    @pytest.mark.parametrize("name", EDGE_CASES)
    def test_edge_case(self, name):
        assert parquet_digests(load_edge(name)) == EXPECTED_PARQUET["edge"][name]

    @pytest.mark.parametrize("name", EDGE_CASES)
    def test_edge_case_zip(self, name):
        assert parquet_digests(load_edge_zip(name)) == EXPECTED_PARQUET["edge"][name]

    @pytest.mark.parametrize("name", sorted(ARROW_CASES))
    def test_arrow_case(self, name):
        assert parquet_digests(load_arrow_case(name)) == EXPECTED_PARQUET["arrow"][name]
