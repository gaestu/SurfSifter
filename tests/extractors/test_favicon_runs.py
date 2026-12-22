"""Ingesting a favicon run: the latest run replaces the earlier ones.

Before evidence migration 0013 the favicons key had no run_id: a second run of
the same database wrote no favicon rows and mapped its pages to the rows of
the first run (issue #131). Since #155 the latest ingestion of an extractor
replaces the rows of all its earlier runs.

Each test ingests run1, run2, run2 again and run1 again, on one database whose
one icon is used by two pages. After every step only the run ingested last
has rows: its own favicon row and its own two mappings, and every mapping
points to a row of its own run and database.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from extractors.browser.chromium.favicons import ChromiumFaviconsExtractor
from extractors.browser.firefox.favicons import FirefoxFaviconsExtractor
from extractors.browser.safari.favicons import SafariFaviconsExtractor
from tests.extractors.test_favicon_counts import (
    SAFARI_DB_SOURCE,
    _Callbacks,
    _chromium_db,
    _firefox_db,
    _png_bytes,
    _safari_run,
)

CHROMIUM_SOURCE = "/Users/A/AppData/Local/Google/Chrome/User Data/Default/Favicons"
FIREFOX_SOURCE = "/Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/favicons.sqlite"
PAGES = ["https://a.example/", "https://b.example/"]


def _per_run(conn, table, run_ids):
    return {
        run_id: conn.execute(
            f"SELECT COUNT(*) FROM {table} WHERE run_id = ?", (run_id,)
        ).fetchone()[0]
        for run_id in run_ids
    }


def _mapped_rows(conn, run_id):
    """(page, favicon row run, browser, source path, partition) of each mapping."""
    return sorted(
        tuple(row) for row in conn.execute(
            "SELECT m.page_url, f.run_id, f.browser, f.source_path, f.partition_index"
            " FROM favicon_mappings m JOIN favicons f ON f.id = m.favicon_id"
            " WHERE m.run_id = ? AND m.browser = f.browser AND m.evidence_id = f.evidence_id",
            (run_id,),
        )
    )


# ---------------------------------------------------------------------------
# Chromium
# ---------------------------------------------------------------------------

def _chromium_output(tmp_path: Path, run_id: str) -> Path:
    output_dir = tmp_path / run_id
    output_dir.mkdir()
    db_path = _chromium_db(output_dir / "Favicons")
    (output_dir / "manifest.json").write_text(json.dumps({
        "run_id": run_id,
        "status": "ok",
        "files": [{
            "artifact_type": "favicons",
            "local_path": str(db_path),
            "browser": "chrome",
            "profile": "Default",
            "source_path": CHROMIUM_SOURCE,
            "partition_index": 2,
            "fs_type": "NTFS",
        }],
    }))
    return output_dir


def test_chromium_ingesting_another_run_replaces_the_earlier_one(evidence_db, case_context, tmp_path) -> None:
    """The latest ingestion replaces the rows of every earlier run of the
    extractor (#155); its favicon row and its two mappings are there once,
    and every mapping points to the row of its own run and database."""
    run_ids = ("run1", "run2")
    outputs = {run_id: _chromium_output(tmp_path, run_id) for run_id in run_ids}
    extractor = ChromiumFaviconsExtractor()

    def ingest(run_id):
        result = extractor.run_ingestion(
            outputs[run_id], evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, MagicMock(**{"is_cancelled.return_value": False}),
        )
        assert result.status == "success", result
        return result.counts["favicons"], result.counts["favicon_mappings"]

    counts = []
    for run_id in ("run1", "run2", "run2", "run1"):
        counts.append(ingest(run_id))
        assert _per_run(evidence_db, "favicon_mappings", run_ids) == {
            other: (2 if other == run_id else 0) for other in run_ids
        }
        assert _per_run(evidence_db, "favicons", run_ids) == {
            other: (1 if other == run_id else 0) for other in run_ids
        }
        assert _mapped_rows(evidence_db, run_id) == [
            (page, run_id, "chrome", CHROMIUM_SOURCE, 2) for page in PAGES
        ]
        # No mapping without its favicon row
        assert evidence_db.execute(
            "SELECT COUNT(*) FROM favicon_mappings m LEFT JOIN favicons f ON f.id = m.favicon_id"
            " WHERE f.id IS NULL"
        ).fetchone()[0] == 0

    # Every ingestion writes its own rows, so its counts are the same
    assert len(set(counts)) == 1


# ---------------------------------------------------------------------------
# Firefox
# ---------------------------------------------------------------------------

def _firefox_output(tmp_path: Path, run_id: str) -> Path:
    output_dir = tmp_path / run_id
    output_dir.mkdir()
    db_path = _firefox_db(output_dir / "favicons.sqlite")
    (output_dir / "manifest.json").write_text(json.dumps({
        "run_id": run_id,
        "status": "ok",
        "files": [{
            "local_path": str(db_path),
            "browser": "firefox",
            "profile": "x.default",
            "source_path": FIREFOX_SOURCE,
            "partition_index": 2,
            "fs_type": "NTFS",
        }],
    }))
    return output_dir


def test_firefox_ingesting_another_run_replaces_the_earlier_one(evidence_db, case_context, tmp_path) -> None:
    """The latest ingestion replaces the rows of every earlier run of the
    extractor (#155); its favicon row and its two mappings are there once,
    and every mapping points to the row of its own run and database."""
    run_ids = ("run1", "run2")
    outputs = {run_id: _firefox_output(tmp_path, run_id) for run_id in run_ids}
    extractor = FirefoxFaviconsExtractor()

    def ingest(run_id):
        result = extractor.run_ingestion(
            outputs[run_id], evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, MagicMock(**{"is_cancelled.return_value": False}),
        )
        assert result.status == "success", result
        return result.counts["favicons"], result.counts["favicon_mappings"]

    counts = []
    for run_id in ("run1", "run2", "run2", "run1"):
        counts.append(ingest(run_id))
        expected = {other: (2 if other == run_id else 0) for other in run_ids}
        assert _per_run(evidence_db, "favicon_mappings", run_ids) == expected
        assert _per_run(evidence_db, "favicons", run_ids) == {
            other: (1 if other == run_id else 0) for other in run_ids
        }
        assert _mapped_rows(evidence_db, run_id) == [
            (page, run_id, "firefox", FIREFOX_SOURCE, 2) for page in PAGES
        ]
        # No mapping without its favicon row
        assert evidence_db.execute(
            "SELECT COUNT(*) FROM favicon_mappings m LEFT JOIN favicons f ON f.id = m.favicon_id"
            " WHERE f.id IS NULL"
        ).fetchone()[0] == 0

    # Every ingestion writes its own rows, so its counts are the same
    assert len(set(counts)) == 1


# ---------------------------------------------------------------------------
# Safari
# ---------------------------------------------------------------------------

def test_safari_ingesting_another_run_replaces_the_earlier_one(evidence_db, case_context, tmp_path) -> None:
    """The latest ingestion replaces the rows of every earlier run of the
    extractor (#155); its favicon rows and its two mappings are there once,
    and every mapping points to a row of its own run and database."""
    run_ids = ("20260101T000000_run1", "20260102T000000_run2")
    png = _png_bytes()
    # One output folder per run, so each run can be ingested again on its own
    outputs = {}
    for run_id in run_ids:
        outputs[run_id] = tmp_path / run_id
        _safari_run(outputs[run_id], run_id, png)
    extractor = SafariFaviconsExtractor()

    def ingest(run_id):
        result = extractor.run_ingestion(
            outputs[run_id], evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, _Callbacks(),
        )
        assert result.status == "success", result
        return result.counts["favicons_inserted"], result.counts["mappings_inserted"]

    counts = []
    for run_id in (*run_ids, run_ids[1], run_ids[0]):
        counts.append(ingest(run_id))
        assert _per_run(evidence_db, "favicon_mappings", run_ids) == {
            other: (2 if other == run_id else 0) for other in run_ids
        }
        # The run also has a favicon row of its touch icon, which has no mapping
        assert _per_run(evidence_db, "favicons", run_ids) == {
            other: (2 if other == run_id else 0) for other in run_ids
        }
        assert _mapped_rows(evidence_db, run_id) == [
            (page, run_id, "safari", SAFARI_DB_SOURCE, None) for page in PAGES
        ]
        # No mapping without its favicon row
        assert evidence_db.execute(
            "SELECT COUNT(*) FROM favicon_mappings m LEFT JOIN favicons f ON f.id = m.favicon_id"
            " WHERE f.id IS NULL"
        ).fetchone()[0] == 0

    # Every ingestion writes its own rows, so its counts are the same
    assert len(set(counts)) == 1


@pytest.mark.parametrize("partition_index", [1, None])
def test_mapping_of_a_new_run_never_points_to_a_row_of_another_run(evidence_db, case_context, partition_index) -> None:
    """The helper returns only a row of the run it is called for."""
    from core.database import insert_favicon_with_status

    def insert(run_id):
        return insert_favicon_with_status(
            evidence_db, case_context.evidence_id,
            browser="chrome", icon_url="https://a.example/favicon.ico",
            icon_sha256="d" * 64, run_id=run_id,
            source_path=CHROMIUM_SOURCE, partition_index=partition_index,
        )

    first = insert("run1")
    second = insert("run2")
    again = insert("run2")

    assert first.inserted and second.inserted
    assert first.favicon_id != second.favicon_id
    assert again.favicon_id == second.favicon_id and not again.inserted
