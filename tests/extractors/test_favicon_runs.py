"""Ingesting a favicon run again leaves the other runs alone (issue #131).

Before evidence migration 0013 the favicons key had no run_id: a second run of
the same database wrote no favicon rows and mapped its pages to the rows of
the first run. Ingesting the second run again then duplicated its mappings
(Chromium, Firefox), and ingesting the first run again deleted them through
ON DELETE CASCADE (Chromium, Firefox, Safari).

Each test runs the three steps of the issue on one database whose one icon is
used by two pages: ingest run1 and run2, ingest run2 again, ingest run1
again. After every step each run has its own favicon row and its own two
mappings, and every mapping points to a row of its own run and database.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from extractors.browser.chromium.favicons import ChromiumFaviconsExtractor
from extractors.browser.firefox.favicons import FirefoxFaviconsExtractor
from extractors.browser.safari.favicons.ingestion import FaviconsIngestionHandler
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


def _assert_runs_intact(conn, run_ids, *, browser, source_path, partition_index, rows_per_run=1):
    assert _per_run(conn, "favicon_mappings", run_ids) == {run_id: 2 for run_id in run_ids}
    assert _per_run(conn, "favicons", run_ids) == {run_id: rows_per_run for run_id in run_ids}
    for run_id in run_ids:
        assert _mapped_rows(conn, run_id) == [
            (page, run_id, browser, source_path, partition_index) for page in PAGES
        ]
    # No mapping without its favicon row
    assert conn.execute(
        "SELECT COUNT(*) FROM favicon_mappings m LEFT JOIN favicons f ON f.id = m.favicon_id"
        " WHERE f.id IS NULL"
    ).fetchone()[0] == 0


def _run_steps(ingest, conn, run_ids, **expected):
    run1, run2 = run_ids
    first = ingest(run1)
    second = ingest(run2)
    _assert_runs_intact(conn, run_ids, **expected)

    # The second run writes its own rows, so its count is its icons again
    assert first == second

    ingest(run2)
    _assert_runs_intact(conn, run_ids, **expected)

    ingest(run1)
    _assert_runs_intact(conn, run_ids, **expected)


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


def test_chromium_ingesting_a_run_again_leaves_the_other_run_alone(evidence_db, case_context, tmp_path) -> None:
    outputs = {run_id: _chromium_output(tmp_path, run_id) for run_id in ("run1", "run2")}
    extractor = ChromiumFaviconsExtractor()

    def ingest(run_id):
        result = extractor.run_ingestion(
            outputs[run_id], evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, MagicMock(**{"is_cancelled.return_value": False}),
        )
        return result["favicons"], result["favicon_mappings"]

    _run_steps(
        ingest, evidence_db, ("run1", "run2"),
        browser="chrome", source_path=CHROMIUM_SOURCE, partition_index=2,
    )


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


def test_firefox_ingesting_a_run_again_leaves_the_other_run_alone(evidence_db, case_context, tmp_path) -> None:
    outputs = {run_id: _firefox_output(tmp_path, run_id) for run_id in ("run1", "run2")}
    extractor = FirefoxFaviconsExtractor()

    def ingest(run_id):
        result = extractor.run_ingestion(
            outputs[run_id], evidence_db, case_context.evidence_id,
            {"evidence_label": case_context.evidence_label}, MagicMock(**{"is_cancelled.return_value": False}),
        )
        return result["favicons"], result["favicon_mappings"]

    _run_steps(
        ingest, evidence_db, ("run1", "run2"),
        browser="firefox", source_path=FIREFOX_SOURCE, partition_index=2,
    )


# ---------------------------------------------------------------------------
# Safari
# ---------------------------------------------------------------------------

def test_safari_ingesting_a_run_again_leaves_the_other_run_alone(evidence_db, case_context, tmp_path) -> None:
    run_ids = ("20260101T000000_run1", "20260102T000000_run2")
    png = _png_bytes()
    # One output folder per run, so each run can be ingested again on its own
    outputs = {}
    for run_id in run_ids:
        outputs[run_id] = tmp_path / run_id
        _safari_run(outputs[run_id], run_id, png)
    handler = FaviconsIngestionHandler("safari_favicons", "test")

    def ingest(run_id):
        stats = handler.run(outputs[run_id], evidence_db, case_context.evidence_id, {}, _Callbacks())
        return stats["favicons_inserted"], stats["mappings_inserted"]

    # Each run also has a favicon row of its touch icon, which has no mapping
    _run_steps(
        ingest, evidence_db, run_ids,
        browser="safari", source_path=SAFARI_DB_SOURCE, partition_index=None,
        rows_per_run=2,
    )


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
