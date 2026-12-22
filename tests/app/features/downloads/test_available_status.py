"""The Status of Download → Available is that of one download row (#235).

The query took ``MAX(status)`` and ``MAX(id)`` of the download rows of a URL.
``MAX`` of a text is the last in alphabetical order, so ``pending`` won over
``failed`` and ``failed`` over ``completed``: a URL whose download dialog was
once closed without a download stayed ``pending`` for good. Now: the newest
completed row, else the newest row; status and id come from the same row.
"""
from __future__ import annotations

import pytest

from app.data import CaseDataAccess

URL = "https://example.com/photo.jpg"
OTHER = "https://example.com/other.jpg"


@pytest.fixture
def case(case_context):
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    with conn:
        for url, source in ((URL, "history"), (URL, "cache"), (OTHER, "history")):
            conn.execute(
                "INSERT INTO urls (evidence_id, url, domain, discovered_by) VALUES (?, ?, 'example.com', ?)",
                (case_context.evidence_id, url, source),
            )
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    yield case_context.evidence_id, conn, data
    data.close()


def _add_downloads(conn, evidence_id: int, *statuses: str, url: str = URL) -> list[int]:
    with conn:
        return [
            conn.execute(
                "INSERT INTO downloads (evidence_id, url, file_type, status, queued_at_utc) "
                "VALUES (?, ?, 'image', ?, '2025-01-01T00:00:00Z')",
                (evidence_id, url, status),
            ).lastrowid
            for status in statuses
        ]


@pytest.mark.parametrize(
    ("statuses", "chosen"),
    [
        (["pending", "completed"], 1),
        (["failed", "completed"], 1),
        (["completed", "failed"], 0),
        (["completed", "pending"], 0),
        (["completed", "failed", "completed", "pending"], 2),
        (["pending"], 0),
        (["failed"], 0),
        (["pending", "pending"], 1),
        (["failed", "pending"], 1),
        (["pending", "failed"], 1),
    ],
    ids=lambda value: "-".join(value) if isinstance(value, list) else None,
)
def test_status_and_id_are_those_of_one_row(case, statuses, chosen):
    evidence_id, conn, data = case
    ids = _add_downloads(conn, evidence_id, *statuses)

    rows = {row["url"]: row for row in data.list_downloadable_urls(evidence_id)}

    assert (rows[URL]["download_status"], rows[URL]["download_id"]) == (statuses[chosen], ids[chosen])
    # A URL without a download row, beside it
    assert (rows[OTHER]["download_status"], rows[OTHER]["download_id"]) == (None, None)


def test_the_sources_are_not_counted_once_per_download(case):
    evidence_id, conn, data = case
    _add_downloads(conn, evidence_id, "failed", "failed", "completed")
    _add_downloads(conn, evidence_id, "failed", "completed", url=OTHER)

    rows = {row["url"]: row for row in data.list_downloadable_urls(evidence_id)}

    assert {url: row["source_count"] for url, row in rows.items()} == {URL: 2, OTHER: 1}


def test_the_rows_of_another_evidence_and_the_filters(case):
    """The evidence id of the download rows is the first parameter, before those of the filters."""
    evidence_id, conn, data = case
    ids = _add_downloads(conn, evidence_id, "failed")
    _add_downloads(conn, evidence_id + 1, "completed")

    rows = data.list_downloadable_urls(
        evidence_id, file_type="image", domain_filter="example", search_text="photo", limit=1, offset=0
    )

    assert [(row["url"], row["download_status"], row["download_id"]) for row in rows] == [(URL, "failed", ids[0])]
