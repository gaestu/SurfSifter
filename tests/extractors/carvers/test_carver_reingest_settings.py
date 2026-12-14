"""What a second ingestion of Bulk Extractor and Swiftbeaver replaces (#155).

Both import what their settings name, and both write the list of the carved
files (``extracted_files``) at ingestion, under a new run id each time:

- the list is there once, however often the output is ingested;
- the rows of a kind an ingestion is set not to import stay.
"""
from __future__ import annotations

import pytest

from tests.extractors.test_reingest_all_extractors import (  # noqa: F401  (fixtures)
    EVIDENCE_ID,
    Run,
    evidence_conn,
    evidence_db,
    template_case,
)


def _count(conn, table: str, name: str) -> int:
    column = "extractor_name" if table == "extracted_files" else "discovered_by"
    return conn.execute(
        f'SELECT COUNT(*) FROM "{table}" WHERE evidence_id = ? AND ({column} = ? OR {column} LIKE ?)',
        (EVIDENCE_ID, name, f"{name}:%"),
    ).fetchone()[0]


def _run_ids(conn, table: str, name: str) -> set:
    column = "extractor_name" if table == "extracted_files" else "discovered_by"
    return {row[0] for row in conn.execute(
        f'SELECT run_id FROM "{table}" WHERE evidence_id = ? AND ({column} = ? OR {column} LIKE ?)',
        (EVIDENCE_ID, name, f"{name}:%"),
    )}


@pytest.mark.parametrize("name", ["bulk_extractor", "swiftbeaver"])
def test_the_list_of_carved_files_is_there_once_after_three_ingestions(name, tmp_path, evidence_conn, monkeypatch):
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    counts = []
    for _ in range(3):
        result, callbacks = run.ingest()
        assert callbacks.errors == [] and result.status == "success", result
        counts.append(_count(evidence_conn, "extracted_files", name))

    assert counts[0] > 0
    assert counts == [counts[0]] * 3
    assert len(_run_ids(evidence_conn, "extracted_files", name)) == 1


def test_bulk_extractor_keeps_the_kinds_an_ingestion_does_not_import(tmp_path, evidence_conn, monkeypatch):
    name = "bulk_extractor"
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    run.first_ingestion()
    tables = ("urls", "emails", "domains", "image_discoveries", "extracted_files")
    first = {table: (_count(evidence_conn, table, name), _run_ids(evidence_conn, table, name)) for table in tables}
    assert all(count > 0 for count, _ids in first.values()), first

    run.extra["config"] = {**run.extra["config"], "artifact_types": ["url"], "carve_images": False}
    result, callbacks = run.ingest()

    assert callbacks.errors == [] and result.status == "success", result
    assert set(result.replaced) == {"urls"}
    second = {table: (_count(evidence_conn, table, name), _run_ids(evidence_conn, table, name)) for table in tables}
    for table in ("emails", "domains", "image_discoveries", "extracted_files"):
        assert second[table] == first[table], table
    assert second["urls"][0] == first["urls"][0]
    assert second["urls"][1] != first["urls"][1], "the URLs are those of the second ingestion"


@pytest.mark.parametrize("setting, kept, replaced", [
    ("import_images", ("image_discoveries", "extracted_files"), ("urls",)),
    ("import_urls", ("urls",), ("image_discoveries", "extracted_files")),
])
def test_swiftbeaver_keeps_what_an_ingestion_does_not_import(
    setting, kept, replaced, tmp_path, evidence_conn, monkeypatch
):
    name = "swiftbeaver"
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    run.first_ingestion()
    tables = (*kept, *replaced)
    first = {table: (_count(evidence_conn, table, name), _run_ids(evidence_conn, table, name)) for table in tables}
    assert all(count > 0 for count, _ids in first.values()), first

    run.extra["config"] = {**run.extra["config"], setting: False}
    result, callbacks = run.ingest()

    assert callbacks.errors == [] and result.status == "success", result
    second = {table: (_count(evidence_conn, table, name), _run_ids(evidence_conn, table, name)) for table in tables}
    for table in kept:
        assert second[table] == first[table], table
    for table in replaced:
        assert second[table][0] == first[table][0], table
        assert second[table][1] != first[table][1], f"{table} holds the rows of the second ingestion"
