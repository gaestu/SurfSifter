"""One run id per extractor run, over all extractors (issue #168).

An ingestion belongs to the run whose output it reads. Every registered
extractor ingests its minimal run (``tests/extractors/reingest_fixtures``)
through the ``IngestionWorker`` of **Ingest Results**, with an evidence
log:

* its ``process_log`` row has the run id of the output's manifest, and every
  row the ingestion writes into a table with a ``run_id`` column has it too;
* ``records_ingested`` of the row is the number of records of the result;
* a second ingestion writes a second row and leaves the first as it was.

The extraction side is in ``test_extraction_run_id_all_extractors.py``.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Dict, List, Set, Tuple

import pytest

from core.audit_logging import EvidenceLogger
from extractors._shared.run_id import is_run_id
from extractors.workers import IngestionWorker
from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry

# Bookkeeping of the run, not rows of the ingestion
IGNORED_TABLES = {"process_log", "extractor_statistics", "schema_version"}


def _run_id_tables(conn: sqlite3.Connection) -> List[str]:
    tables = [
        name for (name,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            " AND name NOT LIKE 'urls_search_index%' ORDER BY name"
        )
    ]
    return [
        table for table in tables
        if table not in IGNORED_TABLES
        and "run_id" in {row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')}
    ]


def _run_ids(conn: sqlite3.Connection) -> Dict[Tuple[str, int], object]:
    """(table, rowid) -> run_id of every row of a table with a run_id column."""
    found = {}
    for table in _run_id_tables(conn):
        for rowid, run_id in conn.execute(f'SELECT rowid, run_id FROM "{table}"'):
            found[(table, rowid)] = run_id
    return found


class _Ingestion:
    """The fixture output of one extractor in a case with an evidence log."""

    def __init__(self, name: str, case_context, tmp_path: Path, monkeypatch):
        self.name = name
        self.ctx = case_context
        fixture = FIXTURES[name]
        self.output_dir = tmp_path / "output"
        self.output_dir.mkdir()
        self.extra = fixture.build(self.output_dir, monkeypatch) or {}
        conn = self.conn()
        try:
            if self.extra.get("prepare"):
                self.extra["prepare"](conn)
                conn.commit()
        finally:
            conn.close()
        self.logger = EvidenceLogger(
            case_context.case_dir,
            case_context.evidence_id,
            case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
        )

    def conn(self) -> sqlite3.Connection:
        conn = self.ctx.manager.get_evidence_conn(self.ctx.evidence_id, self.ctx.evidence_label)
        conn.row_factory = sqlite3.Row
        return conn

    def run(self):
        """One ingestion through the worker; returns its result."""
        extractor = type(registry().get(self.name))()
        worker = IngestionWorker(
            extractor,
            self.output_dir,
            self.ctx.manager,
            self.ctx.evidence_id,
            self.ctx.evidence_label,
            dict(self.extra.get("config", {})),
            evidence_logger=self.logger,
        )
        results: list = []
        errors: list = []
        worker.finished.connect(lambda kept, result: results.append(result))
        worker.error.connect(errors.append)
        worker.run()
        assert errors == []
        assert len(results) == 1
        return results[0]

    def rows(self) -> List[dict]:
        conn = self.conn()
        try:
            return [
                dict(row) for row in conn.execute(
                    "SELECT * FROM process_log WHERE extractor_name = ? ORDER BY id",
                    (f"{self.name}:ingest",),
                )
            ]
        finally:
            conn.close()

    def output_run_id(self):
        """The run id the output says it has (None: it says none)."""
        return type(registry().get(self.name))().output_run_id(self.output_dir)

    def close(self) -> None:
        self.logger.close()


@pytest.fixture
def ingestion(case_context, tmp_path, monkeypatch, qtbot, request):  # noqa: ARG001
    run = _Ingestion(request.param, case_context, tmp_path, monkeypatch)
    yield run
    run.close()


@pytest.mark.parametrize("ingestion", sorted(FIXTURES), indirect=True)
def test_the_ingestion_row_and_the_rows_carry_the_run_id_of_the_output(ingestion):
    conn = ingestion.conn()
    try:
        before: Set[Tuple[str, int]] = set(_run_ids(conn))
    finally:
        conn.close()

    result = ingestion.run()

    assert result.status == "success", result
    (row,) = ingestion.rows()
    run_id = row["run_id"]
    assert is_run_id(run_id), run_id
    expected = ingestion.output_run_id()
    if expected is not None:
        assert run_id == expected
    assert row["status"] == "success"
    assert row["exit_code"] == 0
    assert row["records_ingested"] == result.records
    assert row["records_extracted"] is None
    assert row["finished_at_utc"] is not None

    conn = ingestion.conn()
    try:
        written = {key: value for key, value in _run_ids(conn).items() if key not in before}
    finally:
        conn.close()
    other = sorted({(table, value) for (table, _), value in written.items() if value != run_id})
    assert other == [], f"rows with another run id than the process_log row {run_id}"


@pytest.mark.parametrize("ingestion", sorted(FIXTURES), indirect=True)
def test_a_second_ingestion_leaves_the_row_of_the_first(ingestion):
    ingestion.run()
    (first,) = ingestion.rows()

    ingestion.run()

    rows = ingestion.rows()
    assert len(rows) == 2
    assert rows[0] == first
    if ingestion.output_run_id() is not None:
        # The same output, the same run; output that does not say its run
        # (of an earlier version) gets a new id at each ingestion
        assert rows[1]["run_id"] == first["run_id"]


@pytest.mark.parametrize("ingestion", sorted(FIXTURES), indirect=True)
def test_an_ingestion_writes_no_row_that_can_be_taken_for_an_extraction(ingestion):
    """A row an extractor writes itself has a name of its own (``<name>:<suffix>``),
    and a count of an ingestion is never in ``records_extracted`` (#168)."""
    ingestion.run()

    conn = ingestion.conn()
    try:
        rows = [dict(row) for row in conn.execute(
            "SELECT task, extractor_name, records_extracted, records_ingested FROM process_log "
            "WHERE extractor_name = ? OR extractor_name LIKE ? ORDER BY id",
            (ingestion.name, f"{ingestion.name}:%"),
        )]
    finally:
        conn.close()
    assert [row for row in rows if row["extractor_name"] == ingestion.name] == []
    assert [row for row in rows if row["records_extracted"] is not None] == []
