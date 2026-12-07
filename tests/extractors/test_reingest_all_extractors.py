"""Ingesting a run again replaces its rows and does not add them again (#132).

Every registered extractor ingests a minimal valid run twice, on a fresh
evidence database, in two ways:

* ``ingest_results``: the config has no run id (Ingest Results twice);
* ``run_all_reuse``: the config run id is a new batch run id each time and
  ``overwrite_mode`` is ``"overwrite"`` (a second Run All that reuses the
  output).

The rows of every evidence table must be the same after the first and the
second ingestion (compared without row ids, ingestion times and references
to other rows' ids). Before the first ingestion every table with a run id
gets rows of another run of the evidence and rows of another evidence under
the run ids the extractors use; they must survive. ``extracted_files`` also
gets rows of another extractor under those run ids on the same evidence: the
audit recording deletes only the recording extractor's rows (#132).

The runs come from ``tests/extractors/reingest_fixtures``. A registered
extractor without a fixture fails ``test_every_registered_extractor_has_a_fixture``,
and the first ingestion must write the fixture's main tables, so a fixture
cannot go stale without notice.
"""
from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pytest

from core.database import DatabaseManager
from tests.extractors.reingest_fixtures import FIXTURES, RUN_ID, ReingestFixture
from tests.extractors.reingest_fixtures._base import ALL_MODES, registry

EVIDENCE_ID = 1
OTHER_EVIDENCE_ID = 2
CONFIG_RUN_IDS = ("20260101_000001", "20260101_000002")
OTHER_RUN_ID = "20250101T000000_otherrun"
FIREFOX_CACHE_RUN_ID = "20260101_000000"  # the run folder of the Firefox Cache fixture
# Run ids an ingestion can use: the fixtures' manifests, the batch run ids of
# the config, and the fallbacks of manifests without a run id
USED_RUN_IDS = (RUN_ID, FIREFOX_CACHE_RUN_ID, *CONFIG_RUN_IDS, "unknown", "")

# Bookkeeping of the run, not artifact rows
IGNORED_TABLES = {"process_log", "extractor_statistics", "schema_version", "url_search_index_state"}

# Columns that point at the id of another row: a replaced row gets a new id,
# so they change with it. (Declared foreign keys are found in the schema.)
REFERENCE_COLUMNS = {
    "session_tabs": {"window_id"},
    "session_tab_history": {"tab_id"},
    "session_form_data": {"window_id", "tab_id"},
    "decrypt_audit": {"chromium_app_key_id"},
}

# Columns every ingestion sets to the time of the ingestion in code (not by
# a column default, which _compared_columns finds in the schema)
INGESTION_TIME_COLUMNS = {
    "browser_cache_inventory": {"ingestion_timestamp_utc"},
    # set by core.database.helpers.images for every extractor that writes images
    "images": {"first_discovered_at"},
}

MODES = ALL_MODES


class Callbacks:
    def __init__(self):
        self.errors: List[str] = []

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, *args, **kwargs):
        pass

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return False


# ---------------------------------------------------------------- database
@pytest.fixture(scope="module")
def template_case(tmp_path_factory) -> Path:
    """An empty case with a migrated evidence database, copied for each test."""
    case_dir = tmp_path_factory.mktemp("reingest_template") / "case"
    case_dir.mkdir()
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    manager.close_all()
    return case_dir


@pytest.fixture
def evidence_conn(template_case, tmp_path):
    case_dir = tmp_path / "case"
    shutil.copytree(template_case, case_dir)
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    yield manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    manager.close_all()


def _tables(conn) -> List[str]:
    return [
        name for (name,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            " AND name NOT LIKE 'urls_search_index%' ORDER BY name"
        )
        if name not in IGNORED_TABLES
    ]


def _columns(conn, table: str) -> List[tuple]:
    return list(conn.execute(f'PRAGMA table_info("{table}")'))


def _compared_columns(conn, table: str, fixture: ReingestFixture, mode: str) -> List[str]:
    foreign_keys = {row[3] for row in conn.execute(f'PRAGMA foreign_key_list("{table}")')}
    left_out = foreign_keys | REFERENCE_COLUMNS.get(table, set()) | INGESTION_TIME_COLUMNS.get(table, set())
    left_out |= set(fixture.ingestion_time_columns.get(table, ()))
    if mode in fixture.run_id_changes_in:
        left_out |= {"run_id", "discovered_by"}
    names = []
    for _cid, name, _type, _notnull, default, pk in _columns(conn, table):
        if pk or name in left_out:
            continue
        # Filled with the time of the insert by SQLite
        if default is not None and ("CURRENT_" in str(default).upper() or "now" in str(default).lower()):
            continue
        names.append(name)
    return names


def _snapshot(conn, fixture: ReingestFixture, mode: str) -> Dict[str, List[tuple]]:
    """The rows of every table, as sorted tuples of (column, value) pairs."""
    snapshot = {}
    for table in _tables(conn):
        columns = _compared_columns(conn, table, fixture, mode)
        if not columns:
            continue
        rows = conn.execute(f'SELECT {", ".join(chr(34) + c + chr(34) for c in columns)} FROM "{table}"')
        snapshot[table] = sorted((tuple(zip(columns, row)) for row in rows), key=repr)
    return snapshot


def _differences(first: Dict[str, List[tuple]], second: Dict[str, List[tuple]]) -> Dict[str, dict]:
    """Per table that differs: its row counts and a few rows only one side has."""
    differences = {}
    for table, rows in first.items():
        if rows == second[table]:
            continue
        only_first = [row for row in rows if row not in second[table]]
        only_second = [row for row in second[table] if row not in rows]
        differences[table] = {
            "rows": (len(rows), len(second[table])),
            "only_after_first": only_first[:2],
            "only_after_second": only_second[:2],
        }
    return differences


def _rowids(conn, table: str) -> Set[int]:
    return {rowid for (rowid,) in conn.execute(f'SELECT rowid FROM "{table}" WHERE evidence_id = ?', (EVIDENCE_ID,))}


# ---------------------------------------------------------------- seeded rows
def _dummy(declared_type: str, number: int):
    declared = (declared_type or "").upper()
    if "INT" in declared:
        return number
    if any(word in declared for word in ("REAL", "FLOA", "DOUB")):
        return float(number)
    if "BLOB" in declared:
        return b"seed"
    return f"seed{number}"


def _seed_rows(conn, extractor_name: str) -> Tuple[Dict[Tuple[str, str], List[int]], List[str]]:
    """Rows that an ingestion must not touch, by (table, kind), and the
    tables a row could not be seeded into.

    other_run:       evidence 1, another run, another extractor
    other_evidence:  evidence 2, every run id an ingestion uses, written by
                     the extractor under test
    other_extractor: evidence 1, every run id an ingestion uses, another
                     extractor (``extracted_files`` only)
    """
    conn.execute("PRAGMA foreign_keys = OFF")
    seeded: Dict[Tuple[str, str], List[int]] = {}
    failed = []
    number = 900000
    for table in _tables(conn):
        columns = _columns(conn, table)
        names = {column[1] for column in columns}
        if not {"run_id", "evidence_id"} <= names:
            continue
        rows = [("other_run", EVIDENCE_ID, OTHER_RUN_ID, f"seed_extractor:0:{OTHER_RUN_ID}")]
        rows += [("other_evidence", OTHER_EVIDENCE_ID, run_id, f"{extractor_name}:0:{run_id}")
                 for run_id in USED_RUN_IDS]
        if table == "extracted_files":
            rows += [("other_extractor", EVIDENCE_ID, run_id, f"seed_extractor:0:{run_id}") for run_id in USED_RUN_IDS]
        for kind, evidence_id, run_id, writer in rows:
            number += 1
            values = {}
            for _cid, name, declared, notnull, default, pk in columns:
                if pk:
                    continue
                if name == "evidence_id":
                    values[name] = evidence_id
                elif name == "run_id":
                    values[name] = run_id
                elif name == "discovered_by":
                    values[name] = writer
                elif name == "extractor_name":
                    values[name] = writer.split(":", 1)[0]
                elif notnull and default is None:
                    values[name] = _dummy(declared, number)
            try:
                cursor = conn.execute(
                    f'INSERT INTO "{table}" ({", ".join(chr(34) + name + chr(34) for name in values)})'
                    f' VALUES ({", ".join("?" for _ in values)})',
                    list(values.values()),
                )
            except sqlite3.Error as exc:
                failed.append(f"{table}: {exc}")
                continue
            seeded.setdefault((table, kind), []).append(cursor.lastrowid)
    conn.commit()
    conn.execute("PRAGMA foreign_keys = ON")
    return seeded, failed


def _seeded_rows_gone(conn, seeded, fixture: ReingestFixture) -> List[str]:
    gone = []
    for (table, kind), rowids in seeded.items():
        if kind == "other_run" and table in fixture.evidence_wide_tables:
            continue  # cleared for the whole evidence by design (see the fixture)
        for rowid in rowids:
            if conn.execute(f'SELECT 1 FROM "{table}" WHERE rowid = ?', (rowid,)).fetchone() is None:
                gone.append(f"{table}:{kind}:{rowid}")
    return gone


# ---------------------------------------------------------------- tests
def test_every_registered_extractor_has_a_fixture():
    names = set(registry().list_names())
    missing = sorted(names - set(FIXTURES))
    assert not missing, f"add a fixture to tests/extractors/reingest_fixtures for: {missing}"
    assert sorted(set(FIXTURES) - names) == [], "fixtures of extractors that are not registered"


def test_every_fixture_names_a_main_table_or_why_it_writes_nothing():
    for name, fixture in FIXTURES.items():
        assert bool(fixture.main_tables) != bool(fixture.writes_nothing), name


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("name", sorted(registry().list_names()))
def test_ingesting_a_run_again_leaves_the_same_rows(name, mode, tmp_path, evidence_conn, monkeypatch):
    fixture = FIXTURES.get(name)
    if fixture is None:
        pytest.fail(f"{name} has no fixture in tests/extractors/reingest_fixtures")
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    extra = fixture.build(output_dir, monkeypatch) or {}
    if extra.get("prepare"):
        extra["prepare"](evidence_conn)

    seeded, failed = _seed_rows(evidence_conn, name)
    assert failed == []
    before = {table: _rowids(evidence_conn, table) for table in fixture.main_tables}
    extractor_class = type(registry().get(name))

    snapshots = []
    for index in range(2):
        config = {"evidence_label": "evidence", "evidence_id": EVIDENCE_ID, **extra.get("config", {})}
        if mode == "run_all_reuse":
            config["run_id"] = CONFIG_RUN_IDS[index]
            config["overwrite_mode"] = "overwrite"
        callbacks = Callbacks()
        extractor_class().run_ingestion(output_dir, evidence_conn, EVIDENCE_ID, config, callbacks)
        assert callbacks.errors == [], f"ingestion {index + 1}"
        if index == 0:
            not_written = [table for table in fixture.main_tables
                           if not _rowids(evidence_conn, table) - before[table]]
            assert not_written == [], "the first ingestion wrote no row into these tables"
        snapshots.append(_snapshot(evidence_conn, fixture, mode))

    assert _differences(*snapshots) == {}, "rows differ after the second ingestion"
    assert _seeded_rows_gone(evidence_conn, seeded, fixture) == []
