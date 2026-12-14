"""An ingestion is one transaction, and the latest run replaces the earlier
rows of the extractor (#132, #155).

Every registered extractor ingests a minimal valid run on a fresh evidence
database:

* twice, in three ways, and the rows of every evidence table must be the
  same after the first and the second ingestion (compared without row ids,
  ingestion times and references to other rows' ids):

  - ``ingest_results``: the config has no run id (Ingest Results twice);
  - ``run_all_reuse``: the config run id is a new batch run id each time (a
    second Run All that reuses the output);
  - ``new_extraction``: before the second ingestion the run id in the
    output is replaced, as a new extraction gives it (#155). The rows are
    then compared without the columns that hold the run id.

* a second time with every row it wrote tagged: no tag is lost, each is on
  a row that says the same as the row it was put on;

* a second time with a cancel in the middle: the result is ``cancelled``
  and every table holds what it held before;

* a second time with a write error in the middle (the first, the middle and
  the last insert of the ingestion): the result is ``error`` and every table
  holds what it held before, or ``partial`` with rows written and a result
  that names what is missing.

Before the first ingestion every table gets rows an ingestion must not
touch: rows of another extractor on the same evidence (under every run id
an ingestion uses, and under another one), and rows of another evidence
written by the extractor under test. Rows of an earlier run of the
extractor under test are seeded too; they must be gone afterwards.

The runs come from ``tests/extractors/reingest_fixtures``. A registered
extractor without a fixture fails ``test_every_registered_extractor_has_a_fixture``,
and the first ingestion must write the fixture's main tables, so a fixture
cannot go stale without notice.
"""
from __future__ import annotations

import re
import shutil
import sqlite3
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

import pytest

from core.database import DatabaseManager
from core.database.connection import HoldingConnection
from core.database.helpers.ingestion_rows import (
    _REFERENCES_BY_TABLE,
    SINGLE_WRITER_TABLES,
    TAG_ARTIFACT_TABLES,
)
from extractors._shared.ingestion_frame import IngestionResult
from tests.extractors.reingest_fixtures import FIXTURES, RUN_ID, ReingestFixture
from tests.extractors.reingest_fixtures._base import ALL_MODES, registry

EVIDENCE_ID = 1
OTHER_EVIDENCE_ID = 2
CONFIG_RUN_IDS = ("20260101_000001", "20260101_000002")
OTHER_RUN_ID = "20250101T000000_otherrun"
NEW_RUN_ID = "20270202T000000_run00155"  # the run id of a new extraction
FIREFOX_CACHE_RUN_ID = "20260101_000000"  # the run folder of the Firefox Cache fixture
# Run ids an ingestion can use: the fixtures' manifests, the batch run ids of
# the config, and the fallbacks of manifests without a run id
USED_RUN_IDS = (RUN_ID, NEW_RUN_ID, FIREFOX_CACHE_RUN_ID, *CONFIG_RUN_IDS, "unknown", "")

# Bookkeeping of the run, not artifact rows
IGNORED_TABLES = {"process_log", "extractor_statistics", "schema_version", "url_search_index_state"}

# Columns that point at the id of another row: a replaced row gets a new id,
# so they change with it. (Declared foreign keys are found in the schema;
# the others are the ones core knows, and one of a table that carries no tag.)
REFERENCE_COLUMNS = {
    **{table: set(columns) for table, columns in _REFERENCES_BY_TABLE.items()},
    "decrypt_audit": {"chromium_app_key_id"},
}

# Columns every ingestion sets to the time of the ingestion in code (not by
# a column default, which _compared_columns finds in the schema)
INGESTION_TIME_COLUMNS = {
    "browser_cache_inventory": {"ingestion_timestamp_utc"},
    # set by core.database.helpers.images for every extractor that writes images
    "images": {"first_discovered_at"},
}

# Columns that hold the run id of the ingested run
RUN_ID_COLUMNS = {"run_id", "discovered_by"}

# The audit of what a run copied is kept per run (BaseExtractor.ingestion_tables).
# Only the extractors that write the list at ingestion declare the table:
# their earlier rows there are replaced like those of every other table.
PER_RUN_TABLES = {"extracted_files"}

MODES = (*ALL_MODES, "new_extraction")


class Callbacks:
    def __init__(self):
        self.errors: List[str] = []
        self.cancelled = False

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, *args, **kwargs):
        pass

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return self.cancelled


# ---------------------------------------------------------------- database
_INSERT = re.compile(r"\s*INSERT\b.*?\bINTO\s+[\"`\[]?(\w+)", re.IGNORECASE | re.DOTALL)


class InsertWatch:
    """Counts the inserts into artifact tables on a connection.

    At insert number ``at`` it calls ``then`` before the statement runs
    (which may raise, to fail the statement).
    """

    def __init__(self):
        self.count = 0
        self.at: Optional[int] = None
        self.then = None
        self.reached = False

    def before(self, sql) -> None:
        match = _INSERT.match(sql) if isinstance(sql, str) else None
        if match is None or match.group(1) in IGNORED_TABLES:
            return
        self.count += 1
        if self.at is not None and self.count == self.at:
            self.reached = True
            self.then()


class WatchedCursor(sqlite3.Cursor):
    def execute(self, sql, *args, **kwargs):
        self.connection.watch.before(sql)
        return super().execute(sql, *args, **kwargs)

    def executemany(self, sql, *args, **kwargs):
        self.connection.watch.before(sql)
        return super().executemany(sql, *args, **kwargs)


class WatchedConnection(HoldingConnection):
    """An evidence connection whose inserts are counted (see InsertWatch)."""

    watch = InsertWatch()  # replaced per connection in _open_watched

    def execute(self, sql, *args, **kwargs):
        self.watch.before(sql)
        return super().execute(sql, *args, **kwargs)

    def executemany(self, sql, *args, **kwargs):
        self.watch.before(sql)
        return super().executemany(sql, *args, **kwargs)

    def cursor(self, factory=WatchedCursor):
        return super().cursor(factory)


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
def evidence_db(template_case, tmp_path) -> Path:
    """The path of a fresh, migrated evidence database."""
    case_dir = tmp_path / "case"
    shutil.copytree(template_case, case_dir)
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    path = manager.evidence_db_path(EVIDENCE_ID, "evidence")
    manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    manager.close_all()
    return path


@pytest.fixture
def evidence_conn(evidence_db):
    """A connection as the application opens it, with its inserts counted."""
    conn = sqlite3.connect(evidence_db, check_same_thread=False, factory=WatchedConnection)
    conn.watch = InsertWatch()
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


def _tables(conn) -> List[str]:
    return [
        name for (name,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            " AND name NOT LIKE 'urls_search_index%' ORDER BY name"
        )
        if name not in IGNORED_TABLES
    ]


def _columns(conn, table: str) -> List[tuple]:
    return [tuple(row) for row in conn.execute(f'PRAGMA table_info("{table}")')]


def _compared_columns(conn, table: str, fixture: ReingestFixture, mode: str) -> List[str]:
    foreign_keys = {tuple(row)[3] for row in conn.execute(f'PRAGMA foreign_key_list("{table}")')}
    left_out = foreign_keys | REFERENCE_COLUMNS.get(table, set()) | INGESTION_TIME_COLUMNS.get(table, set())
    left_out |= set(fixture.ingestion_time_columns.get(table, ()))
    if mode == "new_extraction" or mode in fixture.run_id_changes_in:
        left_out |= RUN_ID_COLUMNS
    names = []
    for _cid, name, _type, _notnull, default, pk in _columns(conn, table):
        if pk or name in left_out:
            continue
        # Filled with the time of the insert by SQLite
        if default is not None and ("CURRENT_" in str(default).upper() or "now" in str(default).lower()):
            continue
        names.append(name)
    return names


def _snapshot(conn, fixture: ReingestFixture, mode: str, replaced: Iterable[str] = ()) -> Dict[str, List[tuple]]:
    """The rows of every table, as sorted tuples of (column, value) pairs.

    ``replaced``: the tables the ingestion replaces the extractor's rows in.
    """
    snapshot = {}
    for table in _tables(conn):
        if (table in PER_RUN_TABLES and table not in replaced
                and (mode == "new_extraction" or mode in fixture.run_id_changes_in)):
            continue  # kept per run: a new run adds its rows
        columns = _compared_columns(conn, table, fixture, mode)
        if not columns:
            continue
        rows = conn.execute(f'SELECT {", ".join(chr(34) + c + chr(34) for c in columns)} FROM "{table}"')
        snapshot[table] = sorted((tuple(zip(columns, tuple(row))) for row in rows), key=repr)
    return snapshot


def _dump(conn) -> Dict[str, List[tuple]]:
    """Every row of every table with all its columns: what the database holds."""
    dump = {}
    for table in _tables(conn):
        dump[table] = [tuple(row) for row in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]
    return dump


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


def _seed_rows(conn, extractor) -> Tuple[Dict[Tuple[str, str], List[int]], List[str]]:
    """Rows around the ingestion, by (table, kind), and the tables a row
    could not be seeded into.

    other_extractor: evidence 1, another extractor, under every run id an
                     ingestion uses and under another one. Must stay. In a
                     table without a column that names the extractor the row
                     is one of another extractor too, unless the extractor
                     under test is the table's one writer.
    other_evidence:  evidence 2, every run id an ingestion uses, written by
                     the extractor under test. Must stay.
    own_earlier_run: evidence 1, another run, written by the extractor
                     under test (one row per name it writes into
                     discovered_by). Must be gone when the extractor
                     declares the table, and stay otherwise.
    """
    name = extractor.metadata.name
    own_names = tuple(extractor.ingestion_discovered_by) or (name,)
    conn.execute("PRAGMA foreign_keys = OFF")
    seeded: Dict[Tuple[str, str], List[int]] = {}
    failed = []
    number = 900000
    for table in _tables(conn):
        columns = _columns(conn, table)
        names = {column[1] for column in columns}
        if not {"run_id", "evidence_id"} <= names:
            continue
        has_owner_column = bool(names & {"discovered_by", "extractor_name"})
        own_single_writer = SINGLE_WRITER_TABLES.get(table) == name
        rows = []
        if has_owner_column or not own_single_writer:
            rows += [("other_extractor", EVIDENCE_ID, run_id, "seed_extractor")
                     for run_id in (*USED_RUN_IDS, OTHER_RUN_ID)]
        rows += [("other_evidence", OTHER_EVIDENCE_ID, run_id, name) for run_id in USED_RUN_IDS]
        if "discovered_by" in names:
            rows += [("own_earlier_run", EVIDENCE_ID, OTHER_RUN_ID, own_name) for own_name in own_names]
        elif has_owner_column:
            # extractor_name holds the registered name, whatever the
            # extractor writes into discovered_by
            rows += [("own_earlier_run", EVIDENCE_ID, OTHER_RUN_ID, name)]
        elif own_single_writer:
            rows += [("own_earlier_run", EVIDENCE_ID, OTHER_RUN_ID, name)]
        for kind, evidence_id, run_id, writer in rows:
            number += 1
            values = {}
            for _cid, column, declared, notnull, default, pk in columns:
                if pk:
                    continue
                if column == "evidence_id":
                    values[column] = evidence_id
                elif column == "run_id":
                    values[column] = run_id
                elif column == "discovered_by":
                    values[column] = f"{writer}:0:{run_id}"
                elif column == "extractor_name":
                    values[column] = writer
                elif notnull and default is None:
                    values[column] = _dummy(declared, number)
            try:
                cursor = sqlite3.Connection.execute(
                    conn,
                    f'INSERT INTO "{table}" ({", ".join(chr(34) + column + chr(34) for column in values)})'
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


def _seeded_rows_wrong(conn, seeded, replaced: Iterable[str]) -> List[str]:
    """Seeded rows that are gone and must stay, or are there and must be gone.

    ``replaced``: the tables the ingestion replaces the extractor's rows in
    (``Run.replaced_tables``).
    """
    replaced_tables = set(replaced)
    wrong = []
    for (table, kind), rowids in seeded.items():
        must_be_gone = kind == "own_earlier_run" and table in replaced_tables
        for rowid in rowids:
            there = conn.execute(f'SELECT 1 FROM "{table}" WHERE rowid = ?', (rowid,)).fetchone() is not None
            if there and must_be_gone:
                wrong.append(f"{table}:{kind}:{rowid} is still there")
            elif not there and not must_be_gone:
                wrong.append(f"{table}:{kind}:{rowid} is gone")
    return wrong


# ---------------------------------------------------------------- a new extraction
def _as_new_extraction(output_dir: Path) -> int:
    """Give the output the run id of a new extraction; returns the places changed."""
    changed = 0
    for path in sorted(output_dir.rglob("*"), key=lambda item: len(item.parts), reverse=True):
        if path.is_file() and path.suffix in (".json", ".jsonl"):
            try:
                text = path.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                text = ""
            if RUN_ID in text:
                path.write_text(text.replace(RUN_ID, NEW_RUN_ID), encoding="utf-8")
                changed += 1
        if RUN_ID in path.name:
            path.rename(path.with_name(path.name.replace(RUN_ID, NEW_RUN_ID)))
            changed += 1
    return changed


# Fixtures whose output holds the run id nowhere: Firefox Cache takes it from
# the name of its run folder, bulk_extractor and SwiftBeaver take a new one
# at every ingestion (run_id_changes_in). For them "new_extraction" equals
# another mode; their rows are replaced by the extractor's name all the same.
RUN_ID_NOT_IN_OUTPUT = {"bulk_extractor", "cache_firefox", "swiftbeaver"}


class Run:
    """One extractor, its fixture output and a seeded database."""

    def __init__(self, name: str, tmp_path: Path, conn, monkeypatch):
        self.name = name
        self.fixture = FIXTURES.get(name)
        if self.fixture is None:
            pytest.fail(f"{name} has no fixture in tests/extractors/reingest_fixtures")
        self.conn = conn
        self.output_dir = tmp_path / "output"
        self.output_dir.mkdir()
        self.extra = self.fixture.build(self.output_dir, monkeypatch) or {}
        if self.extra.get("prepare"):
            self.extra["prepare"](conn)
        self.extractor_class = type(registry().get(name))
        self.seeded, failed = _seed_rows(conn, self.extractor_class())
        assert failed == []
        self.before = {table: _rowids(conn, table) for table in self.fixture.main_tables}

    @property
    def replaced_tables(self) -> Set[str]:
        """The tables an ingestion with the fixture's settings replaces the
        extractor's rows in (Bulk Extractor and Swiftbeaver: only what the
        ingestion is set to import)."""
        return set(self.extractor_class().ingestion_tables_for(self.extra.get("config", {})))

    def ingest(self, mode: str = "ingest_results", index: int = 0, callbacks: Optional[Callbacks] = None):
        config = {"evidence_label": "evidence", "evidence_id": EVIDENCE_ID, **self.extra.get("config", {})}
        if mode == "run_all_reuse":
            config["run_id"] = CONFIG_RUN_IDS[index]
        callbacks = callbacks or Callbacks()
        result = self.extractor_class().run_ingestion(self.output_dir, self.conn, EVIDENCE_ID, config, callbacks)
        return result, callbacks

    def first_ingestion(self, mode: str = "ingest_results") -> int:
        """The complete first ingestion; returns the number of its inserts."""
        self.conn.watch.count = 0
        result, callbacks = self.ingest(mode, 0)
        assert callbacks.errors == [], "ingestion 1"
        assert isinstance(result, IngestionResult)
        assert result.status == "success", result
        not_written = [table for table in self.fixture.main_tables
                       if not _rowids(self.conn, table) - self.before[table]]
        assert not_written == [], "the first ingestion wrote no row into these tables"
        return self.conn.watch.count

    def repeat_ingestion(self) -> int:
        """A complete ingestion of the same output again; returns the number
        of its inserts. (It can make fewer than the first: the row of a
        picture that is there already is not inserted again.)"""
        self.conn.watch.count = 0
        result, callbacks = self.ingest()
        assert callbacks.errors == [], "repeat ingestion"
        assert result.status == "success", result
        return self.conn.watch.count


# ---------------------------------------------------------------- tests
def test_every_registered_extractor_has_a_fixture():
    names = set(registry().list_names())
    missing = sorted(names - set(FIXTURES))
    assert not missing, f"add a fixture to tests/extractors/reingest_fixtures for: {missing}"
    assert sorted(set(FIXTURES) - names) == [], "fixtures of extractors that are not registered"


def test_every_fixture_names_a_main_table_or_why_it_writes_nothing():
    for name, fixture in FIXTURES.items():
        assert bool(fixture.main_tables) != bool(fixture.writes_nothing), name


def test_every_extractor_that_writes_rows_declares_its_tables():
    """An extractor declares the tables its ingestion writes, so its earlier
    rows there are replaced; only one whose ingestion writes nothing has none."""
    for name in registry().list_names():
        extractor = registry().get(name)
        fixture = FIXTURES[name]
        if fixture.writes_nothing:
            assert tuple(extractor.ingestion_tables) == (), name
            continue
        declared = set(extractor.ingestion_tables) | PER_RUN_TABLES | {"images"}
        assert set(fixture.main_tables) <= declared, f"{name} does not declare {set(fixture.main_tables) - declared}"


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("name", sorted(registry().list_names()))
def test_ingesting_a_run_again_leaves_the_same_rows(name, mode, tmp_path, evidence_conn, monkeypatch):
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    run.first_ingestion(mode)
    first = _snapshot(evidence_conn, run.fixture, mode, run.replaced_tables)

    if mode == "new_extraction":
        changed = _as_new_extraction(run.output_dir)
        if not run.fixture.writes_nothing:
            assert (changed == 0) == (name in RUN_ID_NOT_IN_OUTPUT), f"{changed} places of the output changed"
    result, callbacks = run.ingest(mode, 1)
    assert callbacks.errors == [], "ingestion 2"
    assert result.status == "success", result

    assert _differences(first, _snapshot(evidence_conn, run.fixture, mode, run.replaced_tables)) == {}, \
        "rows differ after the second ingestion"
    assert _seeded_rows_wrong(evidence_conn, run.seeded, run.replaced_tables) == []


def _tag_rows(conn, kind: str, row_ids: Iterable[int]) -> int:
    row = conn.execute("SELECT id FROM tags WHERE evidence_id = ? AND name = 'Relevant'", (EVIDENCE_ID,)).fetchone()
    tag_id = row[0] if row else conn.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized) VALUES (?, 'Relevant', 'relevant')", (EVIDENCE_ID,)
    ).lastrowid
    tagged = 0
    for row_id in row_ids:
        conn.execute(
            "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) VALUES (?, ?, ?, ?)",
            (tag_id, EVIDENCE_ID, kind, row_id),
        )
        tagged += 1
    return tagged


def _tags_without_a_row(conn) -> List[tuple]:
    """Tags that point at a row that is not there."""
    wrong = []
    for kind, row_id in conn.execute("SELECT artifact_type, artifact_id FROM tag_associations").fetchall():
        table = "images" if kind == "image" else TAG_ARTIFACT_TABLES[kind]
        if conn.execute(f'SELECT 1 FROM "{table}" WHERE id = ?', (row_id,)).fetchone() is None:
            wrong.append((kind, row_id))
    return wrong


@pytest.mark.parametrize("name", sorted(registry().list_names()))
def test_tags_stay_when_the_same_output_is_ingested_again(name, tmp_path, evidence_conn, monkeypatch):
    """Every row the first ingestion wrote gets a tag. The second ingestion
    writes the same rows again, so every tag has an equal row to go to.

    A column that an extractor fills with the time of the ingestion, or
    that another tool fills later, would cost every tag of that table: it
    must be left out of the comparison (``ingestion_not_compared``, or the
    lists in ``core.database.helpers.ingestion_rows``).
    """
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    kinds = {}
    for kind, table in TAG_ARTIFACT_TABLES.items():
        if table in run.replaced_tables:
            kinds.setdefault(table, kind)  # one tag type per table
    if "image_discoveries" in run.replaced_tables:
        kinds["images"] = "image"
    before = {table: _rowids(evidence_conn, table) for table in kinds}
    run.first_ingestion()
    tagged = sum(
        _tag_rows(evidence_conn, kind, sorted(_rowids(evidence_conn, table) - before[table]))
        for table, kind in kinds.items()
    )
    evidence_conn.commit()
    if not tagged:
        pytest.skip("the ingestion writes no row that can carry a tag")
    time.sleep(1.1)  # a time written at ingestion differs now

    result, callbacks = run.ingest()

    assert callbacks.errors == [] and result.status == "success", result
    assert [(lost.tag, lost.table, lost.row) for lost in result.tags_lost] == []
    assert evidence_conn.execute("SELECT COUNT(*) FROM tag_associations").fetchone()[0] == tagged
    assert _tags_without_a_row(evidence_conn) == []
    # pictures keep their rows; every other tag moved to a new row
    assert result.tags_carried == tagged - len(_rowids(evidence_conn, "images") & set(
        row[0] for row in evidence_conn.execute("SELECT artifact_id FROM tag_associations WHERE artifact_type = 'image'")
    ))


@pytest.mark.parametrize("name", sorted(registry().list_names()))
def test_a_cancelled_ingestion_changes_nothing(name, tmp_path, evidence_conn, monkeypatch):
    """A cancel in the middle of the ingestion of a new extraction: the result
    is ``cancelled`` and every table holds what it held before."""
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    run.first_ingestion()
    inserts = run.repeat_ingestion()
    held_before = _dump(evidence_conn)
    _as_new_extraction(run.output_dir)

    callbacks = Callbacks()
    watch = evidence_conn.watch
    watch.count = 0
    if inserts:
        watch.at = (inserts + 1) // 2
        watch.then = lambda: setattr(callbacks, "cancelled", True)
    else:
        callbacks.cancelled = True  # an ingestion that writes nothing: cancelled from the start
    result, _ = run.ingest(callbacks=callbacks)
    watch.at = None

    assert callbacks.cancelled, "the insert in the middle was not reached"
    assert result.status == "cancelled", result
    assert not result
    assert _dump(evidence_conn) == held_before


@pytest.mark.parametrize("position", ("first", "middle", "last"))
@pytest.mark.parametrize("name", sorted(registry().list_names()))
def test_a_write_error_leaves_the_earlier_rows_or_a_named_partial_result(
    name, position, tmp_path, evidence_conn, monkeypatch
):
    """One insert of the ingestion of a new extraction fails. The ingestion
    ends ``error`` and every table holds what it held before, or it ends
    ``partial``, has written rows and names what is missing."""
    run = Run(name, tmp_path, evidence_conn, monkeypatch)
    run.first_ingestion()
    inserts = run.repeat_ingestion()
    if not inserts:
        pytest.skip(run.fixture.writes_nothing or "the ingestion makes no insert")
    held_before = _dump(evidence_conn)
    _as_new_extraction(run.output_dir)

    def fail():
        raise sqlite3.OperationalError("disk I/O error")

    watch = evidence_conn.watch
    watch.count = 0
    failing = {"first": 1, "middle": (inserts + 1) // 2, "last": inserts}[position]
    watch.at = failing
    watch.then = fail
    result, callbacks = run.ingest()
    watch.at = None

    assert watch.reached, f"insert {failing} of {inserts} was not reached (the ingestion made {watch.count})"
    assert result.status in ("error", "partial"), result
    if result.status == "error":
        assert result.error
        assert not result
        assert _dump(evidence_conn) == held_before
    else:
        assert result.missing, "a partial result names what is missing"
        assert result.records > 0
        assert _seeded_rows_wrong(evidence_conn, run.seeded, run.replaced_tables) == []
