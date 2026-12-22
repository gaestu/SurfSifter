"""Ingesting Firefox tabs and site data again: numbers and tags of containers (#4)."""
from __future__ import annotations

import json
import sqlite3

import lz4.block
import pytest

from tests.extractors.reingest_fixtures._base import write_manifest
from tests.extractors.reingest_fixtures.firefox import _entry, browser_storage
from tests.extractors.test_reingest_all_extractors import (  # noqa: F401 (fixtures)
    EVIDENCE_ID,
    Callbacks,
    _tag_rows,
    evidence_conn,
    evidence_db,
    registry,
    template_case,
)


def _sessions(out) -> None:
    def tab(number):
        return {"index": 1, "userContextId": number, "entries": [{"url": "https://mail.example/", "title": "Mail"}]}

    data = {"windows": [{"tabs": [tab(0), tab(2)]}],
            "_closedWindows": [{"closedAt": 1700000006000, "tabs": [tab(1), tab(2)]}]}
    path = out / "sessionstore.jsonlz4"
    path.write_bytes(b"mozLz40\x00" + lz4.block.compress(json.dumps(data).encode()))
    write_manifest(out, [_entry(path, "sessions", file_type="sessionstore_jsonlz4")])


def _storage(out, monkeypatch) -> None:
    """The same site, key and value outside every container and in container 2."""
    browser_storage(out, monkeypatch)
    conn = sqlite3.connect(out / "webappsstore.sqlite")
    conn.execute("DELETE FROM webappsstore2")
    conn.executemany("INSERT INTO webappsstore2 VALUES (?, '', 'moc.elpmaxe.:https:443', 'theme', 'dark')",
                     [("",), ("^userContextId=2",)])
    conn.commit()
    conn.close()
    manifest = json.loads((out / "manifest.json").read_text())
    for location in manifest["storage_locations"]:
        if location["storage_format"] != "webappsstore":
            kind = "idb/1.sqlite" if location["storage_type"] == "indexeddb" else "ls/data.sqlite"
            location["logical_path"] = f"/p/storage/default/https+++a.example^userContextId=2/{kind}"
    (out / "manifest.json").write_text(json.dumps(manifest))


def _ingest(name, out, conn):
    callbacks = Callbacks()
    result = registry().get(name).run_ingestion(
        out, conn, EVIDENCE_ID, {"evidence_id": EVIDENCE_ID, "evidence_label": "evidence"}, callbacks)
    assert callbacks.errors == [] and result.status == "success"
    return result


def _tagged_number(conn, table, kind):
    return conn.execute(
        f"SELECT t.user_context_id FROM {table} t JOIN tag_associations a ON a.artifact_id = t.id "
        "WHERE a.artifact_type = ?", (kind,)).fetchall()


CASES = [
    ("firefox_sessions", "closed_tabs", "closed_tab"),
    ("firefox_sessions", "session_tabs", "session_tab"),
    ("firefox_browser_storage", "local_storage", "local_storage"),
]


@pytest.fixture
def output(request, tmp_path, monkeypatch):
    out = tmp_path / "output"
    out.mkdir()
    if request.param == "firefox_sessions":
        _sessions(out)
    else:
        _storage(out, monkeypatch)
    return request.param, out


@pytest.mark.parametrize("output, table, kind", CASES, indirect=["output"])
def test_tag_stays_with_the_container(output, table, kind, evidence_conn):  # noqa: F811
    """Two rows that differ in the container only: the tag was moved to the first."""
    name, out = output
    _ingest(name, out, evidence_conn)
    rows = evidence_conn.execute(f"SELECT id FROM {table} WHERE user_context_id = 2 ORDER BY id DESC").fetchall()
    _tag_rows(evidence_conn, kind, [rows[0][0]])
    evidence_conn.commit()
    for _ in range(2):
        result = _ingest(name, out, evidence_conn)
        assert result.tags_carried == 1 and list(result.tags_lost) == []
        assert [tuple(row) for row in _tagged_number(evidence_conn, table, kind)] == [(2,)]


@pytest.mark.parametrize("output, table, kind", CASES, indirect=["output"])
def test_tag_of_a_row_from_before_the_column_is_kept(output, table, kind, evidence_conn):  # noqa: F811
    name, out = output
    _ingest(name, out, evidence_conn)
    evidence_conn.execute(f"UPDATE {table} SET user_context_id = NULL")
    rows = evidence_conn.execute(f"SELECT id FROM {table} ORDER BY id").fetchall()
    tagged = _tag_rows(evidence_conn, kind, [row[0] for row in rows])
    evidence_conn.commit()
    result = _ingest(name, out, evidence_conn)
    assert result.tags_carried == tagged and list(result.tags_lost) == []
    assert None not in [row[0] for row in _tagged_number(evidence_conn, table, kind)]


@pytest.mark.parametrize("output, table, kind", CASES, indirect=["output"])
def test_one_tag_from_before_the_column_stays_with_its_container(output, table, kind, evidence_conn):  # noqa: F811
    """The rows said the same before; the tag went to the first of the new ones."""
    name, out = output
    _ingest(name, out, evidence_conn)
    rows = evidence_conn.execute(f"SELECT id FROM {table} WHERE user_context_id = 2 ORDER BY id DESC").fetchall()
    _tag_rows(evidence_conn, kind, [rows[0][0]])
    evidence_conn.execute(f"UPDATE {table} SET user_context_id = NULL")
    evidence_conn.commit()
    for _ in range(2):
        result = _ingest(name, out, evidence_conn)
        assert result.tags_carried == 1 and list(result.tags_lost) == []
        assert [tuple(row) for row in _tagged_number(evidence_conn, table, kind)] == [(2,)]


def test_tag_from_before_the_column_is_kept_when_a_row_is_gone(tmp_path, evidence_conn):  # noqa: F811
    """With another number of equal rows their places say nothing."""
    out = tmp_path / "output"
    out.mkdir()
    _sessions(out)
    _ingest("firefox_sessions", out, evidence_conn)
    (extra,) = evidence_conn.execute("SELECT MAX(id) FROM closed_tabs").fetchone()
    columns = ", ".join(row[1] for row in evidence_conn.execute("PRAGMA table_info(closed_tabs)") if row[1] != "id")
    evidence_conn.execute(f"INSERT INTO closed_tabs ({columns}) SELECT {columns} FROM closed_tabs WHERE id = ?", (extra,))
    evidence_conn.execute("UPDATE closed_tabs SET user_context_id = NULL")
    _tag_rows(evidence_conn, "closed_tab", [extra + 1])
    evidence_conn.commit()
    result = _ingest("firefox_sessions", out, evidence_conn)
    assert result.tags_carried == 1 and list(result.tags_lost) == []


@pytest.mark.parametrize("output", ["firefox_browser_storage"], indirect=True)
def test_tag_of_an_indexeddb_entry_from_before_the_column_is_kept(output, evidence_conn):  # noqa: F811
    """An entry is told by its database, whose number was empty before."""
    name, out = output
    _ingest(name, out, evidence_conn)
    evidence_conn.execute("UPDATE indexeddb_databases SET user_context_id = NULL")
    rows = evidence_conn.execute(
        "SELECT e.id FROM indexeddb_entries e JOIN indexeddb_databases d ON d.id = e.database_id "
        "WHERE d.browser = 'firefox'").fetchall()
    assert rows
    tagged = _tag_rows(evidence_conn, "indexeddb_entry", [row[0] for row in rows])
    evidence_conn.commit()
    result = _ingest(name, out, evidence_conn)
    assert result.tags_carried == tagged and list(result.tags_lost) == []


@pytest.mark.parametrize("output", ["firefox_browser_storage"], indirect=True)
def test_site_data_rows_have_the_number(output, evidence_conn):  # noqa: F811
    name, out = output
    before = {
        table: evidence_conn.execute(f"SELECT COALESCE(MAX(id), 0) FROM {table}").fetchone()[0]
        for table in ("local_storage", "indexeddb_databases")
    }
    _ingest(name, out, evidence_conn)
    numbers = {
        table: {row[0] for row in evidence_conn.execute(
            f"SELECT user_context_id FROM {table} WHERE id > ?", (first,))}
        for table, first in before.items()
    }
    assert numbers == {"local_storage": {0, 2}, "indexeddb_databases": {2}}
