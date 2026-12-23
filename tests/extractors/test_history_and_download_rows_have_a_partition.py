"""Every row of ``browser_history`` and ``browser_downloads`` names the
partition of its file (#259).

The same path can exist on two partitions, for example two Windows
installations with the same user name. Chromium Downloads and Firefox History
stored their rows without the partition of the manifest entry. The extractors
under test are those that declare one of the two tables in
``ingestion_tables``, so a new one is tested without a change here.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry
from tests.fixtures.files_not_read import RunLog

TABLES = ("browser_history", "browser_downloads")
WRITERS = [
    (name, table)
    for name in sorted(registry().list_names())
    for table in TABLES
    if table in registry().get(name).ingestion_tables
]
PATH_KEYS = ("extracted_path", "local_path", "local_filename")


def _ingest(name: str, output_dir: Path, conn, evidence_id: int) -> None:
    log = RunLog()
    result = type(registry().get(name))().run_ingestion(
        output_dir, conn, evidence_id, {"evidence_label": "evidence", "evidence_id": evidence_id}, log
    )
    assert (result.status, log.errors) == ("success", [])


def _change_entries(output_dir: Path, change) -> None:
    path = output_dir / "manifest.json"
    manifest = json.loads(path.read_text())
    manifest["files"] = change(manifest["files"])
    path.write_text(json.dumps(manifest))


def _also_on_partition_2(output_dir: Path):
    """The files of partition 1 a second time, at the same paths of
    partition 2, with copies of their own (of the same name: the stand-in of
    the ESE reader goes by it)."""
    def change(entries):
        others = []
        for entry in entries:
            other = {**entry, "partition_index": 2}
            for key in PATH_KEYS:
                if entry.get(key):
                    copy = Path(entry[key])
                    other[key] = str(Path("p2") / copy)
                    (output_dir / other[key]).parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(output_dir / copy, output_dir / other[key])
            others.append(other)
        return [*entries, *others]
    return change


def _partitions(conn, table: str) -> list:
    return [row[0] for row in conn.execute(f"SELECT partition_index FROM {table} ORDER BY id")]


@pytest.fixture
def output(tmp_path, monkeypatch):
    def build(name: str) -> Path:
        output_dir = tmp_path / "output"
        output_dir.mkdir()
        FIXTURES[name].build(output_dir, monkeypatch)
        return output_dir
    return build


def test_the_two_extractors_of_the_issue_are_among_the_writers() -> None:
    assert {("chromium_downloads", "browser_downloads"), ("firefox_history", "browser_history")} <= set(WRITERS)


@pytest.mark.parametrize(("name", "table"), WRITERS)
def test_the_same_path_on_two_partitions(name, table, output, evidence_db, case_context) -> None:
    output_dir = output(name)
    _change_entries(output_dir, _also_on_partition_2(output_dir))

    _ingest(name, output_dir, evidence_db, case_context.evidence_id)

    partitions = _partitions(evidence_db, table)
    assert set(partitions) == {1, 2}
    assert partitions.count(1) == partitions.count(2)


ISSUE = [("chromium_downloads", "browser_downloads", "browser_download"),
         ("firefox_history", "browser_history", "browser_history")]


@pytest.mark.parametrize(("name", "table", "_kind"), ISSUE)
def test_a_manifest_without_the_partition_gives_no_partition(
    name, table, _kind, output, evidence_db, case_context
) -> None:
    output_dir = output(name)
    _change_entries(output_dir, lambda entries: [
        {key: value for key, value in entry.items() if key != "partition_index"} for entry in entries
    ])

    _ingest(name, output_dir, evidence_db, case_context.evidence_id)

    assert set(_partitions(evidence_db, table)) == {None}


@pytest.mark.parametrize(("name", "table", "kind"), ISSUE)
def test_the_tags_of_rows_stored_without_a_partition_stay(
    name, table, kind, output, evidence_db, case_context
) -> None:
    """In a case of an earlier version the rows have no partition: at a new
    ingestion each tag goes to the row of the file it was put on."""
    evidence_id = case_context.evidence_id
    output_dir = output(name)
    _change_entries(output_dir, _also_on_partition_2(output_dir))
    _ingest(name, output_dir, evidence_db, evidence_id)
    old_ids = [row[0] for row in evidence_db.execute(f"SELECT id FROM {table} ORDER BY id")]
    evidence_db.execute(f"UPDATE {table} SET partition_index = NULL")
    evidence_db.execute(
        "INSERT INTO tags (id, evidence_id, name, name_normalized) VALUES (1, ?, 'Relevant', 'relevant')",
        (evidence_id,),
    )
    # The first row of the second file: its twin is a row of the first file
    tagged = old_ids[len(old_ids) // 2]
    evidence_db.execute(
        "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) VALUES (1, ?, ?, ?)",
        (evidence_id, kind, tagged),
    )
    evidence_db.commit()

    _ingest(name, output_dir, evidence_db, evidence_id)

    [row] = evidence_db.execute(
        f"SELECT t.partition_index FROM tag_associations a JOIN {table} t ON t.id = a.artifact_id"
    ).fetchall()
    assert row[0] == 2
