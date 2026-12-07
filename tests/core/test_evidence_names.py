"""One slug per evidence of a case (issue #157).

The name of an evidence gives its folder in the case (``evidences/<slug>/``)
and its database. Two names with one slug shared both. The names are
compared by slug in one function (``evidence_with_same_slug``), which the
Add Folder form, adding an image and the write of the row use; the write
(``insert_evidence``) refuses a taken slug whoever calls it. A case that
has two rows of one slug from an earlier version still opens.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from core.database import (
    DatabaseManager,
    EvidenceNameTaken,
    evidence_label_slug,
    evidence_with_same_slug,
    free_evidence_label,
    insert_evidence,
)

ADDED = "2026-12-07T10:00:00Z"


@pytest.fixture
def case(tmp_path):
    """A case database with its case row; yields (manager, connection, case id)."""
    manager = DatabaseManager(tmp_path / "case", case_db_path=tmp_path / "case" / "CASE-1_surfsifter.sqlite")
    conn = manager.get_case_conn()
    with conn:
        case_id = conn.execute(
            "INSERT INTO cases(case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE-1", "Case", ADDED),
        ).lastrowid
    yield manager, conn, case_id
    manager.close_all()


def _insert(conn, case_id, label, source_path="/mnt/disk_A/suspect.E01") -> int:
    return insert_evidence(
        conn,
        case_id=case_id,
        label=label,
        source_path=source_path,
        size=1024,
        added_at_utc=ADDED,
    )


def _labels(conn) -> list:
    return [row[0] for row in conn.execute("SELECT label FROM evidences ORDER BY id")]


# ---------------------------------------------------------------------------
# The comparison and the proposal
# ---------------------------------------------------------------------------

def test_names_are_compared_by_slug():
    existing = ["suspect", "PC_A", "", None, "---"]

    for name in ("suspect", "Suspect", " SUSPECT ", "suspect."):
        assert evidence_with_same_slug(name, existing) == "suspect", name
    assert evidence_with_same_slug("pc-a", existing) == "PC_A"
    assert evidence_with_same_slug("PC A", existing) == "PC_A"
    assert evidence_with_same_slug("suspect_2", existing) is None
    assert evidence_with_same_slug("suspect2", existing) is None
    # A name without a letter or digit names no folder, so it shares none
    assert evidence_with_same_slug("___", existing) is None
    assert evidence_label_slug("___") is None
    assert evidence_label_slug("PC_A") == "pc-a"


def test_the_proposed_name_is_free_by_slug():
    assert free_evidence_label("suspect", ["other"]) == "suspect"
    assert free_evidence_label("suspect", ["suspect"]) == "suspect_2"
    assert free_evidence_label("suspect", ["suspect", "suspect_2"]) == "suspect_3"
    # Taken by slug, not by text
    assert free_evidence_label("suspect", ["SUSPECT", "Suspect-2"]) == "suspect_3"
    assert free_evidence_label("PC_A", ["pc-a"]) == "PC_A_2"


def test_the_proposed_name_fits_the_longest_name():
    long_name = "a" * 64

    proposed = free_evidence_label(long_name, [long_name], max_length=64)

    assert proposed == "a" * 62 + "_2"
    assert evidence_with_same_slug(proposed, [long_name]) is None


# ---------------------------------------------------------------------------
# The check where the row is written
# ---------------------------------------------------------------------------

def test_two_images_with_one_file_name_get_two_folders_and_two_databases(case):
    manager, conn, case_id = case
    first = _insert(conn, case_id, "suspect", "/mnt/disk_A/suspect.E01")

    with pytest.raises(EvidenceNameTaken) as raised:
        _insert(conn, case_id, "suspect", "/mnt/disk_B/suspect.E01")
    assert raised.value.existing_label == "suspect"
    assert "already has an evidence named 'suspect'" in str(raised.value)
    assert _labels(conn) == ["suspect"]
    assert not conn.in_transaction

    second = _insert(conn, case_id, "suspect_2", "/mnt/disk_B/suspect.E01")

    assert _labels(conn) == ["suspect", "suspect_2"]
    first_db = manager.evidence_db_path(first, "suspect", create_dirs=False)
    second_db = manager.evidence_db_path(second, "suspect_2", create_dirs=False)
    assert first_db != second_db
    assert first_db.parent != second_db.parent


@pytest.mark.parametrize(
    "first,second",
    [("PC_A", "pc-a"), ("Disk Image", "disk_image"), ("suspect", "suspect"), ("Laptop", " LAPTOP ")],
)
def test_a_name_with_a_taken_slug_is_refused(case, first, second):
    _manager, conn, case_id = case
    _insert(conn, case_id, first)

    with pytest.raises(EvidenceNameTaken):
        _insert(conn, case_id, second, "/mnt/other/image.E01")

    assert _labels(conn) == [first]


def test_a_name_without_a_letter_or_digit_is_refused(case):
    _manager, conn, case_id = case

    with pytest.raises(ValueError, match="no letter or digit"):
        _insert(conn, case_id, "___")

    assert _labels(conn) == []


def test_the_name_is_stored_as_given(case):
    _manager, conn, case_id = case

    _insert(conn, case_id, "Suspect Laptop (A)")

    assert _labels(conn) == ["Suspect Laptop (A)"]


def test_a_removed_evidence_frees_its_name(case):
    _manager, conn, case_id = case
    evidence_id = _insert(conn, case_id, "suspect")
    with conn:
        conn.execute("DELETE FROM evidences WHERE id = ?", (evidence_id,))

    new_id = _insert(conn, case_id, "suspect")

    assert _labels(conn) == ["suspect"]
    assert new_id != evidence_id  # ids are not used again: the logs are named by id


def test_the_check_runs_inside_a_transaction_of_the_caller(case):
    _manager, conn, case_id = case
    _insert(conn, case_id, "suspect")
    conn.execute("UPDATE cases SET title = 'Changed' WHERE id = ?", (case_id,))
    assert conn.in_transaction

    with pytest.raises(EvidenceNameTaken):
        _insert(conn, case_id, "SUSPECT")
    _insert(conn, case_id, "other")
    conn.commit()

    assert _labels(conn) == ["suspect", "other"]


def test_another_connection_sees_the_refusal(case):
    """A second window on the same case writes through its own connection."""
    manager, conn, case_id = case
    _insert(conn, case_id, "suspect")
    other = sqlite3.connect(manager.case_db_path)
    try:
        with pytest.raises(EvidenceNameTaken):
            _insert(other, case_id, "suspect")
    finally:
        other.close()

    assert _labels(conn) == ["suspect"]


def test_a_case_with_two_rows_of_one_slug_still_opens_and_works(case):
    """An earlier version could write two rows of one slug; they stay as they are."""
    from app.data.case_data import CaseDataAccess

    manager, conn, case_id = case
    with conn:
        for source in ("/mnt/disk_A/suspect.E01", "/mnt/disk_B/suspect.E01"):
            conn.execute(
                "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
                (case_id, "suspect", source, ADDED),
            )

    data = CaseDataAccess(Path(manager.case_folder), db_path=manager.case_db_path)
    try:
        assert [evidence["label"] for evidence in data.list_evidences()] == ["suspect", "suspect"]
    finally:
        data.close()

    # A new name is added; the slug of the two rows stays taken
    _insert(conn, case_id, "other")
    with pytest.raises(EvidenceNameTaken):
        _insert(conn, case_id, "suspect")
    assert _labels(conn) == ["suspect", "suspect", "other"]
    assert free_evidence_label("suspect", _labels(conn)) == "suspect_2"
