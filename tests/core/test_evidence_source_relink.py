"""The new path of a relinked evidence in the case database (issue #41)."""
from __future__ import annotations

import pytest

from core.database import (
    DatabaseManager,
    EvidenceSourceChanged,
    insert_evidence,
    relink_evidence_source,
)

ADDED = "2026-12-11T10:00:00Z"
OLD = "/mnt/disk_A/suspect.E01"
NEW = "/media/archive/suspect.E01"


@pytest.fixture
def case(tmp_path):
    """A case database with one image evidence; yields (connection, evidence id)."""
    manager = DatabaseManager(tmp_path / "case", case_db_path=tmp_path / "case" / "CASE-1_surfsifter.sqlite")
    conn = manager.get_case_conn()
    with conn:
        case_id = conn.execute(
            "INSERT INTO cases(case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE-1", "Case", ADDED),
        ).lastrowid
    evidence_id = insert_evidence(
        conn,
        case_id=case_id,
        label="suspect",
        source_path=OLD,
        size=4096,
        added_at_utc=ADDED,
        partition_info="[]",
        ewf_info_json='{"version": 1}',
    )
    yield conn, evidence_id
    manager.close_all()


def _row(conn, evidence_id):
    return conn.execute(
        "SELECT source_path, size, partition_info, ewf_info_json FROM evidences WHERE id = ?",
        (evidence_id,),
    ).fetchone()


def test_insert_evidence_stores_the_image_record(case):
    conn, evidence_id = case
    assert tuple(_row(conn, evidence_id)) == (OLD, 4096, "[]", '{"version": 1}')


def test_relink_stores_the_new_path_and_record(case):
    conn, evidence_id = case
    relink_evidence_source(
        conn, evidence_id, old_source_path=OLD, new_source_path=NEW, ewf_info_json='{"version": 1, "x": 2}'
    )
    # The size and the partitions stay: the check compared them
    assert tuple(_row(conn, evidence_id)) == (NEW, 4096, "[]", '{"version": 1, "x": 2}')
    assert not conn.in_transaction


def test_relink_after_a_change_in_between_changes_nothing(case):
    """Another window relinked the evidence while this one checked the image."""
    conn, evidence_id = case
    with conn:
        conn.execute("UPDATE evidences SET source_path = ? WHERE id = ?", ("/elsewhere/suspect.E01", evidence_id))
    with pytest.raises(EvidenceSourceChanged):
        relink_evidence_source(conn, evidence_id, old_source_path=OLD, new_source_path=NEW, ewf_info_json="{}")
    assert _row(conn, evidence_id)["source_path"] == "/elsewhere/suspect.E01"
    assert _row(conn, evidence_id)["ewf_info_json"] == '{"version": 1}'
    assert not conn.in_transaction


def test_relink_of_a_removed_evidence_changes_nothing(case):
    conn, evidence_id = case
    with pytest.raises(EvidenceSourceChanged):
        relink_evidence_source(conn, evidence_id + 1, old_source_path=OLD, new_source_path=NEW, ewf_info_json="{}")
    assert _row(conn, evidence_id)["source_path"] == OLD
