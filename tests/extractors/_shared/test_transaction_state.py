"""
The state of a copied registry hive or ESE database (issue #176).

``hive_state`` and ``ese_state`` read the header of a copy: clean, dirty, or
unknown for a file that has no such header. ``record_copy_state`` writes the
state into the manifest entry at the extraction, ``report_read_state``
writes the warning of a dirty copy at the ingestion. The runs of the
extractors are in ``tests/extractors/test_dirty_state_reported.py``.
"""
from __future__ import annotations

import json

import pytest

from extractors._shared.transaction_state import (
    CLEAN,
    DIRTY,
    ESE_DATABASE,
    MANIFEST_KEY,
    REGISTRY_HIVE,
    UNKNOWN,
    TransactionState,
    ese_state,
    hive_state,
    record_copy_state,
    report_read_state,
    state_of,
    warning_text,
)
from tests.fixtures.file_list_discovery import logged_texts, mock_callbacks
from tests.fixtures.transaction_headers import ese_header, hive_header

HIVE_PATH = "/Users/alice/NTUSER.DAT"
DATABASE_PATH = "/Users/alice/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat"


def written(tmp_path, content: bytes, name: str = "copy"):
    path = tmp_path / name
    path.write_bytes(content)
    return path


# ---------------------------------------------------------------- registry hive
def test_hive_with_equal_sequence_numbers_is_clean(tmp_path):
    state = hive_state(written(tmp_path, hive_header(41, 41)))

    assert state.state == CLEAN
    assert not state.dirty
    assert state.record() == {
        "state": "clean", "primary_sequence": 41, "secondary_sequence": 41, "checksum_valid": True,
    }


def test_hive_with_different_sequence_numbers_is_dirty(tmp_path):
    state = hive_state(written(tmp_path, hive_header(42, 41)))

    assert state.state == DIRTY
    assert state.dirty
    assert state.record() == {
        "state": "dirty", "primary_sequence": 42, "secondary_sequence": 41, "checksum_valid": True,
    }
    assert state.reason() == "sequence numbers 42 and 41"


def test_hive_with_a_wrong_header_checksum_is_dirty(tmp_path):
    state = hive_state(written(tmp_path, hive_header(41, 41, checksum_ok=False)))

    assert state.state == DIRTY
    assert state.details["checksum_valid"] is False
    assert state.reason() == "header checksum wrong"


def test_hive_with_both_faults_names_both(tmp_path):
    state = hive_state(written(tmp_path, hive_header(42, 41, checksum_ok=False)))

    assert state.reason() == "sequence numbers 42 and 41, header checksum wrong"


def test_hive_header_alone_is_enough(tmp_path):
    """Only the base block is read: the first 512 bytes."""
    assert hive_state(written(tmp_path, hive_header(42, 41, size=512))).state == DIRTY


@pytest.mark.parametrize("checksum", [0, 0xFFFFFFFF])
def test_checksum_values_that_are_never_stored(tmp_path, checksum):
    """A checksum that works out as 0 is stored as 1, one of -1 as -2."""
    import struct

    block = bytearray(hive_header(0, 0))
    # Everything the checksum covers is zero but the signature and one
    # group that makes the XOR of all groups the wanted value
    block[4:508] = bytes(504)
    signature = struct.unpack_from("<I", block, 0)[0]
    struct.pack_into("<I", block, 100, signature ^ checksum)
    struct.pack_into("<I", block, 508, 1 if checksum == 0 else 0xFFFFFFFE)

    assert hive_state(written(tmp_path, bytes(block))).details["checksum_valid"] is True


@pytest.mark.parametrize(
    "content, reason",
    [
        (b"", "shorter than a hive header"),
        (hive_header()[:511], "shorter than a hive header"),
        (b"\x00" * 4096, "no regf signature"),
        (hive_header(42, 41, file_type=6), "not the primary file of a hive (file type 6)"),
    ],
    ids=["empty", "short", "other content", "transaction log"],
)
def test_file_that_is_no_hive_has_an_unknown_state(tmp_path, content, reason):
    state = hive_state(written(tmp_path, content))

    assert state.state == UNKNOWN
    assert not state.dirty
    assert state.record() == {"state": "unknown", "reason": reason}


def test_hive_that_is_not_there_has_an_unknown_state(tmp_path):
    state = hive_state(tmp_path / "missing")

    assert state.record() == {"state": "unknown", "reason": "the file could not be read"}


# ---------------------------------------------------------------- ESE database
def test_database_in_clean_shutdown_is_clean(tmp_path):
    state = ese_state(written(tmp_path, ese_header(3)))

    assert state.state == CLEAN
    assert state.record() == {
        "state": "clean", "database_state": 3, "database_state_name": "clean shutdown",
    }


@pytest.mark.parametrize(
    "number, name",
    [
        (1, "just created"),
        (2, "dirty shutdown"),
        (4, "being converted"),
        (5, "force detach"),
        (0, "not known"),
        (9, "not known"),
    ],
)
def test_database_in_any_other_state_is_dirty(tmp_path, number, name):
    state = ese_state(written(tmp_path, ese_header(number)))

    assert state.state == DIRTY
    assert state.record() == {
        "state": "dirty", "database_state": number, "database_state_name": name,
    }
    assert state.reason() == f"database state: {name} ({number})"


@pytest.mark.parametrize(
    "content, reason",
    [
        (b"", "shorter than an ESE header"),
        (ese_header(2)[:55], "shorter than an ESE header"),
        (b"\x00" * 4096, "no ESE signature"),
        (hive_header(42, 41), "no ESE signature"),
    ],
    ids=["empty", "short", "other content", "a hive"],
)
def test_file_that_is_no_database_has_an_unknown_state(tmp_path, content, reason):
    state = ese_state(written(tmp_path, content))

    assert state.record() == {"state": "unknown", "reason": reason}


def test_database_that_is_not_there_has_an_unknown_state(tmp_path):
    assert ese_state(tmp_path / "missing").state == UNKNOWN


def test_state_of_reads_by_kind(tmp_path):
    hive = written(tmp_path, hive_header(42, 41), "hive")
    database = written(tmp_path, ese_header(2), "database")

    assert state_of(hive, REGISTRY_HIVE).kind == REGISTRY_HIVE
    assert state_of(database, ESE_DATABASE).kind == ESE_DATABASE
    # A hive read as a database is no database, and the other way round
    assert state_of(hive, ESE_DATABASE).state == UNKNOWN
    assert state_of(database, REGISTRY_HIVE).state == UNKNOWN


# ---------------------------------------------------------------- the warning
def test_warning_of_a_hive_names_the_file_the_reason_and_the_meaning(tmp_path):
    text = warning_text(hive_state(written(tmp_path, hive_header(42, 41))), HIVE_PATH, 3)

    assert text.startswith(
        "Registry hive /Users/alice/NTUSER.DAT (partition 3) is in a dirty state "
        "(sequence numbers 42 and 41): "
    )
    assert "transaction logs beside it (.LOG1, .LOG2), which are not read" in text
    assert text.endswith(
        "Keys and values that were changed last may be missing, have their earlier content, "
        "or still be shown although they were deleted"
    )


def test_warning_of_a_database_names_the_file_the_reason_and_the_meaning(tmp_path):
    text = warning_text(ese_state(written(tmp_path, ese_header(2))), DATABASE_PATH, 3)

    assert text.startswith(
        f"ESE database {DATABASE_PATH} (partition 3) was not shut down cleanly "
        "(database state: dirty shutdown (2)): "
    )
    assert "log files beside it, which are not applied" in text
    assert text.endswith(
        "Records that were changed last may be missing, have their earlier content, "
        "or still be shown although they were deleted"
    )


def test_warning_without_a_partition_leaves_it_out(tmp_path):
    text = warning_text(hive_state(written(tmp_path, hive_header(42, 41))), HIVE_PATH, None)

    assert text.startswith("Registry hive /Users/alice/NTUSER.DAT is in a dirty state")


def test_warning_for_a_log_keeps_a_name_from_the_evidence_on_one_line(tmp_path):
    state = hive_state(written(tmp_path, hive_header(42, 41)))
    name = "/Users/al\nice<b>/NTUSER.DAT"

    assert name in warning_text(state, name, 1)
    for_log = warning_text(state, name, 1, for_log=True)
    assert "\n" not in for_log
    assert "<b>" not in for_log
    assert "/Users/al\\nice\\x3cb\\x3e/NTUSER.DAT" in for_log


# ---------------------------------------------------------------- extraction
def test_record_copy_state_of_a_dirty_hive(tmp_path):
    copy = written(tmp_path, hive_header(42, 41))
    entry = {"copy_status": "ok"}
    manifest = {"status": "ok", "notes": []}
    callbacks = mock_callbacks()

    state = record_copy_state(
        entry, copy, REGISTRY_HIVE,
        source_path=HIVE_PATH, partition_index=3, manifest_data=manifest, callbacks=callbacks,
    )

    assert state.dirty
    assert entry[MANIFEST_KEY] == {
        "state": "dirty", "primary_sequence": 42, "secondary_sequence": 41, "checksum_valid": True,
    }
    assert manifest["notes"] == [warning_text(state, HIVE_PATH, 3)]
    # The file was read in full: the run does not end partial
    assert manifest["status"] == "ok"
    warnings = [call.args[0] for call in callbacks.on_log.call_args_list if call.args[1] == "warning"]
    assert warnings == [warning_text(state, HIVE_PATH, 3, for_log=True)]


@pytest.mark.parametrize(
    "content, kind, expected",
    [
        (hive_header(41, 41), REGISTRY_HIVE, "clean"),
        (b"no hive", REGISTRY_HIVE, "unknown"),
        (ese_header(3), ESE_DATABASE, "clean"),
        (b"no database", ESE_DATABASE, "unknown"),
    ],
)
def test_record_copy_state_of_a_file_that_is_not_dirty(tmp_path, content, kind, expected):
    entry = {}
    manifest = {"status": "ok", "notes": []}
    callbacks = mock_callbacks()

    record_copy_state(
        entry, written(tmp_path, content), kind,
        source_path=HIVE_PATH, partition_index=3, manifest_data=manifest, callbacks=callbacks,
    )

    assert entry[MANIFEST_KEY]["state"] == expected
    assert manifest == {"status": "ok", "notes": []}
    assert logged_texts(callbacks) == []


def test_record_copy_state_of_a_dirty_database(tmp_path):
    entry = {}
    manifest = {"status": "ok"}

    record_copy_state(
        entry, written(tmp_path, ese_header(2)), ESE_DATABASE,
        source_path=DATABASE_PATH, partition_index=None, manifest_data=manifest,
        callbacks=mock_callbacks(),
    )

    assert entry[MANIFEST_KEY] == {
        "state": "dirty", "database_state": 2, "database_state_name": "dirty shutdown",
    }
    assert len(manifest["notes"]) == 1
    assert manifest["notes"][0].startswith(f"ESE database {DATABASE_PATH} was not shut down cleanly")


# ---------------------------------------------------------------- ingestion
@pytest.fixture
def evidence_conn(case_context):
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        yield conn
    finally:
        conn.close()


def warning_rows(conn) -> list:
    conn.row_factory = None
    return conn.execute(
        "SELECT evidence_id, run_id, extractor_name, warning_type, severity, category, "
        "artifact_type, source_file, item_name, item_value, context_json FROM extraction_warnings"
    ).fetchall()


def test_report_read_state_of_a_dirty_hive_writes_log_and_warning(tmp_path, evidence_conn, case_context):
    callbacks = mock_callbacks()

    state = report_read_state(
        written(tmp_path, hive_header(42, 41)), REGISTRY_HIVE,
        source_path=HIVE_PATH, partition_index=3, callbacks=callbacks,
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        run_id="run-1", extractor_name="ie_typed_urls", artifact_type="typed_urls",
    )

    assert state.dirty
    warnings = [call.args[0] for call in callbacks.on_log.call_args_list if call.args[1] == "warning"]
    assert warnings == [warning_text(state, HIVE_PATH, 3, for_log=True)]
    [row] = warning_rows(evidence_conn)
    assert row[:10] == (
        case_context.evidence_id, "run-1", "ie_typed_urls", "transaction_log_not_applied",
        "warning", "registry", "typed_urls", HIVE_PATH, "NTUSER.DAT",
        "sequence numbers 42 and 41; the transaction logs beside the file are not applied: "
        "what was changed last may be missing or have its earlier content, "
        "what was deleted last may still be shown",
    )
    assert json.loads(row[10]) == {
        "partition_index": 3, "kind": "registry_hive", "state": "dirty",
        "primary_sequence": 42, "secondary_sequence": 41, "checksum_valid": True,
    }


def test_report_read_state_of_a_dirty_database_writes_log_and_warning(tmp_path, evidence_conn, case_context):
    report_read_state(
        written(tmp_path, ese_header(2)), ESE_DATABASE,
        source_path=DATABASE_PATH, partition_index=2, callbacks=mock_callbacks(),
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        run_id="run-1", extractor_name="ie_history", artifact_type="webcache",
    )

    [row] = warning_rows(evidence_conn)
    assert row[2:10] == (
        "ie_history", "transaction_log_not_applied", "warning", "database", "webcache",
        DATABASE_PATH, "WebCacheV01.dat",
        "database state: dirty shutdown (2); the log files beside the file are not applied: "
        "what was changed last may be missing or have its earlier content, "
        "what was deleted last may still be shown",
    )


def test_report_read_state_of_a_run_without_an_id_writes_the_row(tmp_path, evidence_conn, case_context):
    """``run_id`` of the table is NOT NULL: an output without a run id still gets its row."""
    report_read_state(
        written(tmp_path, hive_header(42, 41)), REGISTRY_HIVE,
        source_path=HIVE_PATH, partition_index=None, callbacks=mock_callbacks(),
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        run_id=None, extractor_name="system_registry",
    )

    [row] = warning_rows(evidence_conn)
    assert row[1] == ""


def test_the_example_of_the_wiki_is_the_warning_of_the_code():
    """The wiki quotes the warning: it is the text of ``warning_text``."""
    from pathlib import Path

    wiki = Path(__file__).parents[3] / "docs/wiki/features/extraction/Overview.md"
    state = TransactionState(
        REGISTRY_HIVE, DIRTY, {"primary_sequence": 185416, "secondary_sequence": 185415, "checksum_valid": True}
    )
    text = warning_text(state, HIVE_PATH, 2)

    assert f"`{text}`" in wiki.read_text(encoding="utf-8")


def test_report_read_state_takes_the_name_from_a_windows_path(tmp_path, evidence_conn, case_context):
    report_read_state(
        written(tmp_path, hive_header(42, 41)), REGISTRY_HIVE,
        source_path="C:\\Users\\alice\\NTUSER.DAT", partition_index=None, callbacks=mock_callbacks(),
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        run_id="run-1", extractor_name="system_registry",
    )

    [row] = warning_rows(evidence_conn)
    assert row[7:9] == ("C:\\Users\\alice\\NTUSER.DAT", "NTUSER.DAT")


def test_report_read_state_leaves_the_row_in_the_open_transaction(tmp_path, evidence_conn, case_context):
    """The ingestion frame decides whether the rows of an ingestion stay."""
    report_read_state(
        written(tmp_path, hive_header(42, 41)), REGISTRY_HIVE,
        source_path=HIVE_PATH, partition_index=3, callbacks=mock_callbacks(),
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        run_id="run-1", extractor_name="system_registry",
    )
    assert evidence_conn.in_transaction

    evidence_conn.rollback()

    assert warning_rows(evidence_conn) == []


@pytest.mark.parametrize(
    "content, kind",
    [
        (hive_header(41, 41), REGISTRY_HIVE),
        (b"regf fake", REGISTRY_HIVE),
        (ese_header(3), ESE_DATABASE),
        (b"fake ese " * 20, ESE_DATABASE),
    ],
    ids=["clean hive", "no hive", "clean database", "no database"],
)
def test_report_read_state_of_a_file_that_is_not_dirty_writes_nothing(
    tmp_path, evidence_conn, case_context, content, kind,
):
    callbacks = mock_callbacks()

    state = report_read_state(
        written(tmp_path, content), kind,
        source_path=HIVE_PATH, partition_index=3, callbacks=callbacks,
        evidence_conn=evidence_conn, evidence_id=case_context.evidence_id,
        run_id="run-1", extractor_name="system_registry",
    )

    assert not state.dirty
    assert logged_texts(callbacks) == []
    assert warning_rows(evidence_conn) == []
