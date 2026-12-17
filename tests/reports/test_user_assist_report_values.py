"""Focus time and last run of a UserAssist row in the report modules (#166).

The rows of the main tests are built by the registry parser
(``_process_user_assist``) and stored as Registry Reader's ingestion stores
them; the tests of damaged values store hand-written extra_json. If the
parser and a module disagree on a key again, the cells show "—" and the
tests fail.

The System Summary (Execution History) and the Application Execution module
read both values with ``reports.user_assist.user_assist_times``, so they show
the same text for the same row.
"""

from __future__ import annotations

import codecs
import html
import json
import re
import sqlite3
import struct
from typing import List, Optional, Tuple
from unittest.mock import MagicMock, Mock

import pytest

from core.database import DatabaseManager, insert_os_indicators
from extractors.system.registry.parser import _process_user_assist
from reports.modules.application_execution.module import ApplicationExecutionModule
from reports.modules.system_summary.module import SystemSummaryModule
from reports.user_assist import user_assist_times

EVIDENCE_ID = 1
PROGRAM = "C:\\Program Files\\Google\\Chrome\\chrome.exe"
# FILETIME of 2024-07-29 22:09:26 UTC
LAST_RUN_FILETIME = 133667645663557812
# 2 minutes 5.5 seconds
FOCUS_TIME_MS = 125_500

# What the cells show for the row above
EXPECTED_FOCUS_TIME = "2m 5s"
EXPECTED_LAST_RUN = {"eu": "29.07.2024 22:09", "us": "07/29/2024 22:09"}
MISSING = "—"


@pytest.fixture
def evidence_db(tmp_path) -> sqlite3.Connection:
    """Migrated, empty evidence database."""
    case_path = tmp_path / "case"
    case_path.mkdir()
    case_db_path = case_path / "CASE-1_surfsifter.sqlite"
    case_conn = sqlite3.connect(case_db_path)
    case_conn.execute(
        """
        CREATE TABLE IF NOT EXISTS evidences (
            id INTEGER PRIMARY KEY,
            label TEXT NOT NULL,
            source_path TEXT NOT NULL,
            evidence_slug TEXT NOT NULL
        )
        """
    )
    case_conn.execute(
        "INSERT INTO evidences (id, label, source_path, evidence_slug) "
        "VALUES (1, 'EV-001', '/test.E01', 'ev-001')"
    )
    case_conn.commit()
    case_conn.close()
    return DatabaseManager(case_path, case_db_path=case_db_path).get_evidence_conn(
        EVIDENCE_ID, label="EV-001"
    )


def _v5_data(focus_time_ms: int, last_run_filetime: int) -> bytes:
    """A 72-byte version 5 (Windows 7+) UserAssist value."""
    data = bytearray(72)
    struct.pack_into("<I", data, 4, 7)  # run count
    struct.pack_into("<I", data, 8, 3)  # focus count
    struct.pack_into("<I", data, 12, focus_time_ms)
    struct.pack_into("<Q", data, 60, last_run_filetime)
    return bytes(data)


def _v3_data(last_run_filetime: int) -> bytes:
    """A 16-byte version 3 (Windows XP) UserAssist value: no focus time."""
    data = bytearray(16)
    struct.pack_into("<I", data, 4, 7 + 5)
    struct.pack_into("<Q", data, 8, last_run_filetime)
    return bytes(data)


def _parse_user_assist_value(data: bytes):
    """The finding of the registry parser for one UserAssist value."""
    key = MagicMock()
    key.header.last_modified = "2024-08-01 12:00:00"
    value = Mock()
    value.name = codecs.encode(PROGRAM, "rot_13")
    value.value = data
    key.iter_values.return_value = [value]
    key_def = {"indicator": "execution:user_assist", "confidence": 0.90}

    findings: list = []
    _process_user_assist(
        key, key_def, {"name": "user_activity"}, {"provenance": "registry"},
        "NTUSER.DAT", findings, "Software\\...\\UserAssist\\{GUID}\\Count",
    )
    assert len(findings) == 1
    return findings[0]


def _store_registry_reader_row(conn: sqlite3.Connection, data: bytes) -> None:
    """Parse one UserAssist value and store the finding as the ingestion does."""
    finding = _parse_user_assist_value(data)

    # The record of `extractors/system/registry/ingestion.py` (the dict built
    # for `insert_os_indicators` in `run_registry_ingestion`)
    insert_os_indicators(conn, EVIDENCE_ID, [{
        "type": finding.name if ":" in finding.name else "registry",
        "name": finding.name,
        "value": finding.value,
        "path": finding.path,
        "hive": finding.hive,
        "confidence": finding.confidence,
        "provenance": finding.provenance,
        "extra_json": finding.extra_json,
        "run_id": "run-1",
        "partition_index": 1,
    }])
    conn.commit()


def _store_extra_json(conn: sqlite3.Connection, extra_json: Optional[str]) -> None:
    """Store a UserAssist row with the given (damaged) extra_json."""
    # Hand-written, with the columns of the record of
    # `extractors/system/registry/ingestion.py` (the dict built for
    # `insert_os_indicators` in `run_registry_ingestion`)
    insert_os_indicators(conn, EVIDENCE_ID, [{
        "type": "execution:user_assist",
        "name": "execution:user_assist",
        "value": PROGRAM,
        "path": "Software\\...\\UserAssist\\{GUID}\\Count\\x",
        "hive": "NTUSER.DAT",
        "confidence": "0.9",
        "provenance": "registry",
        "extra_json": extra_json,
        "run_id": "run-1",
        "partition_index": 1,
    }])
    conn.commit()


def _cells(rendered: str, column: str) -> List[str]:
    """Return the text of the cells of a column, unescaped."""
    pattern = rf'<td class="col-{column}">(.*?)</td>'
    return [html.unescape(cell).strip() for cell in re.findall(pattern, rendered, re.S)]


def _system_summary_cells(conn: sqlite3.Connection, date_format: str = "eu") -> Tuple[List[str], List[str], str]:
    rendered = SystemSummaryModule().render(
        conn, EVIDENCE_ID,
        {"sections": ["execution_history"], "_date_format": date_format},
    )
    return _cells(rendered, "focus-time"), _cells(rendered, "last-run"), rendered


def _application_execution_cells(conn: sqlite3.Connection, date_format: str = "eu") -> Tuple[List[str], List[str], str]:
    rendered = ApplicationExecutionModule().render(
        conn, EVIDENCE_ID,
        {"show_focus_time": True, "_date_format": date_format},
    )
    return _cells(rendered, "focus-time"), _cells(rendered, "last-run"), rendered


def test_parser_writes_the_keys_the_reports_read():
    """The keys of the parser's extra_json: if one is renamed, this names it."""
    finding = _parse_user_assist_value(_v5_data(FOCUS_TIME_MS, LAST_RUN_FILETIME))
    extra = json.loads(finding.extra_json)
    assert extra["focus_time_ms"] == FOCUS_TIME_MS
    assert extra["last_run_utc"].startswith("2024-07-29T22:09:26")


@pytest.mark.parametrize("date_format", ["eu", "us"])
def test_system_summary_shows_focus_time_and_last_run(evidence_db, date_format):
    """The Execution History shows both values of a row of Registry Reader."""
    _store_registry_reader_row(evidence_db, _v5_data(FOCUS_TIME_MS, LAST_RUN_FILETIME))

    focus, last_run, rendered = _system_summary_cells(evidence_db, date_format)

    assert PROGRAM in html.unescape(rendered)
    assert focus == [EXPECTED_FOCUS_TIME]
    assert last_run == [EXPECTED_LAST_RUN[date_format]]


@pytest.mark.parametrize("date_format", ["eu", "us"])
def test_both_modules_show_the_same_values(evidence_db, date_format):
    """Same row, same text in the System Summary and Application Execution."""
    _store_registry_reader_row(evidence_db, _v5_data(FOCUS_TIME_MS, LAST_RUN_FILETIME))

    summary_focus, summary_last_run, _ = _system_summary_cells(evidence_db, date_format)
    execution_focus, execution_last_run, _ = _application_execution_cells(evidence_db, date_format)

    assert execution_focus == [EXPECTED_FOCUS_TIME]
    assert execution_last_run == [EXPECTED_LAST_RUN[date_format]]
    assert summary_focus == execution_focus
    assert summary_last_run == execution_last_run


def test_missing_values_show_a_dash_in_both_modules(evidence_db):
    """No focus time (Windows XP value) and no last run (FILETIME 0): "—", not 0."""
    _store_registry_reader_row(evidence_db, _v3_data(last_run_filetime=0))

    for focus, last_run, _ in (
        _system_summary_cells(evidence_db),
        _application_execution_cells(evidence_db),
    ):
        assert focus == [MISSING]
        assert last_run == [MISSING]


def test_zero_focus_time_shows_0s_in_both_modules(evidence_db):
    """A focus time of 0 ms is shown as "0s" by both modules (#194): the
    program ran and never had the focus; only a missing value is "—"."""
    _store_registry_reader_row(evidence_db, _v5_data(0, LAST_RUN_FILETIME))

    for focus, last_run, _ in (
        _system_summary_cells(evidence_db),
        _application_execution_cells(evidence_db),
    ):
        assert focus == ["0s"]
        assert last_run == [EXPECTED_LAST_RUN["eu"]]


def test_xp_value_has_no_focus_time_and_the_same_last_run(evidence_db):
    """A version 3 (Windows XP) value: "—" for the focus time, the last run in both modules."""
    _store_registry_reader_row(evidence_db, _v3_data(LAST_RUN_FILETIME))

    for focus, last_run, _ in (
        _system_summary_cells(evidence_db),
        _application_execution_cells(evidence_db),
    ):
        assert focus == [MISSING]
        assert last_run == [EXPECTED_LAST_RUN["eu"]]


def test_focus_time_below_one_second_shows_0s(evidence_db):
    """500 ms is shown as "0s" by both modules, not as "—"."""
    _store_registry_reader_row(evidence_db, _v5_data(500, LAST_RUN_FILETIME))

    for focus, _, _ in (
        _system_summary_cells(evidence_db),
        _application_execution_cells(evidence_db),
    ):
        assert focus == ["0s"]


@pytest.mark.parametrize(
    "extra",
    [
        {"decoded_path": PROGRAM, "focus_time_ms": "many", "last_run_utc": None},
        {"decoded_path": PROGRAM, "focus_time_ms": [1], "last_run_utc": ""},
        {"decoded_path": PROGRAM, "focus_time_ms": -5},
    ],
    ids=["text", "list", "negative"],
)
def test_unreadable_values_show_a_dash(evidence_db, extra):
    """A focus time that is not a number or is negative, and an empty or missing last run, give "—"."""
    _store_extra_json(evidence_db, json.dumps(extra))

    for focus, last_run, rendered in (
        _system_summary_cells(evidence_db),
        _application_execution_cells(evidence_db),
    ):
        assert "module-error" not in rendered
        assert focus == [MISSING]
        assert last_run == [MISSING]


@pytest.mark.parametrize(
    "extra_json",
    [json.dumps([PROGRAM, FOCUS_TIME_MS]), json.dumps("text"), "{not json"],
    ids=["json-list", "json-text", "not-json"],
)
def test_damaged_extra_json_gives_an_entry_without_values(extra_json):
    """An extra_json that is not a JSON object: the entry stays, both values are empty."""
    row = {"type": "execution:user_assist", "value": PROGRAM, "path": "p", "extra_json": extra_json}

    entries = SystemSummaryModule()._build_execution_history([row])["entries"]

    assert len(entries) == 1
    assert entries[0]["decoded_path"] == PROGRAM
    assert entries[0]["focus_time"] == ""
    assert entries[0]["last_run"] == ""


@pytest.mark.parametrize(
    "extra",
    [{"focus_time_ms": float("inf")}, {"focus_time_ms": float("nan")}, None, [1, 2], "text"],
    ids=["infinity", "nan", "none", "list", "text"],
)
def test_shared_function_gives_empty_texts_for_unreadable_values(extra):
    """No exception: a value that cannot be read is an empty text ("—" in the reports)."""
    assert user_assist_times(extra) == ("", "")


def test_last_run_that_is_not_a_time_is_escaped(evidence_db):
    """A last run that is not a time is shown as stored, escaped by the template."""
    _store_extra_json(
        evidence_db,
        json.dumps({"decoded_path": PROGRAM, "focus_time_ms": 1500, "last_run_utc": "<b>soon</b>"}),
    )

    for focus, last_run, rendered in (
        _system_summary_cells(evidence_db),
        _application_execution_cells(evidence_db),
    ):
        assert "<b>soon</b>" not in rendered
        assert "&lt;b&gt;soon&lt;/b&gt;" in rendered
        assert focus == ["1s"]
        assert last_run == ["<b>soon</b>"]
