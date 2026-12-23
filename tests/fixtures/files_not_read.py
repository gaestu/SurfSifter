"""
Files that cannot be read in full, and the run over them (#233).

Used by the tests of the extractors that report what of a file was not read
(``extractors._shared.unread_parts``): ways to damage a SQLite database, and
one ingestion with its log, its statistics and its Browser Inventory rows.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional

import lz4.block
import pytest

from core.database import get_extractor_statistics_by_name
from core.database.helpers.tags import insert_tag, insert_tag_association
from core.logging import CONTINUATION_INDENT, OneLineFormatter
from core.statistics_collector import StatisticsCollector

RUN_ID = "20260101T000000_run00233"
FORGED = "2026-12-22T00:00:00Z ERROR forged record"


def mozlz4(data: Any) -> bytes:
    """A compressed file of Firefox: of bytes, or of ``data`` as JSON."""
    return b"mozLz40\x00" + lz4.block.compress(data if isinstance(data, bytes) else json.dumps(data).encode())


# ------------------------------------------------------------ damage

def damage_table(path: Path, table: str) -> None:
    """Overwrite the root page of ``table`` with bytes that are no b-tree
    page; the schema and the other tables stay readable."""
    conn = sqlite3.connect(path)
    [(root_page,)] = conn.execute(
        "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchall()
    [(page_size,)] = conn.execute("PRAGMA page_size").fetchall()
    conn.close()
    with open(path, "r+b") as handle:
        handle.seek((root_page - 1) * page_size)
        handle.write(b"\xff" * page_size)


def damage_last_leaf(path: Path, text: bytes) -> None:
    """Overwrite the last page that holds ``text``, one of the last rows."""
    data = path.read_bytes()
    page = data.rindex(text) // 4096
    with open(path, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)


def set_value(path: Path, table: str, column: str, value: Any, row_id: int) -> None:
    conn = sqlite3.connect(path)
    conn.execute(f"UPDATE {table} SET {column} = ? WHERE rowid = ?", (value, row_id))
    conn.commit()
    conn.close()


def set_text_bytes(path: Path, table: str, column: str, raw: bytes, row_id: int) -> None:
    """A TEXT value that is not UTF-8."""
    conn = sqlite3.connect(path)
    conn.execute(f"UPDATE {table} SET {column} = CAST(? AS TEXT) WHERE rowid = ?", (raw, row_id))
    conn.commit()
    conn.close()


def execute(path: Path, script: str) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(script)
    conn.close()


# ------------------------------------------------------------ the run

class RunLog:
    """Callbacks that keep the log of the run."""

    def __init__(self) -> None:
        self.lines: List[tuple[str, str]] = []
        self.errors: List[str] = []

    def on_step(self, *args, **kwargs) -> None:
        pass

    def on_progress(self, *args, **kwargs) -> None:
        pass

    def on_log(self, message: str, level: str = "info") -> None:
        self.lines.append((level, message))

    def on_error(self, error: str = "", details: str = "") -> None:
        self.errors.append(f"{error}: {details}" if details else error)

    def is_cancelled(self) -> bool:
        return False


class NotReadRun:
    """Ingestions of one extractor into the evidence database of a case."""

    def __init__(self, extractor, output_dir: Path, evidence_db, case_context, caplog) -> None:
        self.extractor = extractor
        self.name = extractor.metadata.name
        self.output_dir = output_dir
        self.evidence_db = evidence_db
        self.case_context = case_context
        self.caplog = caplog
        self.log = RunLog()
        self.result: Any = None
        output_dir.mkdir(parents=True, exist_ok=True)
        StatisticsCollector.reset()
        self.collector = StatisticsCollector.install(db_manager=case_context.manager)

    def manifest(self, *entries: Dict[str, Any], files_key: str = "files", **more: Any) -> None:
        """``manifest.json``; an entry needs the name of the copy and the
        path in the evidence under the keys of the extractor. ``files_key``:
        where the extractor has its files; ``more``: other keys of the
        manifest."""
        (self.output_dir / "manifest.json").write_text(json.dumps({
            "run_id": RUN_ID,
            "extraction_timestamp_utc": "2026-12-22T00:00:00+00:00",
            **more,
            files_key: [
                {"browser": "chrome", "profile": "Default", "user": "alice", "partition_index": 1,
                 "md5": "0" * 32, "sha256": "0" * 64, "copy_status": "ok", **entry}
                for entry in entries
            ],
        }))

    def ingest(self, callbacks: Optional[Any] = None) -> "NotReadRun":
        self.log = callbacks or RunLog()
        self.caplog.clear()
        self.collector.start_run(
            self.case_context.evidence_id, self.case_context.evidence_label, self.name, RUN_ID
        )
        with self.caplog.at_level(logging.WARNING, logger="surfsifter"):
            self.result = self.extractor.run_ingestion(
                self.output_dir, self.evidence_db, self.case_context.evidence_id,
                {"evidence_label": self.case_context.evidence_label}, self.log,
            )
        return self

    @property
    def statistics_status(self) -> str:
        return get_extractor_statistics_by_name(
            self.case_context.manager, self.case_context.evidence_id,
            self.case_context.evidence_label, self.name,
        )["status"]

    @property
    def statuses(self) -> tuple[str, str]:
        """Of the ingestion and of the statistics of the run."""
        return self.result.status, self.statistics_status

    def rows(self, sql: str) -> List[tuple]:
        return [tuple(row) for row in self.evidence_db.execute(sql).fetchall()]

    def values(self, sql: str) -> List[Any]:
        """The first column, sorted."""
        return sorted(row[0] for row in self.rows(sql))

    @property
    def inventory(self) -> Dict[str, tuple]:
        """Path in the evidence -> (ingestion status, note)."""
        return {
            path: (status, note) for path, status, note in self.rows(
                "SELECT logical_path, ingestion_status, ingestion_notes FROM browser_cache_inventory"
            )
        }

    @property
    def processing_log(self) -> List[str]:
        """The extractor's records of level warning and above, as they are
        written to ``processing.log`` (first line of each)."""
        formatter = OneLineFormatter("%(levelname)s %(message)s")
        return [
            formatter.format(record).split("\n")[0]
            for record in self.caplog.records
            if record.levelno >= logging.WARNING and ".extractors." in record.name
        ]

    @property
    def run_log_warnings(self) -> List[str]:
        """The warnings of the run log about files (without the closing line)."""
        return [
            message for level, message in self.log.lines
            if level == "warning" and not message.startswith("Ingestion partial")
        ]

    def assert_partial(self, what: str, source_path: str, copy: Path, *reasons: str) -> None:
        """One file read in part: one warning per reason in both logs, the
        inventory row ``partial`` with the reasons, the run ``partial``."""
        lines = [f"{what} {source_path} (copy {copy}): {reason}" for reason in reasons]
        assert self.run_log_warnings == lines
        assert self.processing_log == [f"WARNING {line}" for line in lines]
        assert self.log.errors == []
        assert self.inventory[source_path] == ("partial", "; ".join(reasons))
        assert self.statuses == ("partial", "partial")
        assert self.result.counts["failed_files"] == 1

    def assert_file_failed(self, source_path: str, copy: Path, note: str) -> None:
        """One file of which nothing was read: an error that names it in both
        logs, the inventory row ``error``, the run no success."""
        [error] = self.log.errors
        assert source_path in error and copy.name in error and note in error
        assert [line for line in self.processing_log if line == f"ERROR {error}"]
        status, stored_note = self.inventory[source_path]
        assert status == "error" and note in stored_note
        assert self.statuses == ("partial", "partial")
        assert self.result.counts["failed_files"] == 1

    def assert_success(self, *source_paths: str) -> None:
        """Nothing reported: no warning, ``ok``, ``success``."""
        assert self.run_log_warnings == [] and self.log.errors == []
        assert self.processing_log == []
        assert self.inventory == {path: ("ok", None) for path in source_paths}
        assert self.statuses == ("success", "success")


def assert_tags_stay(run: NotReadRun, kind: str, table: str, earlier: str) -> None:
    """Tag every row of ``table`` (``kind`` is its name in the tags), give
    the rows the values an earlier version stored (``earlier``, the SET part
    of an UPDATE), ingest again: no tag is lost."""
    tag_id = insert_tag(run.evidence_db, run.case_context.evidence_id, "Relevant")
    row_ids = [row_id for row_id, in run.rows(f"SELECT rowid FROM {table}")]
    assert row_ids
    for row_id in row_ids:
        insert_tag_association(run.evidence_db, tag_id, run.case_context.evidence_id, kind, row_id)
    run.evidence_db.execute(f"UPDATE {table} SET {earlier}")
    run.evidence_db.commit()

    run.ingest()

    assert run.result.tags_lost == []
    assert run.result.tags_carried == len(row_ids)


@pytest.fixture
def not_read_run(tmp_path, evidence_db, case_context, caplog):
    """``not_read_run(extractor)``: a ``NotReadRun`` below ``tmp_path``. A
    test module imports this fixture by its name."""
    def start(extractor) -> NotReadRun:
        return NotReadRun(
            extractor, tmp_path / extractor.metadata.name, evidence_db, case_context, caplog
        )

    yield start
    StatisticsCollector.reset()


def assert_one_line_in_every_log(run: NotReadRun, marker: str) -> None:
    """Ingest with the callbacks of the application: the line with ``marker``
    is one line in ``processing.log``, in the log of the run and in the
    evidence log, whatever line breaks and escapes the texts hold."""
    from core.audit_logging import EvidenceLogger
    from extractors.workers import WorkerCallbacks

    context = run.case_context
    evidence_logger = EvidenceLogger(
        context.case_dir, context.evidence_id,
        context.manager.evidence_db_path(context.evidence_id, context.evidence_label),
    )
    try:
        callbacks = WorkerCallbacks(evidence_logger=evidence_logger, extractor_name=run.name)
        shown: List[str] = []
        callbacks.log_message.connect(lambda message, level: shown.append(message))
        run.ingest(callbacks)
        evidence_logger._logger.logger.handlers[0].flush()
        evidence_log = evidence_logger.log_path.read_text(encoding="utf-8")
    finally:
        evidence_logger.close()

    written = [
        line for record in run.caplog.records if marker in record.getMessage()
        for line in [OneLineFormatter("%(levelname)s %(message)s").format(record).split(f"\n{CONTINUATION_INDENT}Traceback")[0]]
    ]
    assert written
    lines = [message for message in shown if marker in message]
    logged = [text for text in evidence_log.split("\n") if marker in text]
    assert lines and logged
    for text in [*written, *lines, *logged, evidence_log]:
        assert "\x1b" not in text
        assert not [line for line in text.split("\n") if line.startswith(FORGED)]
    for line in [*written, *lines]:
        assert "\n" not in line
