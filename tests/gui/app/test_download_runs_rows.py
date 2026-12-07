"""
The rows of the downloads table point at the content they recorded (#156).

A download from the Download tab goes through ``MainWindow._on_download_started_from_tab``:
it writes a pending row per URL, the dialog starts the download run, and each
finished download writes its path, size and hashes into its row. A second
download of the same URL, in a new dialog or with **Start** again in the same
dialog, gets a row and a file of its own; the row and the file of the first
stay as they were. The fetch is faked; the download task runs in the test thread.
"""
from __future__ import annotations

import hashlib
import io
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from PySide6.QtWidgets import QTabWidget

import app.main as main_module
from app.config.settings import NetworkSettings
from app.data.case_data import CaseDataAccess
from app.features.downloads.legacy import DownloadManagerDialog
from app.main import MainWindow
from core.logging import get_logger

pytestmark = pytest.mark.gui_offscreen

URL = "https://example.com/photo.jpg"
FIRST = b"A" * 100
SECOND = b"B" * 300
MAX_BYTES = 1024 * 1024


class _Response:
    def __init__(self, body: bytes) -> None:
        self.status_code = 200
        self.headers = {"Content-Type": "image/jpeg"}
        self._buffer = io.BytesIO(body)

    def iter_content(self, chunk_size: int = 8192):
        while True:
            chunk = self._buffer.read(chunk_size)
            if not chunk:
                break
            yield chunk

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        pass


@pytest.fixture
def window(qtbot, case_context, monkeypatch):
    """What the download flow of MainWindow uses, around a real case."""
    bodies = []
    monkeypatch.setattr(requests, "get", lambda url, stream=True, timeout=10: _Response(bodies.pop(0)))
    # The task runs in this thread, after the press of Start has returned
    started = []
    monkeypatch.setattr(main_module, "start_task", lambda task, pool=None: started.append(task))

    presses = {"count": 1}

    class Dialog(DownloadManagerDialog):
        def __init__(self, parent=None):
            super().__init__(None)
            qtbot.addWidget(self)

        def exec(self):
            for _ in range(presses["count"]):
                self.start_button.click()
                while started:
                    started.pop(0).run()
            return 0

    monkeypatch.setattr(main_module, "DownloadManagerDialog", Dialog)

    evidence_tab = QTabWidget()
    qtbot.addWidget(evidence_tab)
    evidence_tab.setProperty("evidence_id", case_context.evidence_id)
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    fake = SimpleNamespace(
        case_path=case_context.case_dir,
        case_db_path=case_context.case_db_path,
        case_data=data,
        db_manager=case_context.manager,
        main_tabs=SimpleNamespace(currentIndex=lambda: 1, widget=lambda index: evidence_tab),
        log_widget=SimpleNamespace(append=lambda text: None),
        settings=SimpleNamespace(network=NetworkSettings(concurrency=1, retries=0, max_bytes=MAX_BYTES)),
        logger=get_logger("tests.download_runs_rows"),
        thread_pool=None,
        _download_task=None,
        _download_dialog=None,
        _get_evidence_label=lambda evidence_id: case_context.evidence_label,
        _cancel_download_task=lambda: None,
        _on_task_error=lambda *args: None,
        _start_image_post_processing=lambda *args: None,
        _refresh_counts=lambda: None,
    )
    fake._on_download_tab_finished = lambda *args: MainWindow._on_download_tab_finished(fake, *args)

    def download(*body: bytes, presses_of_start: int = 1) -> None:
        bodies.extend(body)
        presses["count"] = presses_of_start
        MainWindow._on_download_started_from_tab(fake, [{"id": None, "url": URL, "domain": "example.com"}])
        assert bodies == []

    yield download, case_context
    data.close()


def _rows(case_context) -> list:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        return [
            dict(row)
            for row in conn.execute("SELECT id, status, dest_path, size_bytes, sha256, md5 FROM downloads ORDER BY id")
        ]
    finally:
        conn.close()


def _content(case_context, row) -> bytes:
    """The content of the file of a completed row; its size and hashes are those of the row."""
    data = (case_context.case_dir / row["dest_path"]).read_bytes()
    assert row["status"] == "completed"
    assert len(data) == row["size_bytes"]
    assert hashlib.sha256(data).hexdigest() == row["sha256"]
    assert hashlib.md5(data).hexdigest() == row["md5"]
    return data


def test_a_second_download_in_a_new_dialog_gets_its_own_row_and_file(window):
    download, case_context = window

    download(FIRST)
    download(SECOND)

    first, second = _rows(case_context)
    assert Path(first["dest_path"]).name == "photo.jpg"
    assert Path(second["dest_path"]).name == "photo_2.jpg"
    assert _content(case_context, first) == FIRST
    assert _content(case_context, second) == SECOND


def test_start_again_in_the_same_dialog_gives_a_new_row(window):
    download, case_context = window

    download(FIRST, SECOND, presses_of_start=2)

    first, second = _rows(case_context)
    assert Path(first["dest_path"]).name == "photo.jpg"
    assert Path(second["dest_path"]).name == "photo_2.jpg"
    assert _content(case_context, first) == FIRST
    assert _content(case_context, second) == SECOND


def test_a_failed_second_download_leaves_the_first_row_and_file(window):
    download, case_context = window

    download(FIRST)
    download(b"B" * (MAX_BYTES + 1))

    first, second = _rows(case_context)
    assert _content(case_context, first) == FIRST
    assert second["status"] == "failed"
    assert second["dest_path"] is None
    folder = (case_context.case_dir / first["dest_path"]).parent
    assert sorted(path.name for path in folder.iterdir()) == ["photo.jpg"]


def test_a_row_whose_file_is_gone_keeps_its_name(window):
    """A completed row whose file was removed: the next download of the name gets another file."""
    download, case_context = window
    download(FIRST)
    first_before = _rows(case_context)[0]
    (case_context.case_dir / first_before["dest_path"]).unlink()

    download(SECOND)

    first, second = _rows(case_context)
    assert first == first_before
    assert not (case_context.case_dir / first["dest_path"]).exists()
    assert Path(second["dest_path"]).name == "photo_2.jpg"
    assert _content(case_context, second) == SECOND
