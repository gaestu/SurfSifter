"""
"Do not verify TLS certificates" in the Download dialog (#183).

The flow of ``MainWindow._on_download_started_from_tab`` around a real case:
the checkbox is read at every press of Start, a run without verification is
marked in the downloads table and the download audit, and a run with TLS
failures says so in the info label. The fetch is faked; the download task
runs in the test thread.
"""
from __future__ import annotations

import io
import ssl
from types import SimpleNamespace
from typing import Callable, List

import pytest
import requests
from PySide6.QtWidgets import QApplication, QTabWidget
from urllib3.exceptions import MaxRetryError
from urllib3.exceptions import SSLError as Urllib3SSLError

import app.main as main_module
from app.config.settings import NetworkSettings
from app.data.case_data import CaseDataAccess
from app.features.downloads.legacy import DownloadManagerDialog
from app.features.downloads.subtab_files import DownloadedFilesPanel
from app.main import MainWindow
from core.logging import get_logger

pytestmark = pytest.mark.gui_offscreen

URL = "https://example.com/photo.jpg"
BODY = b"A" * 100
MAX_BYTES = 1024 * 1024
HINT = (
    "If the system trusts the issuer, check that its CA is installed. "
    "To download anyway, tick 'Do not verify TLS certificates' and start again."
)


def _certificate_error() -> requests.exceptions.SSLError:
    """The SSLError of requests for a certificate that could not be verified."""
    cause = ssl.SSLCertVerificationError(
        1, "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: unable to get local issuer certificate"
    )
    return requests.exceptions.SSLError(MaxRetryError(None, "/photo.jpg", reason=Urllib3SSLError(cause)))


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
def flow(qtbot, case_context, monkeypatch):
    """Open the Download dialog; before each press of Start a step may change it."""
    answers: list = []  # a body, or the exception the fetch raises
    verify_sent: List[object] = []

    def get(self, url, **kwargs):  # noqa: ANN001
        verify_sent.append(kwargs.get("verify"))
        answer = answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return _Response(answer)

    monkeypatch.setattr(requests.Session, "get", get)
    monkeypatch.setattr("app.services.net_download.time.sleep", lambda _: None)
    started: list = []
    monkeypatch.setattr(main_module, "start_task", lambda task, pool=None: started.append(task))

    record = SimpleNamespace(
        dialogs=[], checked_at_open=[], verify_tls=[], while_running=[], after_run=[], verify_sent=verify_sent,
        details_before_start=[], details_while_running=[],
    )
    steps: List[Callable[[DownloadManagerDialog], None]] = []

    class Dialog(DownloadManagerDialog):
        def __init__(self, parent=None):
            super().__init__(None)
            qtbot.addWidget(self)
            record.dialogs.append(self)

        def exec(self):
            record.checked_at_open.append(self.no_tls_verify_checkbox.isChecked())
            for step in steps:
                step(self)
                record.details_before_start.append(_details(self))
                self.start_button.click()
                record.while_running.append(
                    (self.start_button.isEnabled(), self.no_tls_verify_checkbox.isEnabled())
                )
                record.details_while_running.append(_details(self))
                while started:
                    task = started.pop(0)
                    record.verify_tls.append(task.config.verify_tls)
                    task.run()
                record.after_run.append(
                    (self.start_button.isEnabled(), self.no_tls_verify_checkbox.isEnabled())
                )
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
        settings=SimpleNamespace(network=NetworkSettings(concurrency=1, retries=2, max_bytes=MAX_BYTES)),
        logger=get_logger("tests.download_dialog_tls"),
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

    def run(*presses: Callable[[DownloadManagerDialog], None], answer: list, urls: int = 1) -> DownloadManagerDialog:
        answers.extend(answer)
        steps[:] = presses
        MainWindow._on_download_started_from_tab(
            fake, [{"id": None, "url": URL, "domain": "example.com"} for _ in range(urls)]
        )
        assert answers == []
        return record.dialogs[-1]

    yield run, record, case_context
    data.close()


def _details(dialog: DownloadManagerDialog) -> str:
    """The TLS line of Copy details for the first row."""
    dialog.table.selectRow(0)
    dialog._copy_selected_details()
    return next(line for line in QApplication.clipboard().text().splitlines() if line.startswith("TLS:"))


def _leave(dialog: DownloadManagerDialog) -> None:
    pass


def _tick(dialog: DownloadManagerDialog) -> None:
    dialog.no_tls_verify_checkbox.setChecked(True)


def _untick(dialog: DownloadManagerDialog) -> None:
    dialog.no_tls_verify_checkbox.setChecked(False)


def _tls_values(case_context, table: str) -> list:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        return [row[0] for row in conn.execute(f"SELECT tls_verified FROM {table} ORDER BY id")]
    finally:
        conn.close()


def test_the_checkbox_is_off_each_time_the_dialog_opens(flow):
    run, record, _ = flow
    run(_tick, answer=[BODY])
    run(_leave, answer=[BODY])

    assert record.checked_at_open == [False, False]
    assert record.verify_tls == [False, True]


def test_start_and_start_again_read_the_checkbox(flow):
    run, record, case_context = flow

    run(_tick, _leave, _untick, answer=[BODY, BODY, BODY])

    assert record.verify_tls == [False, False, True]
    assert record.verify_sent == [False, False, True]
    assert _tls_values(case_context, "downloads") == [0, 0, 1]
    assert _tls_values(case_context, "download_audit") == [0, 0, 1]


def test_the_checkbox_cannot_be_changed_while_a_run_is_going(flow):
    run, record, _ = flow

    run(_tick, _leave, answer=[BODY, BODY])

    assert record.while_running == [(False, False), (False, False)]
    assert record.after_run == [(True, True), (True, True)]


def test_a_failed_download_of_an_unverified_run_is_marked_too(flow):
    run, _, case_context = flow

    run(_tick, answer=[requests.exceptions.ConnectionError("refused")] * 3)

    assert _tls_values(case_context, "downloads") == [0]
    assert _tls_values(case_context, "download_audit") == [0]


@pytest.mark.parametrize("urls, start", [(1, "1 download failed"), (2, "2 downloads failed")])
def test_after_tls_failures_the_info_label_gives_the_count_and_the_hint(flow, urls, start):
    run, record, case_context = flow

    dialog = run(_leave, answer=[_certificate_error()] * urls, urls=urls)

    assert dialog.info_label.text() == (
        f"Downloads finished. {start} because the TLS certificate could not be verified. {HINT}"
    )
    # Not retried, and recorded as an error with the reason
    assert record.verify_sent == [True] * urls
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        rows = conn.execute("SELECT outcome, reason, attempts, tls_verified FROM download_audit").fetchall()
    finally:
        conn.close()
    for outcome, reason, attempts, tls_verified in rows:
        assert outcome == "error" and attempts == 1 and tls_verified == 1
        assert reason.startswith("TLS certificate not verified: [SSL: CERTIFICATE_VERIFY_FAILED]")


def test_a_run_without_tls_failures_drops_the_hint(flow):
    run, _, _ = flow

    dialog = run(_leave, _tick, answer=[_certificate_error(), BODY])

    assert dialog.info_label.text() == "Downloads finished."


def test_the_copied_details_give_the_tls_state(flow):
    run, _, _ = flow
    dialog = run(_tick, answer=[BODY])

    dialog.table.selectRow(0)
    dialog._copy_selected_details()

    assert "TLS: not verified" in QApplication.clipboard().text().splitlines()


def test_the_downloaded_files_view_shows_the_tls_state(qtbot):
    panel = DownloadedFilesPanel(1)
    qtbot.addWidget(panel)
    panel._downloads = [
        {"filename": "a.pdf", "tls_verified": 1},
        {"filename": "b.pdf", "tls_verified": 0},
        {"filename": "c.pdf", "tls_verified": None},
    ]
    panel._populate_table()

    column = [panel.table.horizontalHeaderItem(i).text() for i in range(panel.table.columnCount())].index("TLS")
    assert [panel.table.item(row, column).text() for row in range(3)] == ["verified", "not verified", "–"]


def test_a_new_dialog_shows_no_tls_state_of_an_earlier_run(flow):
    """The rows of a dialog are cached by their number; the TLS state is not taken over."""
    run, record, _ = flow
    run(_tick, answer=[BODY])
    run(_leave, answer=[BODY])

    assert record.details_before_start == ["TLS: –", "TLS: –"]
    assert record.details_while_running == ["TLS: –", "TLS: –"]


def test_start_again_shows_the_state_only_after_the_row_finished(flow):
    run, record, _ = flow
    dialog = run(_leave, _tick, _untick, answer=[BODY, BODY, BODY])

    # Before each start the state of the run before; while a run is going none
    assert record.details_before_start == ["TLS: –", "TLS: verified", "TLS: not verified"]
    assert record.details_while_running == ["TLS: –", "TLS: –", "TLS: –"]
    assert _details(dialog) == "TLS: verified"
