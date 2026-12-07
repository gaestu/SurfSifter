"""
A download never replaces or removes a file of another download (#156).

Two download runs of URLs with the same host and file name: the second gets
a numbered name beside the file of the first. A second download that fails
leaves the file of the first as it was. The fetch is faked; the files are
written by ``net_download`` into the downloads folder of a real case.
"""
from __future__ import annotations

import hashlib
import io
from pathlib import Path
from typing import List

import pytest
import requests

from app.config.settings import NetworkSettings
from app.services.net_download import DownloadRequest, download_items
from app.services.workers import DownloadTask, DownloadTaskConfig

URL = "https://example.com/photo.jpg"
FIRST = b"A" * 100
SECOND = b"B" * 300
MAX_BYTES = 1024 * 1024  # the smallest limit NetworkSettings allows


class _Response:
    """A response of the fake fetch; a body that starts with E breaks off in the stream."""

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
            if chunk[:1] == b"E":
                raise requests.exceptions.ConnectionError("connection reset in the stream")

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        pass


@pytest.fixture
def bodies(monkeypatch) -> List[bytes]:
    queue: List[bytes] = []
    monkeypatch.setattr(requests, "get", lambda url, stream=True, timeout=10: _Response(queue.pop(0)))
    monkeypatch.setattr("app.services.net_download.time.sleep", lambda _: None)
    return queue


def _run(case_context, retries: int = 0) -> list:
    """One download run of URL; the values item_finished hands to the row of the download."""
    task = DownloadTask(
        DownloadTaskConfig(
            case_root=case_context.case_dir,
            case_db_path=case_context.case_db_path,
            evidence_id=case_context.evidence_id,
            items=[{"url": URL, "domain": "example.com", "filename": "photo.jpg", "download_id": 1}],
            network=NetworkSettings(concurrency=1, retries=retries, timeout_s=5, max_bytes=MAX_BYTES),
            db_manager=case_context.manager,
            evidence_label=case_context.evidence_label,
            caller_info="download_tab",
        )
    )
    finished = []
    task.signals.item_finished.connect(lambda *args: finished.append(args))
    task.run_task()
    assert len(finished) == 1
    return list(finished[0])


def _fits(values: list) -> bool:
    """The file at the path of a finished download has the size and hashes it recorded."""
    _, ok, path, _, size, sha256, _, _, _, md5 = values
    data = Path(path).read_bytes()
    return (
        ok
        and len(data) == size
        and hashlib.sha256(data).hexdigest() == sha256
        and hashlib.md5(data).hexdigest() == md5
    )


def _files(folder: Path) -> dict:
    return {path.name: path.read_bytes() for path in folder.iterdir() if path.is_file()}


def _audit(case_context) -> list:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        return [row["outcome"] for row in conn.execute("SELECT outcome FROM download_audit ORDER BY id")]
    finally:
        conn.close()


def test_a_second_download_of_the_same_name_gets_its_own_file(case_context, bodies):
    bodies.extend([FIRST, SECOND])

    first = _run(case_context)
    second = _run(case_context)

    first_path, second_path = Path(first[2]), Path(second[2])
    assert first_path.name == "photo.jpg"
    assert second_path == first_path.with_name("photo_2.jpg")
    assert _files(first_path.parent) == {"photo.jpg": FIRST, "photo_2.jpg": SECOND}
    assert _fits(first) and _fits(second)
    assert _audit(case_context) == ["success", "success"]


@pytest.mark.parametrize(
    "body, error",
    [
        pytest.param(b"B" * (MAX_BYTES + 1), "size limit exceeded", id="size_limit"),
        pytest.param(b"E" * 50, "connection reset in the stream", id="error_in_stream"),
    ],
)
def test_a_failed_second_download_of_the_same_name_leaves_the_first_file(case_context, bodies, body, error):
    bodies.extend([FIRST, body])

    first = _run(case_context)
    second = _run(case_context)

    assert second[1] is False and second[2] == ""
    assert error in second[3]
    first_path = Path(first[2])
    # The first file as it was, and no part of the failed one
    assert _files(first_path.parent) == {"photo.jpg": FIRST}
    assert _fits(first)


def test_a_retry_after_an_error_in_the_stream_writes_the_whole_file_once(case_context, bodies):
    """The broken try removes the file it created; the next try creates it anew."""
    bodies.extend([b"E" * 50, SECOND])

    result = _run(case_context, retries=1)

    path = Path(result[2])
    assert path.name == "photo.jpg"
    assert _files(path.parent) == {"photo.jpg": SECOND}
    assert _fits(result)


def test_a_download_does_not_open_a_file_that_is_there(tmp_path, bodies):
    """The name was free when it was chosen, and a file came there before the download wrote it."""
    there = tmp_path / "photo.jpg"
    there.write_bytes(FIRST)
    bodies.append(SECOND)

    results = download_items(
        [DownloadRequest(item_id=1, url=URL, dest_path=there, domain="example.com")],
        concurrency=1,
        timeout_s=5,
        retries=1,
        max_bytes=MAX_BYTES,
        allowed_content_types=["image/"],
    )

    assert not results[0].ok
    assert results[0].dest_path is None
    assert "exists already" in results[0].error
    assert results[0].attempts == 1
    assert there.read_bytes() == FIRST


def _record_download(case_context, dest_path: str, data: bytes) -> None:
    """A completed row of the downloads table, as the Download tab writes it."""
    from core.database import insert_download, update_download_status

    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        download_id = insert_download(
            conn, case_context.evidence_id, URL, "example.com", "image", ".jpg", filename="photo.jpg"
        )
        update_download_status(
            conn,
            case_context.evidence_id,
            download_id,
            "completed",
            dest_path=dest_path,
            size_bytes=len(data),
            sha256=hashlib.sha256(data).hexdigest(),
        )
        conn.commit()
    finally:
        conn.close()


def test_a_path_that_a_row_records_is_not_given_again_when_its_file_is_gone(case_context, bodies):
    first = _run_and_remove(case_context, bodies)
    bodies.append(SECOND)

    second = _run(case_context)

    assert Path(second[2]) == first.with_name("photo_2.jpg")
    assert not first.exists()
    assert _fits(second)


def _run_and_remove(case_context, bodies) -> Path:
    bodies.append(FIRST)
    values = _run(case_context)
    path = Path(values[2])
    _record_download(case_context, str(path.relative_to(case_context.case_dir)), FIRST)
    path.unlink()
    return path


def test_the_recorded_paths_are_read_in_every_stored_form(case_context, bodies, tmp_path):
    """Relative to the case folder, absolute, with Windows separators; outside the folder is left out."""
    from core.database import slugify_label

    slug = slugify_label(case_context.evidence_label, case_context.evidence_id)
    downloads = case_context.case_dir / "evidences" / slug / "_downloads"
    _record_download(case_context, f"evidences/{slug}/_downloads/example.com/photo.jpg", FIRST)
    _record_download(case_context, str(downloads / "example.com" / "photo_2.jpg"), FIRST)
    _record_download(case_context, f"evidences\\{slug}\\_downloads\\example.com\\photo_3.jpg", FIRST)
    _record_download(case_context, str(tmp_path / "elsewhere" / "photo_4.jpg"), FIRST)
    _record_download(case_context, f"evidences/{slug}/_downloads/thumbnails/photo_5.jpg", FIRST)
    bodies.append(SECOND)

    result = _run(case_context)

    assert Path(result[2]) == downloads / "example.com" / "photo_4.jpg"
    assert _fits(result)
