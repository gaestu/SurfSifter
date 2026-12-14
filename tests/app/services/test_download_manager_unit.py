from pathlib import Path

import pytest

from app.config.settings import NetworkSettings
from app.services.net_download import DownloadRequest, DownloadResult
from app.services.workers import DownloadTask, DownloadTaskConfig


def test_sanitize_filename_roundtrip():
    from app.services.net_download import sanitize_filename

    assert sanitize_filename("abcDEF-_.jpg") == "abcDEF-_.jpg"
    assert sanitize_filename("bad/name?.png") == "bad_name_.png"
    assert sanitize_filename("") == "download"


@pytest.mark.parametrize("name", ["..", ".", "...", "a/../b", "host.", "nul", "x" * 400, "\u00e4.jpg"])
def test_sanitize_filename_gives_one_usable_name(name, tmp_path: Path):
    """Host and file name of a URL: never a path, never dots only (core.output_paths)."""
    from app.services.net_download import sanitize_filename

    safe = sanitize_filename(name)

    assert safe and "/" not in safe and "\\" not in safe
    assert set(safe) != {"."}
    assert safe == safe.rstrip(". ")
    assert len(safe.encode()) < 255
    assert (tmp_path / safe).resolve().parent == tmp_path.resolve()


def test_sanitize_filename_keeps_two_dot_names_apart():
    from app.services.net_download import sanitize_filename

    assert sanitize_filename("..") != sanitize_filename(".")
    assert sanitize_filename("host.") != sanitize_filename("host")


def test_download_requests_build(tmp_path: Path):
    base = tmp_path / "downloads"
    req = DownloadRequest(item_id=1, url="http://example.com/a", dest_path=base / "domain" / "file", domain="domain")
    assert req.dest_path.parent == base / "domain"


@pytest.mark.parametrize(
    "allowed, content, expected",
    [
        (["image/"], "image/jpeg", True),
        (["image/"], "application/json", False),
        (["video/"], "video/mp4", True),
    ],
)
def test_content_type_matches(allowed, content, expected):
    assert any(content.startswith(prefix) for prefix in allowed) is expected


def test_download_task_writes_download_audit_rows(case_context, monkeypatch):
    """DownloadTask should persist one final download_audit row per URL."""

    def fake_download_items(requests_list, **kwargs):  # noqa: ANN001
        return [
            DownloadResult(
                item_id=1,
                url=requests_list[0].url,
                dest_path=requests_list[0].dest_path,
                ok=True,
                status_code=200,
                bytes_written=1200,
                sha256="a" * 64,
                md5="b" * 32,
                error=None,
                duration_s=0.21,
                attempts=1,
                content_type="image/jpeg",
            ),
            DownloadResult(
                item_id=2,
                url=requests_list[1].url,
                dest_path=None,
                ok=False,
                status_code=200,
                bytes_written=0,
                sha256=None,
                md5=None,
                error="Blocked content-type application/octet-stream",
                duration_s=0.01,
                attempts=1,
                content_type="application/octet-stream",
            ),
            DownloadResult(
                item_id=3,
                url=requests_list[2].url,
                dest_path=None,
                ok=False,
                status_code=404,
                bytes_written=0,
                sha256=None,
                md5=None,
                error="HTTP 404",
                duration_s=0.03,
                attempts=1,
                content_type="text/html",
            ),
            DownloadResult(
                item_id=4,
                url=requests_list[3].url,
                dest_path=None,
                ok=False,
                status_code=None,
                bytes_written=0,
                sha256=None,
                md5=None,
                error="cancelled",
                duration_s=0.0,
                attempts=0,
                content_type=None,
            ),
            DownloadResult(
                item_id=5,
                url=requests_list[4].url,
                dest_path=None,
                ok=False,
                status_code=None,
                bytes_written=0,
                sha256=None,
                md5=None,
                error="Connection reset by peer",
                duration_s=0.15,
                attempts=2,
                content_type=None,
            ),
        ]

    monkeypatch.setattr("app.services.workers.download_items", fake_download_items)

    items = [
        {"url": "https://a.test/1", "domain": "a.test", "filename": "1.jpg"},
        {"url": "https://a.test/2", "domain": "a.test", "filename": "2.bin"},
        {"url": "https://a.test/3", "domain": "a.test", "filename": "3.txt"},
        {"url": "https://a.test/4", "domain": "a.test", "filename": "4.txt"},
        {"url": "https://a.test/5", "domain": "a.test", "filename": "5.txt"},
    ]

    task = DownloadTask(
        DownloadTaskConfig(
            case_root=case_context.case_dir,
            case_db_path=case_context.case_db_path,
            evidence_id=case_context.evidence_id,
            items=items,
            network=NetworkSettings(concurrency=1, retries=0, timeout_s=5, max_bytes=1024 * 1024),
            db_manager=case_context.manager,
            evidence_label=case_context.evidence_label,
            caller_info="download_tab",
        )
    )
    task.run_task()

    conn = case_context.manager.get_evidence_conn(
        case_context.evidence_id,
        case_context.evidence_label,
    )
    try:
        rows = conn.execute(
            """
            SELECT url, outcome, blocked, status_code
            FROM download_audit
            WHERE evidence_id = ?
            ORDER BY id ASC
            """,
            (case_context.evidence_id,),
        ).fetchall()
        assert len(rows) == 5
        assert rows[0]["outcome"] == "success"
        assert rows[1]["outcome"] == "blocked"
        assert rows[1]["blocked"] == 1
        assert rows[2]["outcome"] == "failed"
        assert rows[2]["status_code"] == 404
        assert rows[3]["outcome"] == "cancelled"
        assert rows[4]["outcome"] == "error"
    finally:
        conn.close()


def test_download_task_gives_every_download_its_own_file(case_context, monkeypatch):
    """
    Host and file name come from the URL. Every download stays below the
    downloads folder, two URLs with one host and file name do not share a
    file, and no host gets the folder of the thumbnails.
    """
    requested = []

    def fake_download_items(requests_list, **kwargs):  # noqa: ANN001
        requested.extend(requests_list)
        return []

    monkeypatch.setattr("app.services.workers.download_items", fake_download_items)

    items = [
        {"url": "https://a.test/x/1.jpg", "domain": "a.test", "filename": "1.jpg"},
        {"url": "https://a.test/y/1.jpg", "domain": "a.test", "filename": "1.jpg"},
        {"url": "https://a.test/z/1.JPG", "domain": "A.test", "filename": "1.JPG"},
        {"url": "https://dots.test/evidence.sqlite", "domain": "..", "filename": "evidence.sqlite"},
        {"url": "https://b.test/", "domain": "b.test", "filename": ".."},
        {"url": "https://thumbnails/a.jpg", "domain": "thumbnails", "filename": "a.jpg"},
        {"url": "https://c.test/d", "domain": "c.test/../..", "filename": "../../d"},
    ]
    task = DownloadTask(
        DownloadTaskConfig(
            case_root=case_context.case_dir,
            case_db_path=case_context.case_db_path,
            evidence_id=case_context.evidence_id,
            items=items,
            network=NetworkSettings(concurrency=1, retries=0, timeout_s=5, max_bytes=1024 * 1024),
            db_manager=case_context.manager,
            evidence_label=case_context.evidence_label,
            caller_info="download_tab",
        )
    )
    task.run_task()

    dests = [request.dest_path for request in requested]
    base_dir = dests[0].parent.parent
    assert base_dir.name == "_downloads"
    assert dests[0] == base_dir / "a.test" / "1.jpg"
    assert dests[1] == base_dir / "a.test" / "1_2.jpg"
    # Every download: <downloads>/<one folder>/<one file>
    assert all(dest.parent.parent == base_dir for dest in dests)
    assert all(dest.resolve().parent.parent == base_dir.resolve() for dest in dests)
    assert len({str(dest).lower() for dest in dests}) == len(items)
    assert all(dest.parent.name.lower() != "thumbnails" for dest in dests)
    assert [request.url for request in requested] == [item["url"] for item in items]


def test_download_without_a_usable_folder_is_reported_and_the_others_go_on(case_context, monkeypatch, tmp_path):
    """The folder of one host is a link that leads out of the downloads folder."""
    from core.database import slugify_label

    requested = []
    monkeypatch.setattr(
        "app.services.workers.download_items",
        lambda requests_list, **kwargs: requested.extend(requests_list) or [],
    )
    slug = slugify_label(case_context.evidence_label, case_context.evidence_id)
    base_dir = case_context.case_dir / "evidences" / slug / "_downloads"
    base_dir.mkdir(parents=True, exist_ok=True)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    try:
        (base_dir / "linked.test").symlink_to(elsewhere, target_is_directory=True)
    except OSError:
        pytest.skip("no symbolic links here")

    task = DownloadTask(
        DownloadTaskConfig(
            case_root=case_context.case_dir,
            case_db_path=case_context.case_db_path,
            evidence_id=case_context.evidence_id,
            items=[
                {"url": "https://linked.test/a.jpg", "domain": "linked.test", "filename": "a.jpg", "download_id": 7},
                {"url": "https://b.test/b.jpg", "domain": "b.test", "filename": "b.jpg"},
            ],
            network=NetworkSettings(concurrency=1, retries=0, timeout_s=5, max_bytes=1024 * 1024),
            db_manager=case_context.manager,
            evidence_label=case_context.evidence_label,
            caller_info="download_tab",
        )
    )
    finished = []
    task.signals.item_finished.connect(lambda *args: finished.append(args))
    task.run_task()

    assert [request.url for request in requested] == ["https://b.test/b.jpg"]
    assert requested[0].dest_path == base_dir / "b.test" / "b.jpg"
    assert len(finished) == 1
    item_id, ok, dest, error = finished[0][:4]
    assert (item_id, ok, dest) == (1, False, "")
    assert error.startswith("Not started:")
    assert finished[0][8] == 7
    assert list(elsewhere.iterdir()) == []



def _result(request, **fields) -> DownloadResult:
    values = dict(
        item_id=request.item_id, url=request.url, dest_path=None, ok=False, status_code=None,
        bytes_written=0, sha256=None, md5=None, error=None, duration_s=0.0, attempts=1, content_type=None,
    )
    values.update(fields)
    return DownloadResult(**values)


@pytest.mark.parametrize("verify_tls, stored, shown", [(True, 1, "tls=verified"), (False, 0, "tls=unverified")])
def test_every_audit_row_of_a_run_records_its_tls_setting(case_context, monkeypatch, verify_tls, stored, shown):
    """Also the rows of downloads that failed before a connection was made (#183)."""
    seen = {}

    def fake_download_items(requests_list, **kwargs):  # noqa: ANN001
        seen.update(kwargs)
        first, second, third = requests_list
        return [
            _result(first, ok=True, status_code=200, bytes_written=3, sha256="a" * 64, md5="b" * 32,
                    content_type="image/jpeg", dest_path=first.dest_path),
            _result(second, error="Failed to resolve 'b.test'"),
            _result(third, error="cancelled", attempts=0),
        ]

    monkeypatch.setattr("app.services.workers.download_items", fake_download_items)
    task = DownloadTask(
        DownloadTaskConfig(
            case_root=case_context.case_dir,
            case_db_path=case_context.case_db_path,
            evidence_id=case_context.evidence_id,
            items=[{"url": f"https://{n}.test/{n}.jpg", "domain": f"{n}.test", "filename": f"{n}.jpg"} for n in "abc"],
            network=NetworkSettings(concurrency=1, retries=0, timeout_s=5, max_bytes=1024 * 1024),
            db_manager=case_context.manager,
            evidence_label=case_context.evidence_label,
            verify_tls=verify_tls,
        )
    )
    task.run_task()

    assert seen["verify_tls"] is verify_tls
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert [row[0] for row in conn.execute("SELECT tls_verified FROM download_audit ORDER BY id")] == [stored] * 3
        stdout = conn.execute(
            "SELECT stdout FROM process_log WHERE task = 'download' ORDER BY id DESC LIMIT 1"
        ).fetchone()[0]
    finally:
        conn.close()
    lines = stdout.splitlines()[1:]
    assert len(lines) == 3
    assert all(f" {shown}" in line for line in lines)


def test_a_tls_error_is_an_error_with_its_reason():
    reason = "TLS certificate not verified: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed"
    assert DownloadTask._map_download_outcome(reason, False, None) == ("error", False, reason)
