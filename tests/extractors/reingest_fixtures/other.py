"""Re-ingestion fixtures of the carvers, media and system extractors (#132).

Readers that are hard to feed are replaced at their lowest level only: the
registry hive parser (``process_hive_file``), the Jump List parser
(``parse_jumplist_file``) and the DPAPI primitives (``FakeDpapi`` of the
DPAPI tests). The extractors' own ingestion code runs unchanged.
"""
from __future__ import annotations

import hashlib
import io
import json
import random
import sqlite3
from pathlib import Path
from typing import Optional

from ._base import ALL_MODES, RUN_ID, TIMESTAMP, ReingestFixture, write_manifest


def jpeg_bytes(seed: int) -> bytes:
    """A JPEG of random pixels: a different seed gives a different image."""
    from PIL import Image

    rnd = random.Random(seed)
    image = Image.new("RGB", (96, 96))
    image.putdata([(rnd.randrange(256), rnd.randrange(256), rnd.randrange(256)) for _ in range(96 * 96)])
    buffer = io.BytesIO()
    image.save(buffer, "JPEG", quality=95)
    return buffer.getvalue()


def _hashes(data: bytes):
    return hashlib.md5(data).hexdigest(), hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------- Browser Carver
def browser_carver(out: Path, mp):
    history = out / "carved_history.sqlite"
    conn = sqlite3.connect(history)
    conn.execute("CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT, visit_count INTEGER,"
                 " typed_count INTEGER, last_visit_time INTEGER)")
    conn.executemany("INSERT INTO urls (url,title,visit_count,typed_count,last_visit_time) VALUES (?,?,?,?,?)",
                     [("https://a.example/", "A", 2, 1, 1), ("https://b.example/", "B", 1, 0, 2)])
    conn.commit()
    conn.close()
    cookies = out / "carved_cookies.sqlite"
    conn = sqlite3.connect(cookies)
    conn.execute("CREATE TABLE cookies (host_key TEXT, name TEXT, value TEXT, path TEXT, is_secure INTEGER,"
                 " is_httponly INTEGER)")
    conn.executemany("INSERT INTO cookies VALUES (?,?,?,?,?,?)",
                     [("a.example", "sid", "v1", "/", 1, 0), ("b.example", "x", "v2", "/", 0, 1)])
    conn.commit()
    conn.close()
    places = out / "carved_places.sqlite"
    conn = sqlite3.connect(places)
    conn.execute("CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url TEXT, title TEXT, visit_count INTEGER)")
    conn.execute("INSERT INTO moz_places (url,title,visit_count) VALUES ('https://ff.example/','F',3)")
    conn.commit()
    conn.close()
    files = []
    for path, db_type in ((history, "history"), (cookies, "cookies"), (places, "places")):
        md5, sha256 = _hashes(path.read_bytes())
        files.append({"filename": path.name, "path": str(path), "db_type": db_type,
                      "size_bytes": path.stat().st_size, "md5": md5, "sha256": sha256})
    # URLs found by the raw scan, written as browser_carver:raw_scan:<run id>
    (out / "raw_urls.txt").write_text("https://raw1.example/x\nhttps://raw2.example/y\n")
    write_manifest(out, [], browser_files=files)


# ---------------------------------------------------------------- Bulk Extractor
def bulk_extractor(out: Path, mp, *, overwrite_mode: str = "overwrite"):
    (out / "url.txt").write_text("# comment\n100\thttp://bulk1.example/a\tctx\n200\thttp://bulk2.example/b\tctx\n")
    (out / "email.txt").write_text("300\tuser1@bulk.example\tctx\n400\tuser2@bulk.example\tctx\n")
    (out / "domain.txt").write_text("500\tbulk1.example\tctx\n600\tbulk2.example\tctx\n")
    carved = out / "jpeg_carved"
    carved.mkdir()
    (carved / "a.jpg").write_bytes(jpeg_bytes(1))
    # Ingest Results and Run All always pass a mode once Bulk Extractor rows
    # exist (the dialog asks; Run All passes its "delete existing" choice)
    return {"config": {"artifact_types": ["url", "email", "domain"], "carve_images": True,
                       "enable_parallel": False, "overwrite_mode": overwrite_mode}}


# ---------------------------------------------------------------- Swiftbeaver
def swiftbeaver(out: Path, mp, *, run_id: Optional[str] = None, overwrite_mode: str = "overwrite"):
    """A run whose extraction_info.json has no run id (the default), so each
    ingestion takes a new one."""
    run_dir = out / "20260101_000000_abcd1234"
    (run_dir / "metadata").mkdir(parents=True)
    (run_dir / "carved" / "jpeg").mkdir(parents=True)
    data = jpeg_bytes(2)
    (run_dir / "carved" / "jpeg" / "img1.jpg").write_bytes(data)
    md5, sha256 = _hashes(data)
    carved = {"file_path": "jpeg/img1.jpg", "file_type": "jpeg", "size": len(data), "md5": md5, "sha256": sha256,
              "global_start": 1024, "global_end": 1024 + len(data), "validated": True}
    (run_dir / "metadata" / "carved_files.jsonl").write_text(json.dumps(carved) + "\n")
    (run_dir / "metadata" / "string_artefacts.jsonl").write_text(
        json.dumps({"artefact_kind": "url", "content": "http://sb1.example/a", "global_start": 10}) + "\n"
        + json.dumps({"artefact_kind": "url", "content": "http://sb2.example/b", "global_start": 20}) + "\n"
    )
    info = {"command": ["swiftbeaver"], "exit_code": 0, "duration_secs": 1.0, "started_at": TIMESTAMP,
            "finished_at": TIMESTAMP, "evidence_source": "x.E01"}
    if run_id:
        info["run_id"] = run_id
    (out / "extraction_info.json").write_text(json.dumps(info))
    return {"config": {"min_size_bytes": 1, "overwrite_mode": overwrite_mode}}


# ---------------------------------------------------------------- Foremost / Scalpel
def carving_manifest(tool: str) -> dict:
    return {
        "schema_version": "1.0.0", "run_id": RUN_ID, "tool": {"name": tool},
        "started_at": TIMESTAMP, "completed_at": TIMESTAMP,
        "input": {"source": "/e01", "source_type": "ewf", "evidence_id": 1, "context": {}},
        "output": {"root": ".", "carved_dir": "carved", "manifest_path": ""},
        "stats": {"carved_total": 2}, "carved_files": [],
    }


def carved_images(tool: str):
    def build(out: Path, mp):
        carved = out / "carved" / "jpg"
        carved.mkdir(parents=True)
        (carved / "00000001.jpg").write_bytes(jpeg_bytes(3))
        (carved / "00000002.jpg").write_bytes(jpeg_bytes(4))
        (out / "manifest.json").write_text(json.dumps(carving_manifest(tool)))
        return {"config": {"enable_parallel": False}}
    return build


# ---------------------------------------------------------------- Filesystem Images
def filesystem_images(out: Path, mp):
    extracted = out / "extracted" / "partition_1"
    extracted.mkdir(parents=True)
    files = []
    for index, name in enumerate(("one.jpg", "two.jpg")):
        data = jpeg_bytes(10 + index)
        (extracted / name).write_bytes(data)
        md5, sha256 = _hashes(data)
        files.append({"rel_path": f"partition_1/{name}", "filename": name, "md5": md5, "sha256": sha256,
                      "size_bytes": len(data), "fs_path": f"/Pictures/{name}", "partition_index": 1,
                      "inode": 100 + index, "mtime_epoch": 1700000000, "crtime_epoch": 1700000000,
                      "atime_epoch": 1700000000, "ctime_epoch": 1700000000})
    write_manifest(out, files)


def file_list(out: Path, mp):
    (out / "placeholder.txt").write_text("File List has no output its ingestion reads")


# ---------------------------------------------------------------- Registry
def registry(out: Path, mp):
    from extractors.system.registry import ingestion
    from extractors.system.registry.parser import RegistryFinding

    def fake_process_hive_file(hive_path, target):
        return [RegistryFinding(
            detector_id=target["name"], name="system:os_version", value="Windows 10 Pro", confidence="high",
            provenance="registry", hive=str(hive_path), path="Microsoft\\Windows NT\\CurrentVersion\\ProductName",
        )]

    mp.setattr(ingestion, "process_hive_file", fake_process_hive_file)
    (out / "hives").mkdir()
    hives = []
    # The same hive path on two partitions
    for partition in (1, 2):
        local = f"hives/p{partition}_SOFTWARE"
        content = f"hive of partition {partition}".encode()
        (out / local).write_bytes(content)
        md5, sha256 = _hashes(content)
        hives.append({"original_path": "/Windows/System32/config/SOFTWARE", "partition_index": partition,
                      "inode": 11, "filename": "SOFTWARE", "logical_hive": "SOFTWARE", "copy_status": "ok",
                      "local_path": local, "size": len(content), "md5": md5, "sha256": sha256})
    (out / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID, "status": "ok", "timestamp": TIMESTAMP, "extracted_hives": hives}))


# ---------------------------------------------------------------- Jump Lists
def jump_lists(out: Path, mp):
    import extractors.system.jump_lists.extractor as jump_lists_module

    def fake_parse(file_path):
        text = Path(file_path).read_bytes().decode()
        return [{"entry_id": "1", "target_path": f"C:\\Docs\\{text}.docx", "url": "https://jl1.example/a"},
                {"entry_id": "2", "target_path": f"C:\\Docs\\{text}2.docx"}]

    mp.setattr(jump_lists_module, "parse_jumplist_file", fake_parse)
    files = []
    for partition in (1, 2):
        name = f"p{partition}_1b4dd67f29cb1962.automaticDestinations-ms"
        content = f"part{partition}".encode()
        (out / name).write_bytes(content)
        md5, sha256 = _hashes(content)
        files.append({
            "filename": name, "extracted_path": name,
            "logical_path": "/Users/a/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations/"
                            "1b4dd67f29cb1962.automaticDestinations-ms",
            "appid": "1b4dd67f29cb1962", "source_type": "jumplist_auto", "partition_index": partition,
            "copy_status": "ok", "md5": md5, "sha256": sha256, "file_size_bytes": len(content),
        })
    write_manifest(out, files)


# ---------------------------------------------------------------- macOS Plist
def macos_plist(out: Path, mp):
    from tests.extractors.system.test_macos_plist_partitions import SYSTEM_VERSION, manifest_entry, system_version

    entries = [manifest_entry(out, SYSTEM_VERSION, partition, "system_version", system_version(partition))
               for partition in (1, 2)]
    (out / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID, "extractor": "macos_plist", "status": "ok", "notes": [], "files": entries}))


# ---------------------------------------------------------------- DPAPI Decrypt
def dpapi_decrypt(out: Path, mp):
    from tests.extractors.system import test_dpapi_pipeline_partitions as dpapi

    dpapi.FakeDpapi().install(mp)
    workspace = dpapi.Workspace(out)
    workspace.hives(1, "p1", {dpapi.SID_ALICE: "alice"})
    workspace.chrome_user(1, "p1", "alice", dpapi.SID_ALICE, dpapi.GUID_A, dpapi.aes("chrome-p1"))
    workspace.hives(2, "p2", {dpapi.SID_ALICE: "alice"})
    workspace.chrome_user(2, "p2", "alice", dpapi.SID_ALICE, dpapi.GUID_B, dpapi.aes("chrome-p2"))
    workspace.write_manifest()
    manifest = json.loads((out / "manifest.json").read_text())
    manifest["run_id"] = RUN_ID
    (out / "manifest.json").write_text(json.dumps(manifest))

    def prepare(conn):
        # Rows of the browser extractors that the pipeline decrypts
        dpapi.add_row(conn, 1, "credentials", dpapi.v10(dpapi.aes("chrome-p1"), "pw1"), 1)
        dpapi.add_row(conn, 1, "cookies", dpapi.v10(dpapi.aes("chrome-p2"), "ck2"), 2)

    return {"prepare": prepare}


# Jump Lists and DPAPI Decrypt delete all their rows of the evidence before
# they ingest, not only the run's (unchanged by #132).
JUMP_LIST_TABLES = ("jump_list_entries",)
DPAPI_TABLES = ("decrypt_audit", "chromium_app_keys", "dpapi_master_keys", "windows_users")

FIXTURES = {
    "browser_carver": ReingestFixture(browser_carver, ("browser_history", "cookies", "urls")),
    # Takes the config run id, or a new one when the config has none
    "bulk_extractor": ReingestFixture(
        bulk_extractor, ("urls", "emails", "domains", "image_discoveries", "extracted_files"),
        run_id_changes_in=ALL_MODES,
    ),
    # Takes a new run id when extraction_info.json has none
    "swiftbeaver": ReingestFixture(
        swiftbeaver, ("urls", "image_discoveries", "extracted_files"), run_id_changes_in=ALL_MODES,
    ),
    "foremost_carver": ReingestFixture(carved_images("foremost"), ("image_discoveries",)),
    "scalpel": ReingestFixture(carved_images("scalpel"), ("image_discoveries",)),
    "filesystem_images": ReingestFixture(filesystem_images, ("image_discoveries",)),
    "file_list": ReingestFixture(
        file_list, writes_nothing="File List writes its rows during extraction; its ingestion does nothing",
    ),
    "system_registry": ReingestFixture(registry, ("os_indicators",)),
    # Takes the config run id (the Run All batch run id) before the manifest's
    "system_jump_lists": ReingestFixture(jump_lists, ("jump_list_entries", "urls"),
                                         run_id_changes_in=("run_all_reuse",),
                                         evidence_wide_tables=JUMP_LIST_TABLES),
    # SystemVersion.plist has no date: detected_at_utc is the time of the ingestion
    "system_macos_plist": ReingestFixture(macos_plist, ("os_indicators",),
                                          ingestion_time_columns={"os_indicators": ("detected_at_utc",)}),
    "system_dpapi_decrypt": ReingestFixture(dpapi_decrypt, ("dpapi_master_keys", "chromium_app_keys"),
                                            evidence_wide_tables=DPAPI_TABLES),
}
