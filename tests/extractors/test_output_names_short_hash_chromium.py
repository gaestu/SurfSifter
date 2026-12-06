"""Chromium copies whose output name is kept apart by a short hash only.

Many Chromium extractors name a copy ``{browser}_{profile}_p{partition}_{hash}_{file}``,
where ``{hash}`` is the first 8 or 10 hex characters of a hash of the evidence
path or of the file content. When browser, profile, partition and file name
are equal, that hash is all that keeps two sources apart: two paths (or two
contents) with the same short hash would get one output file, and the second
copy would replace the first (core.output_paths, ``OutputNames``).

For every extractor below a whole extraction run is made on a stand-in
partition with a file list:

- two sources that get the same name: two copies, each with its own content,
  and two manifest entries that name two files whose content matches the
  recorded hash;
- one ordinary path: the output name is the one it had before.

The two paths or contents with the same short hash are searched by
``tests.fixtures.short_hash_collisions``.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)
from tests.fixtures.short_hash_collisions import colliding_paths, short_hash

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data"
# A folder above the user folder: browser, profile, user, partition and file
# name stay the same, only the hash of the path differs
CHROME_ON_DISK = "Volumes/disk{n}/Users/alice/AppData/Local/Google/Chrome/User Data"


@pytest.fixture
def evidence_conn(case_context):
    conn = case_context.manager.get_evidence_conn(
        case_context.evidence_id, case_context.evidence_label
    )
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture
def run(extractor_registry, case_context, evidence_conn, tmp_path, monkeypatch):
    """Run one extractor on partition 1 with the given files; return the copied manifest entries."""

    def _run(name: str, files: dict[str, bytes], unlisted: dict[str, bytes] | None = None) -> list[dict]:
        roots = make_partition_roots(tmp_path, 1)
        for rel_path, content in files.items():
            write_file(roots[1], rel_path, content)
            add_to_file_list(evidence_conn, case_context.evidence_id, rel_path, 1)
        for rel_path, content in (unlisted or {}).items():
            write_file(roots[1], rel_path, content)
        patch_open_ewf_partition(monkeypatch, roots)

        output_dir = tmp_path / "output" / name
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": evidence_conn,
            "browsers": ["chrome"],
        }
        extractor_registry.get(name).run_extraction(
            PartitionFS(roots[1], 1, EWF_PATHS), output_dir, config, mock_callbacks()
        )
        manifest = json.loads((output_dir / "manifest.json").read_text())
        entries = [entry for entry in manifest["files"] if entry.get("copy_status") != "error"]
        for entry in entries:
            entry["copy"] = Path(entry["extracted_path"])
            if not entry["copy"].is_absolute():
                entry["copy"] = output_dir / entry["copy"]
        return entries

    return _run


def assert_each_source_has_its_own_copy(entries: list[dict], files: dict[str, bytes]) -> None:
    assert sorted(entry["logical_path"] for entry in entries) == sorted(files)
    assert len({entry["copy"] for entry in entries}) == len(files)
    for entry in entries:
        content = entry["copy"].read_bytes()
        assert content == files[entry["logical_path"]]
        assert hashlib.sha256(content).hexdigest() == entry["sha256"]


def path_pair(file_name: str, algorithm: str = "sha256", length: int = 8) -> tuple[str, str]:
    """Two paths of one Chrome profile file whose short hash is equal."""
    first, second = colliding_paths(f"{CHROME_ON_DISK}/{file_name}", algorithm, length)
    assert short_hash(first, algorithm, length) == short_hash(second, algorithm, length)
    return first, second


def content_pair(text: str) -> tuple[bytes, bytes]:
    """Two contents whose MD5 begins with the same 8 hex characters."""
    first, second = colliding_paths(f"{text} {{n}}", "md5", 8)
    return first.encode(), second.encode()


# ------------------------------------------------- names with a path hash
# name, file below the profile, hash length, the name an ordinary path gets
PATH_HASH_CASES = [
    ("chromium_autofill", "Default/Web Data", 8, "chrome_Default_p1_abbcca36_web_data"),
    ("chromium_config", "Default/Preferences", 10, "chrome_Default_p1_07f17a1baa_preferences.json"),
    ("chromium_downloads", "Default/History", 8, "chrome_Default_p1_c6ada2dd_History"),
    ("chromium_history", "Default/History", 8, "chrome_Default_p1_c6ada2dd_History"),
    ("media_history", "Default/Media History", 8, "chrome_Default_p1_fb789ac1_Media_History"),
    ("chromium_permissions", "Default/Preferences", 8, "chrome_Default_p1_07f17a1b_preferences"),
    ("chromium_site_engagement", "Default/Preferences", 8, "chrome_Default_p1_07f17a1b_Preferences"),
    (
        "chromium_transport_security", "Default/Network/TransportSecurity", 8,
        "p1_chrome_alice_Default_feab9b75_TransportSecurity",
    ),
]
PATH_HASH_IDS = [case[0] for case in PATH_HASH_CASES]


@pytest.mark.parametrize("name, file_name, length, expected", PATH_HASH_CASES, ids=PATH_HASH_IDS)
def test_ordinary_path_keeps_its_name(run, name, file_name, length, expected):
    entries = run(name, {f"{CHROME}/{file_name}": b"database"})

    assert len(entries) == 1
    assert entries[0]["copy"].name == expected
    assert entries[0]["copy"].read_bytes() == b"database"


@pytest.mark.parametrize("name, file_name, length, expected", PATH_HASH_CASES, ids=PATH_HASH_IDS)
def test_two_paths_with_the_same_short_hash(run, name, file_name, length, expected):
    first, second = path_pair(file_name, length=length)
    files = {first: b"first source", second: b"second source"}

    entries = run(name, files)

    assert_each_source_has_its_own_copy(entries, files)
    # The second copy gets the name of the first with a number
    names = sorted(entry["copy"].name for entry in entries)
    assert names[1] == f"{names[0]}_2" or names[1] == names[0].replace(".json", "_2.json")


@pytest.mark.parametrize("name", ["chromium_downloads", "chromium_history", "media_history"])
def test_journal_files_of_two_sources_with_one_name(run, name):
    """The -wal file of each database is named after the copy of that database."""
    file_name = "Default/Media History" if name == "media_history" else "Default/History"
    first, second = path_pair(file_name)
    databases = {first: b"first source", second: b"second source"}
    journals = {f"{first}-wal": b"wal of the first", f"{second}-wal": b"wal of the second"}

    # The journal files are read next to their database, not found in the file list
    entries = run(name, databases, unlisted=journals)

    assert_each_source_has_its_own_copy(entries, databases)
    for entry in entries:
        wal = Path(f"{entry['copy']}-wal")
        assert wal.read_bytes() == journals[f"{entry['logical_path']}-wal"]


# ---------------------------------------------- names with a content hash
def test_sessions_ordinary_file_keeps_its_name(run):
    entries = run("chromium_sessions", {f"{CHROME}/Default/Sessions/Session_13300000000000000": b"session data"})

    assert len(entries) == 1
    assert entries[0]["copy"].name == "chrome_Default_session_timestamped_p1_13300000000000000_faae34fc"


def test_sessions_two_files_with_the_same_short_content_hash(run):
    first_content, second_content = content_pair("session data")
    rel = "Default/Sessions/Session_13300000000000000"
    files = {
        f"{CHROME_ON_DISK.replace('{n}', '1')}/{rel}": first_content,
        f"{CHROME_ON_DISK.replace('{n}', '2')}/{rel}": second_content,
    }

    entries = run("chromium_sessions", files)

    assert_each_source_has_its_own_copy(entries, files)


def test_sessions_two_files_with_the_same_content(run):
    """Same content under two users: two sources, two copies."""
    rel = "Default/Sessions/Session_13300000000000000"
    files = {
        f"{CHROME_ON_DISK.replace('{n}', '1')}/{rel}": b"session data",
        f"{CHROME_ON_DISK.replace('{n}', '2')}/{rel}": b"session data",
    }

    entries = run("chromium_sessions", files)

    assert_each_source_has_its_own_copy(entries, files)


def test_sync_data_ordinary_file_keeps_its_name(run):
    entries = run("chromium_sync_data", {f"{CHROME}/Default/Preferences": b'{"sync": {}}'})

    assert len(entries) == 1
    assert entries[0]["copy"].name == "chrome_Default_p1_59eb4d66_Preferences"


def test_sync_data_two_files_with_the_same_short_content_hash(run):
    first_content, second_content = content_pair('{"sync": {}}')
    files = {
        f"{CHROME_ON_DISK.replace('{n}', '1')}/Default/Preferences": first_content,
        f"{CHROME_ON_DISK.replace('{n}', '2')}/Default/Preferences": second_content,
    }

    entries = run("chromium_sync_data", files)

    assert_each_source_has_its_own_copy(entries, files)


# Two applications with an embedded Chromium, each with a debug.log
APP = "ProgramData/App{n}/cache"


def embedded_app_files(debug_logs: dict[str, bytes]) -> dict[str, bytes]:
    files = {}
    for app, content in debug_logs.items():
        root = APP.replace("{n}", app)
        files[f"{root}/Cookies"] = b"cookies"
        files[f"{root}/History"] = b"history"
        files[f"{root}/debug.log"] = content
    return files


def test_embedded_debug_log_ordinary_file_keeps_its_name(run):
    entries = run("chromium_embedded_artifacts", embedded_app_files({"A": b"debug log"}))

    assert len(entries) == 1
    assert entries[0]["copy"].name == "debug_p1_3b94ac1b.log"


def test_embedded_debug_logs_with_the_same_short_content_hash(run):
    first_content, second_content = content_pair("debug log")
    files = embedded_app_files({"A": first_content, "B": second_content})

    entries = run("chromium_embedded_artifacts", files)

    debug_logs = {path: content for path, content in files.items() if path.endswith("debug.log")}
    assert_each_source_has_its_own_copy(entries, debug_logs)
    assert all(entry["filename"] == entry["copy"].name for entry in entries)
