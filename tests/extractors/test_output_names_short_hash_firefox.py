"""Firefox copies whose name holds a short hash (S8, finding 29).

The output name of a Firefox copy holds browser, profile, partition, file
name and the first six to ten hex characters of a hash of the evidence path
(Favicons: of the content). The user is not in the name: two users with a
profile of the same name are kept apart by the hash only. Two evidence paths
with the same eight characters are found in about 2^16 tries: before, the
second copy replaced the first and both manifest entries named one file. Now
the names of a run are reserved (``core.output_paths.OutputNames``): a second
source that would get a name already given gets a numbered one.

For every extractor:

- two sources that would get the same name keep two copies, each with its
  own content, and the manifest names both with their own hash;
- an ordinary path gets the output name it had before.

Firefox Permissions and Cache are tested in
``tests/extractors/test_output_names_from_evidence.py``; Firefox HSTS numbers
its names itself.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from core.output_paths import OutputNames
from extractors.browser.firefox.autofill import FirefoxAutofillExtractor
from extractors.browser.firefox.bookmarks import FirefoxBookmarksExtractor
from extractors.browser.firefox.config import FirefoxConfigExtractor
from extractors.browser.firefox.cookies import FirefoxCookiesExtractor
from extractors.browser.firefox.downloads import FirefoxDownloadsExtractor
from extractors.browser.firefox.extensions import FirefoxExtensionsExtractor
from extractors.browser.firefox.favicons import FirefoxFaviconsExtractor
from extractors.browser.firefox.history import FirefoxHistoryExtractor
from extractors.browser.firefox.sessions import FirefoxSessionsExtractor
from extractors.browser.firefox.storage._discovery import extract_storage_file
from extractors.browser.firefox.sync_data import FirefoxSyncDataExtractor
from extractors.browser.firefox.tor_state import FirefoxTorStateExtractor
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks, write_file
from tests.fixtures.listed_read_stand_in import ReadsListedByPath
from tests.fixtures.short_hash_collisions import colliding_paths, short_hash

PROFILE = "AppData/Roaming/Mozilla/Firefox/Profiles/abc.default"
TOR_DATA = "Desktop/Tor Browser/Browser/TorBrowser/Data/Tor"


class FakeFS(ReadsListedByPath):
    """Evidence that serves the given paths (also to the listed read, #227)."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)

    def read_file(self, path: str) -> bytes:
        try:
            return self.files[path]
        except KeyError:
            raise FileNotFoundError(path) from None


@pytest.fixture
def work(tmp_path):
    out = tmp_path / "work" / "out"
    out.mkdir(parents=True)
    return out


@pytest.fixture
def run_listed(extractor_registry, case_context, tmp_path):
    """Run an extractor on directory evidence that holds and lists the given files."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)

    def _run(name: str, files: dict[str, bytes]):
        root = tmp_path / "evidence"
        for rel_path, content in files.items():
            write_file(root, rel_path, content)
            add_to_file_list(conn, case_context.evidence_id, rel_path, None)
        output_dir = tmp_path / "output" / name
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": conn,
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            "db_manager": case_context.manager,
        }
        extractor_registry.get(name).run_extraction(MountedFS(root), output_dir, config, mock_callbacks())
        return json.loads((output_dir / "manifest.json").read_text())

    try:
        yield _run
    finally:
        conn.close()


def assert_own_copies(entries: list[dict], contents: dict[str, bytes], path_key: str, base: Path) -> None:
    """Every source has its own file, with its content and the hash the manifest records.

    The paths of the manifest are relative to the output folder ``base`` (#174).
    """
    by_source = {entry["logical_path"].lstrip("/"): entry for entry in entries}
    assert sorted(by_source) == sorted(contents)
    copies = [by_source[source][path_key] for source in contents]
    assert len({path.lower() for path in copies}) == len(contents)
    for source, content in contents.items():
        entry = by_source[source]
        copy = base / entry[path_key]
        assert copy.read_bytes() == content
        assert entry["sha256"] == hashlib.sha256(copy.read_bytes()).hexdigest()


# ------------------------------------------------------------- the copy functions
def file_info(path: str, partition: int, **extra) -> dict:
    return {
        "logical_path": path,
        "browser": "firefox",
        "profile": "abc.default",
        "partition_index": partition,
        **extra,
    }


def copy_autofill(fs, path, out, partition, **kwargs):
    info = file_info(path, partition, file_type="formhistory")
    return FirefoxAutofillExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


def copy_bookmarks(fs, path, out, partition, **kwargs):
    info = file_info(path, partition, artifact_type="bookmarks")
    return FirefoxBookmarksExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


def copy_bookmark_backup(fs, path, out, partition, **kwargs):
    info = file_info(path, partition, artifact_type="bookmark_backup", source_type="backup")
    return FirefoxBookmarksExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


def copy_config(fs, path, out, partition, **kwargs):
    info = file_info(path, partition, file_type="prefs_js")
    return FirefoxConfigExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


def copy_cookies(fs, path, out, partition, **kwargs):
    return FirefoxCookiesExtractor()._extract_file(
        fs, file_info(path, partition), out, mock_callbacks(), partition_index=partition, **kwargs,
    )


def copy_downloads(fs, path, out, partition, **kwargs):
    return FirefoxDownloadsExtractor()._extract_file(
        fs, file_info(path, partition), out, "run", mock_callbacks(), **kwargs,
    )


def copy_extensions(fs, path, out, partition, **kwargs):
    info = file_info(path, partition, filename=path.rsplit("/", 1)[-1])
    return FirefoxExtensionsExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


def copy_favicons(fs, path, out, partition, **kwargs):
    return FirefoxFaviconsExtractor()._copy_database(fs, file_info(path, partition), out, mock_callbacks(), **kwargs)


def copy_history(fs, path, out, partition, **kwargs):
    return FirefoxHistoryExtractor()._extract_file(fs, file_info(path, partition), out, mock_callbacks(), **kwargs)


def copy_sessions(fs, path, out, partition, **kwargs):
    info = file_info(path, partition, file_type="sessionstore_jsonlz4")
    return FirefoxSessionsExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


def copy_storage(fs, path, out, partition, **kwargs):
    loc = file_info(path, partition, storage_type="local_storage", storage_format="legacy_webappsstore")
    return extract_storage_file(fs, loc, out, mock_callbacks(), **kwargs)


def copy_sync_data(fs, path, out, partition, **kwargs):
    return FirefoxSyncDataExtractor()._extract_file(
        fs, file_info(path, partition), out, mock_callbacks(), partition_index=partition, **kwargs,
    )


def copy_tor_state(fs, path, out, partition, **kwargs):
    info = {"logical_path": path, "file_type": "torrc", "partition_index": partition}
    return FirefoxTorStateExtractor()._extract_file(fs, info, out, mock_callbacks(), **kwargs)


# case: (copy function, path with {user}, hash (algorithm, length) or None for
# a content hash, name of an ordinary copy on partition 1, name of a second
# source with that name)
CASES = {
    "autofill": (
        copy_autofill, f"Users/{{user}}/{PROFILE}/formhistory.sqlite", ("sha256", 8),
        "firefox_abc_default_p1_34c2a75d_formhistory", "firefox_abc_default_p1_{h}_formhistory_2",
    ),
    "bookmarks": (
        copy_bookmarks, f"Users/{{user}}/{PROFILE}/places.sqlite", ("sha256", 8),
        "firefox_abc_default_p1_e671af58_places.sqlite", "firefox_abc_default_p1_{h}_places_2.sqlite",
    ),
    "bookmark_backup": (
        copy_bookmark_backup,
        f"Users/{{user}}/{PROFILE}/bookmarkbackups/bookmarks-2026-01-01_10_abc.jsonlz4", ("sha256", 8),
        "firefox_abc_default_p1_a398e1a0_backup_bookmarks-2026-01-01_10_abc.jsonlz4",
        "firefox_abc_default_p1_{h}_backup_bookmarks-2026-01-01_10_abc_2.jsonlz4",
    ),
    "config": (
        copy_config, f"Users/{{user}}/{PROFILE}/prefs.js", ("sha256", 10),
        "firefox_abc_default_p1_15f535d734_prefs_js.js", "firefox_abc_default_p1_{h}_prefs_js_2.js",
    ),
    "cookies": (
        copy_cookies, f"Users/{{user}}/{PROFILE}/cookies.sqlite", ("sha256", 8),
        "firefox_abc_default_p1_ba566142_cookies.sqlite", "firefox_abc_default_p1_{h}_cookies_2.sqlite",
    ),
    "downloads": (
        copy_downloads, f"Users/{{user}}/{PROFILE}/places.sqlite", ("sha256", 8),
        "firefox_abc_default_p1_e671af58_places_downloads.sqlite",
        "firefox_abc_default_p1_{h}_places_downloads_2.sqlite",
    ),
    "extensions": (
        copy_extensions, f"Users/{{user}}/{PROFILE}/extensions.json", ("sha256", 8),
        "firefox_abc_default_p1_04c34cd2_extensions.json", "firefox_abc_default_p1_{h}_extensions_2.json",
    ),
    "favicons": (
        copy_favicons, f"Users/{{user}}/{PROFILE}/favicons.sqlite", None,
        "firefox_abc_default_7bdc25d1_favicons.sqlite", "firefox_abc_default_{h}_favicons_2.sqlite",
    ),
    "history": (
        copy_history, f"Users/{{user}}/{PROFILE}/places.sqlite", ("sha256", 8),
        "firefox_abc_default_p1_e671af58_places.sqlite", "firefox_abc_default_p1_{h}_places_2.sqlite",
    ),
    "sessions": (
        copy_sessions, f"Users/{{user}}/{PROFILE}/sessionstore.jsonlz4", ("sha256", 8),
        "firefox_abc_default_p1_80bf573b_sessionstore_jsonlz4",
        "firefox_abc_default_p1_{h}_sessionstore_jsonlz4_2",
    ),
    "storage": (
        copy_storage, f"Users/{{user}}/{PROFILE}/webappsstore.sqlite", ("md5", 8),
        "firefox_abc_default_p1_06aa1bb8_webappsstore.sqlite",
        "firefox_abc_default_p1_{h}_webappsstore_2.sqlite",
    ),
    "sync_data": (
        copy_sync_data, f"Users/{{user}}/{PROFILE}/signedInUser.json", ("md5", 6),
        "p1_firefox_abc_default_ad8c3c_signedInUser.json", "p1_firefox_abc_default_{h}_signedInUser_2.json",
    ),
    "tor_state": (
        copy_tor_state, f"Users/{{user}}/{TOR_DATA}/torrc", ("sha256", 8),
        "tor_torrc_p1_fca85794_torrc", "tor_torrc_p1_{h}_torrc_2",
    ),
}

# Where the copy is recorded
PATH_KEY = {"favicons": "local_path"}


def two_sources(case: str) -> tuple[dict[str, bytes], str]:
    """Two sources that get one name before the change, and the hash in that name."""
    _copy, template, hashed, _name, _second = CASES[case]
    if hashed is None:
        # The name holds a hash of the content: two users, one profile name,
        # two contents with the same short hash
        first_content, second_content = colliding_paths("favicons database {n}")
        contents = {
            template.format(user="alice"): first_content.encode(),
            template.format(user="bob"): second_content.encode(),
        }
        return contents, short_hash(first_content)
    first, second = colliding_paths(template.format(user="user{n}"), *hashed)
    return {first: b"first source", second: b"second source"}, short_hash(first, *hashed)


@pytest.mark.parametrize("case", sorted(CASES))
class TestShortHashNames:
    def test_ordinary_path_gets_the_name_as_before(self, case, work):
        copy, template, _hashed, name, _second = CASES[case]
        source = template.format(user="alice")

        entry = copy(FakeFS({source: b"db"}), source, work, 1)

        # The path is relative to the output folder (#174)
        assert entry[PATH_KEY.get(case, "extracted_path")] == name
        assert (work / name).read_bytes() == b"db"

    def test_two_sources_in_one_run(self, case, work):
        """Before: the second copy replaced the first; both entries named one file."""
        copy, _template, _hashed, _name, second_name = CASES[case]
        contents, path_hash = two_sources(case)
        fs = FakeFS(contents)
        names = OutputNames(work, own_names=["manifest.json"])

        entries = [copy(fs, path, work, 1, output_names=names) for path in contents]

        path_key = PATH_KEY.get(case, "extracted_path")
        # The first keeps the name it had before, the second gets a number
        assert second_name.count("_2") == 1
        assert [Path(entry[path_key]).name for entry in entries] == [
            second_name.replace("_2", "").format(h=path_hash), second_name.format(h=path_hash),
        ]
        assert_own_copies(entries, contents, path_key, work)


# --------------------------------------------------------- companion files
COMPANIONS = {
    "autofill": ["-wal", "-shm"],
    "bookmarks": ["-wal", "-shm"],
    "cookies": ["-wal", "-journal", "-shm"],
    "downloads": ["-wal", "-journal", "-shm"],
    "history": ["-wal", "-journal", "-shm"],
}


@pytest.mark.parametrize("case", sorted(COMPANIONS))
def test_companion_files_stay_with_their_database(case, work):
    """The journal files of a source are named after its own copy."""
    copy = CASES[case][0]
    contents, _path_hash = two_sources(case)
    files = dict(contents)
    for number, path in enumerate(contents):
        for suffix in COMPANIONS[case]:
            files[path + suffix] = f"{suffix} of source {number}".encode()
    names = OutputNames(work, own_names=["manifest.json"])

    entries = [copy(FakeFS(files), path, work, 1, output_names=names) for path in contents]

    for number, entry in enumerate(entries):
        for suffix in COMPANIONS[case]:
            companion = work / (entry["extracted_path"] + suffix)
            assert companion.read_bytes() == f"{suffix} of source {number}".encode()
    assert len([p for p in work.iterdir() if p.is_file()]) == 2 * (1 + len(COMPANIONS[case]))


# -------------------------------------------------------------- whole runs
# name of the extractor: (case, list of the manifest)
RUNS = {
    "firefox_autofill": ("autofill", "files"),
    "firefox_bookmarks": ("bookmarks", "files"),
    "firefox_browser_storage": ("storage", "storage_locations"),
    "firefox_config": ("config", "files"),
    "firefox_cookies": ("cookies", "files"),
    "firefox_downloads": ("downloads", "files"),
    "firefox_extensions": ("extensions", "files"),
    "firefox_favicons": ("favicons", "files"),
    "firefox_history": ("history", "files"),
    "firefox_sessions": ("sessions", "files"),
    "firefox_sync_data": ("sync_data", "files"),
    "tor_state": ("tor_state", "files"),
}


@pytest.mark.parametrize("name", sorted(RUNS))
def test_two_paths_with_the_same_short_hash_in_a_run(name, run_listed, tmp_path):
    """Before: the second copy replaced the first; both entries named one file."""
    case, list_key = RUNS[name]
    contents, _path_hash = two_sources(case)

    manifest = run_listed(name, contents)

    assert_own_copies(
        manifest[list_key], contents, PATH_KEY.get(case, "extracted_path"), tmp_path / "output" / name,
    )
