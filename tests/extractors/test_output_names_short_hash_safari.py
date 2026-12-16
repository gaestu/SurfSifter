"""Safari copies whose name holds a short hash of the evidence path (S8, finding 29).

The output name of a Safari copy holds user (or profile), partition, file
name and the first eight hex characters of a hash of the evidence path (or,
for Top Sites, Reading List and Extensions, a hash that is added only when
the name is taken). Two evidence paths with the same eight characters are
found in about 2^16 tries: before, the second copy replaced the first and
both manifest entries named one file. Now the names of a run are reserved
(``core.output_paths.OutputNames``): a second source that would get a name
already given gets a numbered one.

For every extractor:

- two sources that would get the same name keep two copies, each with its
  own content, and the manifest names both with their own hash;
- an ordinary path gets the output name it had before.

Safari Cache and Favicons are tested in
``tests/extractors/test_output_names_from_evidence.py``.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from core.output_paths import OutputNames
from extractors.browser.safari.bookmarks import SafariBookmarksExtractor
from extractors.browser.safari.cookies import SafariCookiesExtractor
from extractors.browser.safari.downloads import SafariDownloadsExtractor
from extractors.browser.safari.extensions import SafariExtensionsExtractor
from extractors.browser.safari.history import SafariHistoryExtractor
from extractors.browser.safari.reading_list import SafariReadingListExtractor
from extractors.browser.safari.sessions import SafariSessionsExtractor
from extractors.browser.safari.storage._discovery import extract_storage_file
from extractors.browser.safari.top_sites import SafariTopSitesExtractor
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks, write_file
from tests.fixtures.listed_read_stand_in import ReadsListedByPath
from tests.fixtures.short_hash_collisions import colliding_paths, short_hash


class FakeFS(ReadsListedByPath):
    """Evidence that serves the given paths (also to the listed read, #227)."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)

    def read_file(self, path: str) -> bytes:
        try:
            return self.files[path]
        except KeyError:
            raise FileNotFoundError(path) from None


def files_below(folder: Path) -> list[str]:
    return sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file())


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
        manifest_path = output_dir / "manifest.json"
        if not manifest_path.exists():
            # Top Sites, Reading List and Extensions write it into the run folder
            (manifest_path,) = output_dir.glob("*/manifest.json")
        return json.loads(manifest_path.read_text()), output_dir

    try:
        yield _run
    finally:
        conn.close()


def assert_own_copies(
    entries: list[dict], contents: dict[str, bytes], path_key: str, source_key: str, base: Path,
) -> None:
    """Every source has its own file, with its content and the hash the manifest records.

    The paths of the manifest are relative to the output folder ``base`` (#174).
    """
    by_source = {entry[source_key].lstrip("/"): entry for entry in entries}
    assert sorted(by_source) == sorted(contents)
    copies = [by_source[source][path_key] for source in contents]
    assert len({path.lower() for path in copies}) == len(contents)
    for source, content in contents.items():
        entry = by_source[source]
        copy = base / entry[path_key]
        assert copy.read_bytes() == content
        assert entry["sha256"] == hashlib.sha256(copy.read_bytes()).hexdigest()


# --------------------------------------------- one copy per file, hash in the name
# name of the extractor: (class, path below the user folder, hash of the ordinary path)
HASHED = {
    "safari_bookmarks": (SafariBookmarksExtractor, "Library/Safari/Bookmarks.plist", "74a9f2b7"),
    "safari_cookies": (SafariCookiesExtractor, "Library/Cookies/Cookies.binarycookies", "4e45adf6"),
    "safari_downloads": (SafariDownloadsExtractor, "Library/Safari/Downloads.plist", "8c0c5ba8"),
    "safari_history": (SafariHistoryExtractor, "Library/Safari/History.db", "176db738"),
    "safari_sessions": (SafariSessionsExtractor, "Library/Safari/LastSession.plist", "7bb2ccdd"),
}


# The name a second source with the same name gets ("binarycookies" is too
# long to count as an extension: the number goes to the end)
NUMBERED = {
    "Bookmarks.plist": "Bookmarks_2.plist",
    "Cookies.binarycookies": "Cookies.binarycookies_2",
    "Downloads.plist": "Downloads_2.plist",
    "History.db": "History_2.db",
    "LastSession.plist": "LastSession_2.plist",
}


def copy_hashed(name: str, fs, source: str, out: Path, **kwargs) -> dict:
    extractor = HASHED[name][0]()
    if name == "safari_sessions":
        return extractor._extract_file(fs, source, out, **kwargs)
    return extractor._extract_file(fs, source, out, "run", **kwargs)


@pytest.mark.parametrize("name", sorted(HASHED))
class TestHashedNames:
    def test_ordinary_path_gets_the_name_as_before(self, name, work):
        _cls, below_user, path_hash = HASHED[name]
        source = f"Users/alice/{below_user}"
        file_name = below_user.rsplit("/", 1)[-1]
        assert short_hash(source) == path_hash

        info = copy_hashed(name, FakeFS({source: b"db"}), source, work)
        with_partition = copy_hashed(name, FakeFS({source: b"db"}), source, work, partition_index=2)

        # The path is relative to the output folder (#174)
        assert info["local_path"] == f"safari_alice_{path_hash}_{file_name}"
        assert with_partition["local_path"] == f"safari_alice_p2_{path_hash}_{file_name}"
        assert (work / info["local_path"]).read_bytes() == b"db"

    def test_two_paths_with_the_same_short_hash(self, name, run_listed):
        """Before: the second copy replaced the first; both entries named one file."""
        below_user = HASHED[name][1]
        first, second = colliding_paths(f"Volumes/Disk{{n}}/Users/alice/{below_user}")
        contents = {first: b"first source", second: b"second source"}

        manifest, output_dir = run_listed(name, contents)

        assert_own_copies(manifest["files"], contents, "local_path", "source_path", output_dir)

    def test_shared_names_in_direct_calls(self, name, work):
        below_user = HASHED[name][1]
        first, second = colliding_paths(f"Volumes/Disk{{n}}/Users/alice/{below_user}")
        fs = FakeFS({first: b"first source", second: b"second source"})
        names = OutputNames(work, own_names=["manifest.json"])

        infos = [copy_hashed(name, fs, path, work, partition_index=1, output_names=names) for path in (first, second)]

        file_name = below_user.rsplit("/", 1)[-1]
        path_hash = short_hash(first)
        assert [Path(info["local_path"]).name for info in infos] == [
            f"safari_alice_p1_{path_hash}_{file_name}",
            f"safari_alice_p1_{path_hash}_{NUMBERED[file_name]}",
        ]
        assert [(work / info["local_path"]).read_bytes() for info in infos] == [b"first source", b"second source"]


# ------------------------------------------------------------------- Storage
class TestStorage:
    SOURCE = "Users/alice/Library/Safari/LocalStorage/https_example.com_0.localstorage"

    def loc(self, path: str, partition: int = 0) -> dict:
        return {
            "logical_path": path,
            "partition_index": partition,
            "user": "alice",
            "storage_type": "local_storage",
        }

    def test_ordinary_path_gets_the_name_as_before(self, work):
        assert short_hash(self.SOURCE) == "d22a38af"

        result = extract_storage_file(FakeFS({self.SOURCE: b"db"}), self.loc(self.SOURCE), work)

        assert result["copy_status"] == "ok"
        # The path is relative to the output folder (#174)
        assert result["extracted_path"] == "safari_alice_p0_d22a38af_https_example.com_0.localstorage"

    def test_two_paths_with_the_same_short_hash(self, run_listed):
        first, second = colliding_paths(
            "Volumes/Disk{n}/Users/alice/Library/Safari/LocalStorage/https_example.com_0.localstorage"
        )
        contents = {first: b"first source", second: b"second source"}

        manifest, output_dir = run_listed("safari_storage", contents)

        assert [loc["copy_status"] for loc in manifest["storage_locations"]] == ["ok", "ok"]
        assert_own_copies(manifest["storage_locations"], contents, "extracted_path", "logical_path", output_dir)

    def test_shared_names_in_direct_calls(self, work):
        names = OutputNames(work, own_names=["manifest.json"])
        first, second = colliding_paths(
            "Volumes/Disk{n}/Users/alice/Library/Safari/LocalStorage/https_example.com_0.localstorage"
        )
        fs = FakeFS({first: b"first source", second: b"second source"})

        results = [
            extract_storage_file(fs, self.loc(path, 1), work, output_names=names) for path in (first, second)
        ]

        # ".localstorage" is too long to count as an extension: the number goes to the end
        assert [Path(result["extracted_path"]).name for result in results] == [
            f"safari_alice_p1_{short_hash(first)}_https_example.com_0.localstorage",
            f"safari_alice_p1_{short_hash(first)}_https_example.com_0.localstorage_2",
        ]
        assert [(work / result["extracted_path"]).read_bytes() for result in results] == [
            b"first source", b"second source",
        ]


# ---------------------------------- Top Sites, Reading List, Extensions: hash on demand
# name of the extractor: (class, path below the user folder)
ON_DEMAND = {
    "safari_top_sites": (SafariTopSitesExtractor, "Library/Safari/TopSites.plist"),
    "safari_reading_list": (SafariReadingListExtractor, "Library/Safari/Bookmarks.plist"),
    "safari_extensions": (SafariExtensionsExtractor, "Library/Safari/Extensions/Extensions.plist"),
}


def second_name(name: str, user: str, source: str) -> str:
    """The name a second source with the same name got before: a SHA-1 of its path is added."""
    suffix = short_hash(source, "sha1")
    if name == "safari_top_sites":
        return f"safari_{user}_{suffix}_TopSites.plist"
    if name == "safari_reading_list":
        return f"safari_{user}_{suffix}_Bookmarks.plist"
    return f"safari_{user}_Extensions_{suffix}.plist"


def copy_on_demand(name: str, fs, source: str, run_dir: Path, names=None, **kwargs) -> dict:
    extractor = ON_DEMAND[name][0]()
    if names is not None:
        kwargs["output_names"] = names
    return extractor._extract_file(fs, source, run_dir, run_dir.parent, **kwargs)


@pytest.mark.parametrize("name", sorted(ON_DEMAND))
class TestHashOnDemand:
    def test_ordinary_path_gets_the_name_as_before(self, name, work):
        below_user = ON_DEMAND[name][1]
        source = f"Users/alice/{below_user}"
        file_name = below_user.rsplit("/", 1)[-1]
        run_dir = work / "run"
        run_dir.mkdir()

        info = copy_on_demand(name, FakeFS({source: b"plist"}), source, run_dir)
        with_partition = copy_on_demand(name, FakeFS({source: b"plist"}), source, run_dir, partition_index=2)

        # The paths are relative to the output folder, the parent of the run folder (#174)
        assert info["local_path"] == f"run/safari_alice_{file_name}"
        assert with_partition["local_path"] == f"run/safari_alice_p2_{file_name}"
        assert info["extracted_path"] == f"run/safari_alice_{file_name}"
        assert (work / info["local_path"]).read_bytes() == b"plist"

    def test_second_source_with_one_name_keeps_the_hashed_name(self, name, work):
        below_user = ON_DEMAND[name][1]
        first = f"Users/alice/{below_user}"
        second = f"Volumes/Backup/Users/alice/{below_user}"
        run_dir = work / "run"
        run_dir.mkdir()
        names = OutputNames(run_dir, own_names=["manifest.json"])
        fs = FakeFS({first: b"first", second: b"second"})

        infos = [copy_on_demand(name, fs, path, run_dir, names) for path in (first, second)]

        file_name = below_user.rsplit("/", 1)[-1]
        assert [Path(info["local_path"]).name for info in infos] == [
            f"safari_alice_{file_name}", second_name(name, "alice", second),
        ]
        assert [(work / info["local_path"]).read_bytes() for info in infos] == [b"first", b"second"]

    def test_three_sources_whose_added_hash_is_equal(self, name, run_listed):
        """Before: the hashed name was not checked; the third copy replaced the second."""
        below_user = ON_DEMAND[name][1]
        second, third = colliding_paths(f"Volumes/Disk{{n}}/Users/alice/{below_user}", "sha1")
        contents = {
            f"Users/alice/{below_user}": b"first source",
            second: b"second source",
            third: b"third source",
        }

        manifest, output_dir = run_listed(name, contents)

        assert_own_copies(manifest["files"], contents, "local_path", "source_path", output_dir)

    def test_name_of_the_evidence_that_is_the_hashed_name_of_another(self, name, work):
        """Before: whichever came second of the two lost its copy, depending on the order."""
        below_user = ON_DEMAND[name][1]
        first = f"Users/alice/{below_user}"
        second = f"Volumes/Backup/Users/alice/{below_user}"
        taken = second_name(name, "alice", second)
        if name == "safari_extensions":
            # An extension file whose own name is the hashed name
            other = f"Users/alice/Library/Safari/Extensions/{taken[len('safari_alice_'):]}"
        else:
            # A user whose name gives the hashed name
            other = f"Users/alice_{short_hash(second, 'sha1')}/{below_user}"
        run_dir = work / "run"
        run_dir.mkdir()
        names = OutputNames(run_dir, own_names=["manifest.json"])
        sources = {other: b"other", first: b"first", second: b"second"}
        fs = FakeFS(sources)

        infos = [copy_on_demand(name, fs, path, run_dir, names) for path in sources]

        assert Path(infos[0]["local_path"]).name == taken
        assert len({info["local_path"].lower() for info in infos}) == 3
        assert [(work / info["local_path"]).read_bytes() for info in infos] == [b"other", b"first", b"second"]
        for info in infos:
            assert info["sha256"] == hashlib.sha256((work / info["local_path"]).read_bytes()).hexdigest()


def test_extension_names_that_differ_in_case(work):
    """Before: two files on Linux, one on a file system that ignores case. Now two names on every one."""
    first = "Users/alice/Library/Safari/Extensions/Tool.safariextz"
    second = "Users/alice/Library/Safari/Extensions/tool.safariextz"
    run_dir = work / "run"
    run_dir.mkdir()
    names = OutputNames(run_dir, own_names=["manifest.json"])
    fs = FakeFS({first: b"upper", second: b"lower"})

    infos = [copy_on_demand("safari_extensions", fs, path, run_dir, names) for path in (first, second)]

    assert [Path(info["local_path"]).name for info in infos] == [
        "safari_alice_Tool.safariextz", f"safari_alice_tool_{short_hash(second, 'sha1')}.safariextz",
    ]
    assert [(work / info["local_path"]).read_bytes() for info in infos] == [b"upper", b"lower"]
