"""Copies whose output name comes from the evidence (core.output_paths).

For every extractor that builds an output path from a name of the evidence
(a file name, a folder, a user or profile taken from a path):

- no copy is written outside the output folder, whatever the name is;
- two files of the evidence never become one output file;
- a path of usable names gives the same output name as before.

The shared rule is tested in ``tests/core/test_output_paths.py``; Firefox
Cache also in ``tests/extractors/browser/firefox/test_cache_failed_reads.py``.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from extractors.browser.chromium.storage._discovery import extract_storage_directory
from extractors.browser.firefox.cache.image_carver import save_carved_image
from extractors.browser.firefox.cache.strategies import (
    RUN_FOLDER_OWN_NAMES,
    UsedNames,
    free_output_name,
    is_run_folder_name,
)
from extractors.browser.safari.cache import SafariCacheExtractor
from extractors.browser.safari.favicons import SafariFaviconsExtractor
from extractors.media.filesystem_images.parallel_extractor import (
    ExtractionTask,
    ParallelExtractor,
)
from extractors.media.filesystem_images.utils import (
    compute_flat_rel_path,
    compute_preserved_rel_path,
)
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks, write_file

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
MS_LOCAL = "Users/alice/AppData/Local/Microsoft"
EDGE_LEGACY = "Users/alice/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe/AC/MicrosoftEdge"
JPEG = b"\xff\xd8\xff\xe0" + b"\x01" * 3000


class FakeFS:
    """Evidence that serves the given paths, whatever they look like."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)

    def read_file(self, path: str) -> bytes:
        try:
            return self.files[path]
        except KeyError:
            raise FileNotFoundError(path) from None

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        return iter([self.read_file(path)])

    def open_listed_for_stream(self, path: str, *, metadata_address=None, size=None, chunk_size: int = 65536):
        return "path", self.open_for_stream(path, chunk_size)

    def walk_directory(self, root: str):
        prefix = root.strip("/") + "/"
        return [path for path in self.files if path.strip("/").startswith(prefix)]


def files_below(folder: Path) -> list[str]:
    return sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file())


@pytest.fixture
def work(tmp_path):
    """``work/out`` is the output folder; the test checks that nothing else appears in ``work``."""
    out = tmp_path / "work" / "case" / "evidence" / "out"
    out.mkdir(parents=True)
    return out


def assert_nothing_outside(out: Path) -> None:
    top = out.parents[2]
    outside = [p for p in top.rglob("*") if p.is_file() and out not in p.parents]
    assert outside == []


# ----------------------------------------------------------------- Chromium
class TestChromiumBrowserStorage:
    SOURCE = f"{CHROME}/Local Storage/leveldb"

    def copy(self, out: Path, files: dict[str, bytes]) -> dict:
        loc = {
            "logical_path": self.SOURCE,
            "browser": "chrome",
            "profile": "Default",
            "storage_type": "local_storage",
            "partition_index": 1,
        }
        return extract_storage_directory(FakeFS(files), loc, out, "run", mock_callbacks())

    def test_usable_names_are_unchanged(self, work):
        result = self.copy(work, {
            f"{self.SOURCE}/000003.log": b"log",
            f"{self.SOURCE}/CURRENT": b"current",
            f"{self.SOURCE}/sub/MANIFEST-000001": b"manifest",
        })

        folder = work / result["extracted_path"]
        assert files_below(folder) == ["000003.log", "CURRENT", "sub/MANIFEST-000001"]
        assert result["file_count"] == 3
        assert result["failed_count"] == 0

    def test_file_path_that_leaves_the_folder(self, work):
        result = self.copy(work, {
            f"{self.SOURCE}/000003.log": b"log",
            f"{self.SOURCE}/../../../../../../../../../outside.txt": b"outside",
            f"{self.SOURCE}/sub/../../../../../../../../outside2.txt": b"outside 2",
        })

        assert_nothing_outside(work)
        folder = work / result["extracted_path"]
        assert len(files_below(folder)) == 3
        assert result["file_count"] == 3
        assert (folder / "000003.log").read_bytes() == b"log"

    def test_two_files_that_differ_in_case(self, work):
        result = self.copy(work, {
            f"{self.SOURCE}/000003.log": b"lower",
            f"{self.SOURCE}/000003.LOG": b"upper",
        })

        folder = work / result["extracted_path"]
        assert sorted(p.read_bytes() for p in folder.iterdir()) == [b"lower", b"upper"]
        assert len({name.lower() for name in files_below(folder)}) == 2

    def test_two_locations_that_get_one_folder_name(self, work):
        """The folder name has a short hash of the path: two locations with one name keep their files apart."""
        from core.output_paths import OutputNames

        names = OutputNames(work, own_names=["manifest.json"])
        loc = {
            "logical_path": self.SOURCE,
            "browser": "chrome",
            "profile": "Default",
            "storage_type": "local_storage",
            "partition_index": 1,
        }

        results = [
            extract_storage_directory(
                FakeFS({f"{self.SOURCE}/CURRENT": content}), loc, work, "run", mock_callbacks(),
                output_names=names,
            )
            for content in (b"first", b"second")
        ]

        folders = [result["extracted_path"] for result in results]
        assert folders[1] == f"{folders[0]}_2"
        assert (work / folders[0] / "CURRENT").read_bytes() == b"first"
        assert (work / folders[1] / "CURRENT").read_bytes() == b"second"

    def test_profile_from_the_path(self, work):
        loc = {
            "logical_path": self.SOURCE,
            "browser": "chrome",
            "profile": "..",
            "storage_type": "local_storage",
            "partition_index": 1,
        }

        result = extract_storage_directory(
            FakeFS({f"{self.SOURCE}/CURRENT": b"current"}), loc, work, "run", mock_callbacks(),
        )

        assert_nothing_outside(work)
        assert files_below(work) == [f"{result['extracted_path']}/CURRENT"]


@pytest.mark.parametrize("name", ["chromium_cookies", "chromium_bookmarks"])
class TestChromiumCookiesAndBookmarks:
    def test_usable_path_gives_the_name_as_before(self, name, extractor_registry, work):
        extractor = extractor_registry.get(name)
        source = f"{CHROME}/Cookies"

        info = extractor._extract_file(FakeFS({source: b"db"}), source, work, "chrome", "run", partition_index=2)

        assert info["local_filename"] == "p2_chrome_" + source.replace("/", "_")
        assert (work / info["local_filename"]).read_bytes() == b"db"

    def test_two_paths_that_flatten_to_one_name(self, name, extractor_registry, work):
        """ "a/b_c" and "a_b/c" give the same flat name: the second copy is numbered."""
        from core.output_paths import OutputNames

        extractor = extractor_registry.get(name)
        first, second = "Users/alice/Chrome_Data/Cookies", "Users/alice/Chrome/Data_Cookies"
        fs = FakeFS({first: b"first", second: b"second"})
        names = OutputNames(work)

        infos = [
            extractor._extract_file(fs, path, work, "chrome", "run", partition_index=1, output_names=names)
            for path in (first, second)
        ]

        assert infos[0]["local_filename"] != infos[1]["local_filename"]
        assert (work / infos[0]["local_filename"]).read_bytes() == b"first"
        assert (work / infos[1]["local_filename"]).read_bytes() == b"second"
        assert [info["source_path"] for info in infos] == [first, second]

    def test_long_path_is_cut(self, name, extractor_registry, work):
        extractor = extractor_registry.get(name)
        source = "/".join(["Users", "alice", "x" * 200, "y" * 200, "Cookies"])

        info = extractor._extract_file(FakeFS({source: b"db"}), source, work, "chrome", "run", partition_index=1)

        assert len(info["local_filename"].encode()) < 255
        assert (work / info["local_filename"]).read_bytes() == b"db"

    def test_path_with_dots(self, name, extractor_registry, work):
        extractor = extractor_registry.get(name)
        source = "../../outside/Cookies"

        info = extractor._extract_file(FakeFS({source: b"db"}), source, work, "chrome", "run", partition_index=1)

        assert_nothing_outside(work)
        assert files_below(work) == [info["local_filename"]]


class TestChromiumFavicons:
    def copy(self, extractor, fs, source, out, names=None):
        return extractor._copy_database(
            fs, source, out, "chrome", "favicons", mock_callbacks(), partition_index=1, output_names=names,
        )

    def test_usable_path_gives_the_name_as_before(self, extractor_registry, work):
        source = f"{CHROME}/Favicons"
        path_hash = hashlib.sha256(source.encode()).hexdigest()[:8]

        info = self.copy(extractor_registry.get("chromium_favicons"), FakeFS({source: b"db"}), source, work)

        # The path is relative to the output folder (#174)
        assert info["local_path"] == f"chrome_Default_p1_{path_hash}_Favicons"

    def test_two_paths_with_the_same_short_hash(self, extractor_registry, work, monkeypatch):
        """The hash in the name is 8 characters; two paths that share it keep their own copy."""
        from core.output_paths import OutputNames
        from extractors.browser.chromium.favicons import extractor as module

        class SameDigest:
            def hexdigest(self):
                return "0" * 64

        real_sha256 = hashlib.sha256
        monkeypatch.setattr(
            module.hashlib, "sha256",
            lambda data=b"": SameDigest() if b"Favicons" in data and b"/" in data else real_sha256(data),
        )
        first = "Users/alice/AppData/Local/Google/Chrome/User Data/Default/Favicons"
        second = "Users/bob/AppData/Local/Google/Chrome/User Data/Default/Favicons"
        fs = FakeFS({first: b"alice", second: b"bob", f"{first}-wal": b"wal of alice"})
        names = OutputNames(work)
        extractor = extractor_registry.get("chromium_favicons")

        infos = [self.copy(extractor, fs, path, work, names) for path in (first, second)]

        assert (work / infos[0]["local_path"]).read_bytes() == b"alice"
        assert (work / infos[1]["local_path"]).read_bytes() == b"bob"
        assert infos[0]["local_path"] != infos[1]["local_path"]
        assert (work / (infos[0]["local_path"] + "-wal")).read_bytes() == b"wal of alice"
        assert not (work / (infos[1]["local_path"] + "-wal")).exists()


# ------------------------------------------------------------------ Firefox
class TestFirefoxPermissions:
    def file_info(self, user: str) -> dict:
        return {
            "logical_path": f"Users/{user}/AppData/Roaming/Mozilla/Firefox/Profiles/abc.default/permissions.sqlite",
            "browser": "firefox",
            "profile": "abc.default",
            "file_type": "permissions_sqlite",
        }

    def test_usable_name_is_as_before(self, extractor_registry, work):
        info = self.file_info("alice")
        md5 = hashlib.md5(b"db").hexdigest()

        entry = extractor_registry.get("firefox_permissions")._extract_single_file(
            FakeFS({info["logical_path"]: b"db"}), info, work, 1,
        )

        assert entry["copy_status"] == "ok"
        # The path is relative to the output folder (#174)
        assert entry["extracted_path"] == f"firefox_abc_default_p1_{md5[:8]}_permissions.sqlite"

    def test_same_profile_name_and_content_under_two_users(self, extractor_registry, work):
        """The name has profile and content hash only: each file keeps its own -wal."""
        from core.output_paths import OutputNames

        alice, bob = self.file_info("alice"), self.file_info("bob")
        fs = FakeFS({
            alice["logical_path"]: b"same database",
            bob["logical_path"]: b"same database",
            alice["logical_path"] + "-wal": b"wal of alice",
            bob["logical_path"] + "-wal": b"wal of bob",
        })
        names = OutputNames(work)
        extractor = extractor_registry.get("firefox_permissions")

        entries = [extractor._extract_single_file(fs, info, work, 1, output_names=names) for info in (alice, bob)]

        assert entries[0]["extracted_path"] != entries[1]["extracted_path"]
        wal_files = [
            (work / sidecar["extracted_path"]).read_bytes()
            for entry in entries
            for sidecar in entry["companion_files"]
        ]
        assert wal_files == [b"wal of alice", b"wal of bob"]
        assert len(files_below(work)) == 4

    def test_profile_with_separators(self, extractor_registry, work):
        info = self.file_info("alice")
        info["profile"] = "..\\..\\outside"

        entry = extractor_registry.get("firefox_permissions")._extract_single_file(
            FakeFS({info["logical_path"]: b"db"}), info, work, 1,
        )

        assert entry["copy_status"] == "ok"
        assert_nothing_outside(work)
        assert len(files_below(work)) == 1
        assert "/" not in files_below(work)[0]


class TestFirefoxCacheNames:
    def test_usable_name_is_unchanged(self, work):
        assert free_output_name(work, "A" * 40) == "A" * 40

    @pytest.mark.parametrize("name", [
        "manifest.json",
        "Manifest.JSON",
        "manifest.partial.json",
        "manifest.part-0001.jsonl",
        "manifest.part-0002.jsonl",
        "manifest.part-9999.jsonl",
        "carved_images",
    ])
    def test_name_the_extractor_writes_itself(self, name, work):
        """None of these files exists yet when the copy starts."""
        assert is_run_folder_name(name)
        assert free_output_name(work, name) == f"{name}_1"

    def test_names_of_the_run_folder(self):
        assert set(RUN_FOLDER_OWN_NAMES) == {
            "manifest.json", "manifest.partial.json", "manifest.part-*.jsonl", "carved_images",
        }

    def test_name_given_in_this_run(self, work):
        """As icat needs it: the file of the first copy does not exist yet."""
        used = UsedNames()

        got = [free_output_name(work, "ABC", used) for _ in range(3)]

        assert got == ["ABC", "ABC_1", "ABC_2"]

    def test_name_given_in_this_run_in_another_case(self, work):
        used = UsedNames()

        assert [free_output_name(work, name, used) for name in ("ABC", "abc")] == ["ABC", "abc_1"]

    @pytest.mark.parametrize("name", ["manife\u017ft.json", "man\u0131fest.json", "MAN\u0131FEST.part-0001.jsonl"])
    def test_name_that_some_file_systems_read_as_a_manifest_name(self, name, work):
        """Long s and dotless i have the upper-case letters S and I."""
        assert is_run_folder_name(name)
        assert free_output_name(work, name) == f"{name}_1"

    def test_many_files_with_one_name_do_not_search_from_the_start(self, work, monkeypatch):
        used = UsedNames()
        looked_up = []
        real_exists = Path.exists
        monkeypatch.setattr(Path, "exists", lambda self: looked_up.append(self) or real_exists(self))

        names = [free_output_name(work, "ABC", used) for _ in range(300)]

        assert len(set(names)) == 300
        assert names[-1] == "ABC_299"
        assert len(looked_up) <= 2 * 300

    def test_name_on_disk(self, work):
        (work / "ABC").write_bytes(b"copy")
        (work / "ABC_1").write_bytes(b"copy")

        assert free_output_name(work, "ABC") == "ABC_2"

    @pytest.mark.parametrize("name", ["..", ".", "a/b", "a\\b", "nul", ""])
    def test_name_that_is_not_one_file_name(self, name, work):
        got = free_output_name(work, name)

        assert got and "/" not in got and "\\" not in got
        assert set(got) != {"."}
        assert (work / got).resolve().parent == work.resolve()


class TestFirefoxCacheCarvedImages:
    IMAGE = ("jpeg", ".jpg")

    def test_name_is_as_before(self, work):
        result = save_carved_image(JPEG, work, "A" * 40, self.IMAGE)

        assert result["filename"] == "A" * 40 + ".jpg"
        assert (work / "carved_images" / result["filename"]).read_bytes() == JPEG

    def test_two_entries_with_the_same_file_name(self, work):
        """The same URL in two profiles: two cache files with one name and other content."""
        other = JPEG + b"other"

        first = save_carved_image(JPEG, work, "A" * 40, self.IMAGE)
        second = save_carved_image(other, work, "A" * 40, self.IMAGE)

        assert first["filename"] != second["filename"]
        assert (work / "carved_images" / first["filename"]).read_bytes() == JPEG
        assert (work / "carved_images" / second["filename"]).read_bytes() == other
        assert second["rel_path"].endswith(second["filename"])

    def test_same_content_again_writes_no_new_file(self, work):
        """A run that is ingested again gets the same names."""
        other = JPEG + b"other"
        first = [save_carved_image(body, work, "A" * 40, self.IMAGE)["filename"] for body in (JPEG, other)]

        again = [save_carved_image(body, work, "A" * 40, self.IMAGE)["filename"] for body in (JPEG, other)]

        assert again == first
        assert len(files_below(work / "carved_images")) == 2

    def test_name_with_separators(self, work):
        result = save_carved_image(JPEG, work, "../../outside", self.IMAGE)

        assert_nothing_outside(work)
        assert files_below(work) == [f"carved_images/{result['filename']}"]


# ----------------------------------------------------------------------- IE
IE_CASES = {
    # extractor: two evidence files with the same name under one user
    "ie_inetcookies": (
        f"{MS_LOCAL}/Windows/INetCookies/ABCDEFGH.cookie",
        f"{MS_LOCAL}/Windows/INetCookies/Low/ABCDEFGH.cookie",
    ),
    "ie_dom_storage": (
        f"{MS_LOCAL}/Internet Explorer/DOMStore/ABCDEFGH/example[1].xml",
        f"{MS_LOCAL}/Internet Explorer/DOMStore/IJKLMNOP/example[1].xml",
    ),
    "edge_reading_list": (
        f"{EDGE_LEGACY}/User/Default/ReadingList/item1.dat",
        f"{EDGE_LEGACY}/User/Default/ReadingList/sub/item1.dat",
    ),
}


@pytest.fixture
def run_listed(extractor_registry, case_context, tmp_path):
    """Run an extractor on directory evidence that holds and lists the given files."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)

    def _run(name: str, files: dict[str, bytes], extra: dict | None = None):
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
            **(extra or {}),
        }
        returned = extractor_registry.get(name).run_extraction(MountedFS(root), output_dir, config, mock_callbacks())
        manifest = json.loads((output_dir / "manifest.json").read_text())
        _run.config = config
        return returned, manifest, output_dir

    _run.conn = conn
    try:
        yield _run
    finally:
        conn.close()


@pytest.mark.parametrize("name", sorted(IE_CASES))
class TestIEFileCopies:
    def test_one_file_gets_the_name_as_before(self, name, run_listed):
        first, _second = IE_CASES[name]

        _returned, manifest, output_dir = run_listed(name, {first: b"first"})

        assert [entry["extracted_path"] for entry in manifest["files"]] == [f"p0/alice/{Path(first).name}"]
        assert (output_dir / manifest["files"][0]["extracted_path"]).read_bytes() == b"first"

    def test_two_files_with_one_name_keep_their_copies(self, name, run_listed):
        """Before: both went to p0/alice/<name>, and the manifest gave both entries the last content."""
        first, second = IE_CASES[name]

        _returned, manifest, output_dir = run_listed(name, {first: b"first", second: b"second"})

        entries = {entry["logical_path"].lstrip("/"): entry for entry in manifest["files"]}
        if len(entries) < 2:
            pytest.skip(f"{name} does not find {second}")
        assert entries[first]["extracted_path"] != entries[second]["extracted_path"]
        assert (output_dir / entries[first]["extracted_path"]).read_bytes() == b"first"
        assert (output_dir / entries[second]["extracted_path"]).read_bytes() == b"second"
        for path, content in ((first, b"first"), (second, b"second")):
            assert entries[path]["sha256"] == hashlib.sha256(content).hexdigest()


# ------------------------------------------------------------------- Safari
class TestSafariCache:
    BASE = "Users/alice/Library/Caches/com.apple.Safari"

    def copy(self, source: str, out: Path) -> dict:
        group_dir = out / "run" / "cache_1"
        group_dir.mkdir(parents=True, exist_ok=True)
        return SafariCacheExtractor()._extract_file(FakeFS({source: b"content"}), source, group_dir, out / "run")

    def test_usable_path_is_as_before(self, work):
        self.copy(f"{self.BASE}/WebKitCache/Version 12/Blobs/ABC", work)

        assert files_below(work) == ["run/cache_1/WebKitCache/Version 12/Blobs/ABC"]

    @pytest.mark.parametrize("tail", [
        "WebKitCache/../../../../../../../outside",
        "WebKit/NetworkCache/../../../../../../../outside",
        "WebKit/CacheStorage/../../../../../../../outside",
    ])
    def test_path_that_leaves_the_folder(self, tail, work):
        self.copy(f"{self.BASE}/{tail}", work)

        assert_nothing_outside(work)
        assert len(files_below(work)) == 1
        assert files_below(work)[0].startswith("run/cache_1/")


class TestSafariFavicons:
    def copy(self, source: str, out: Path) -> dict:
        run_dir = out / "run"
        run_dir.mkdir(parents=True, exist_ok=True)
        return SafariFaviconsExtractor()._extract_file(FakeFS({source: b"content"}), source, run_dir, out)

    def test_usable_path_is_as_before(self, work):
        self.copy("Users/alice/Library/Safari/Favicon Cache/Favicons.db", work)

        assert files_below(work) == ["run/favicons/alice/Favicons.db"]

    @pytest.mark.parametrize("source", [
        "Users/alice/Library/Safari/Favicon Cache/../../../../../../../outside.db",
        "Users/alice/Library/Safari/Touch Icons Cache/a/../../../../../../../outside.png",
        "Users/../Library/Safari/Favicon Cache/Favicons.db",
        "Users/alice/Library/Safari/Profiles/../Favicon Cache/Favicons.db",
    ])
    def test_path_that_leaves_the_folder(self, source, work):
        self.copy(source, work)

        assert_nothing_outside(work)
        assert len(files_below(work)) == 1
        assert files_below(work)[0].startswith("run/favicons/") or files_below(work)[0].startswith("run/touch_icons/")


class TestSafariFaviconsFolders:
    """The files of one cache folder stay together; two cache folders never share one."""

    BASE = "Users/alice/Library/Safari/Favicon Cache"

    def copy_all(self, out: Path, sources: list[tuple[int, str, bytes]]) -> list[dict]:
        from core.output_paths import OutputNames

        run_dir = out / "run"
        run_dir.mkdir(parents=True, exist_ok=True)
        names = OutputNames(run_dir, own_names=["manifest.json"])
        folders: dict = {}
        extractor = SafariFaviconsExtractor()
        return [
            extractor._extract_file(
                FakeFS({path: content}), path, run_dir, out,
                partition_index=partition, names=names, folders=folders,
            )
            for partition, path, content in sources
        ]

    def test_same_path_on_two_partitions(self, work):
        """Before: the second database replaced the first, or its -wal went beside the first database."""
        infos = self.copy_all(work, [
            (1, f"{self.BASE}/Favicons.db", b"db of partition 1"),
            (2, f"{self.BASE}/Favicons.db", b"db of partition 2"),
            (2, f"{self.BASE}/Favicons.db-wal", b"wal of partition 2"),
        ])

        assert files_below(work) == [
            "run/favicons/alice/Favicons.db",
            "run/favicons/alice_2/Favicons.db",
            "run/favicons/alice_2/Favicons.db-wal",
        ]
        assert (work / "run/favicons/alice/Favicons.db").read_bytes() == b"db of partition 1"
        assert (work / "run/favicons/alice_2/Favicons.db").read_bytes() == b"db of partition 2"
        assert [info["sha256"] for info in infos] == [
            hashlib.sha256((work / info["local_path"]).read_bytes()).hexdigest() for info in infos
        ]

    def test_files_of_one_folder_stay_together(self, work):
        self.copy_all(work, [
            (1, f"{self.BASE}/Favicons.db", b"db"),
            (1, f"{self.BASE}/Favicons.db-wal", b"wal"),
            (1, f"{self.BASE}/icons/a.png", b"icon"),
        ])

        assert files_below(work) == [
            "run/favicons/alice/Favicons.db",
            "run/favicons/alice/Favicons.db-wal",
            "run/favicons/alice/icons/a.png",
        ]

    def test_name_that_looks_like_a_renamed_copy(self, work):
        """No name of the evidence can be the name another copy is moved to."""
        infos = self.copy_all(work, [
            (1, f"{self.BASE}/x_2.db", b"named x_2"),
            (1, f"{self.BASE}/x.db", b"x of partition 1"),
            (2, f"{self.BASE}/x.db", b"x of partition 2"),
            (2, f"{self.BASE}/x_2.db", b"named x_2 on partition 2"),
        ])

        assert len({info["local_path"] for info in infos}) == 4
        assert [(work / info["local_path"]).read_bytes() for info in infos] == [
            b"named x_2", b"x of partition 1", b"x of partition 2", b"named x_2 on partition 2",
        ]


# -------------------------------------------------------- Filesystem Images
def image_task(fs_path: str, inode: int | None = 5, filename: str | None = None) -> ExtractionTask:
    return ExtractionTask(
        fs_path=fs_path,
        filename=filename if filename is not None else fs_path.rsplit("/", 1)[-1],
        size_bytes=len(JPEG),
        mtime_epoch=None,
        crtime_epoch=None,
        atime_epoch=None,
        ctime_epoch=None,
        inode=inode,
    )


class TestFilesystemImagesNames:
    def test_kept_folders_of_a_usable_path(self):
        assert compute_preserved_rel_path("Users/alice/Pictures/one.jpg") == "Users/alice/Pictures/one.jpg"
        assert compute_preserved_rel_path("Users/alice/one.jpg", "partition_2") == "partition_2/Users/alice/one.jpg"

    @pytest.mark.parametrize("fs_path", [
        "../../../outside.jpg",
        "Users/alice/../../../../outside.jpg",
        "Users\\..\\..\\outside.jpg",
        "/abs/one.jpg",
    ])
    def test_kept_folders_of_a_path_with_dots(self, fs_path, tmp_path):
        rel_path = compute_preserved_rel_path(fs_path, "partition_1")

        assert rel_path.startswith("partition_1/")
        assert ".." not in rel_path.split("/")
        assert tmp_path.resolve() in (tmp_path / rel_path).resolve().parents

    def test_flat_name_is_as_before(self):
        path_hash = hashlib.sha256(b"Users/alice/one.jpg").hexdigest()[:8]

        assert compute_flat_rel_path("Users/alice/one.jpg", "one.jpg", 77) == f"77-{path_hash}_one.jpg"
        assert compute_flat_rel_path("Users/alice/one.jpg", None, None, "partition_1") == (
            f"partition_1/{path_hash}_one.jpg"
        )

    @pytest.mark.parametrize("filename", ["../../outside.jpg", "a/b.jpg", "a\\b.jpg", "..", "x" * 400 + ".jpg"])
    def test_flat_name_is_one_file_name(self, filename, tmp_path):
        rel_path = compute_flat_rel_path("Users/alice/one.jpg", filename, 77)

        assert "/" not in rel_path and "\\" not in rel_path
        assert len(rel_path.encode()) < 255
        assert (tmp_path / rel_path).resolve().parent == tmp_path.resolve()


class TestFilesystemImagesParallelCopy:
    def extractor(self, out: Path, preserve: bool = True) -> ParallelExtractor:
        (out / "extracted").mkdir(exist_ok=True)
        return ParallelExtractor(
            ewf_paths=[], partition_index=1, output_dir=out, max_workers=1, preserve_structure=preserve,
        )

    def test_usable_path_is_as_before(self, work):
        path = "Users/alice/Pictures/one.jpg"

        result = self.extractor(work)._extract_single(FakeFS({path: JPEG}), image_task(path))

        assert result.success is True
        assert result.rel_path == path
        assert (work / "extracted" / path).read_bytes() == JPEG

    def test_path_that_leaves_the_folder(self, work):
        path = "Users/alice/../../../../../../../../outside.jpg"

        result = self.extractor(work)._extract_single(FakeFS({path: JPEG}), image_task(path))

        assert result.success is True
        assert_nothing_outside(work)
        assert files_below(work) == [f"extracted/{result.rel_path}"]

    def test_same_path_twice_keeps_both_images(self, work):
        """Two tasks with one path: before, the second copy replaced the first."""
        path = "Users/alice/Pictures/one.jpg"
        extractor = self.extractor(work)

        first = extractor._extract_single(FakeFS({path: JPEG}), image_task(path, inode=5))
        second = extractor._extract_single(FakeFS({path: JPEG + b"deleted"}), image_task(path, inode=6))

        assert (first.rel_path, second.rel_path) == (path, "Users/alice/Pictures/one_2.jpg")
        assert (work / "extracted" / first.rel_path).read_bytes() == JPEG
        assert (work / "extracted" / second.rel_path).read_bytes() == JPEG + b"deleted"
        assert first.sha256 != second.sha256

    def test_names_are_shared_between_the_partitions_of_a_run(self, work):
        from core.output_paths import OutputNames

        (work / "extracted").mkdir()
        names = OutputNames(work / "extracted")
        path = "Users/alice/Pictures/one.jpg"
        results = []
        for _ in range(2):
            extractor = ParallelExtractor(
                ewf_paths=[], partition_index=1, output_dir=work, max_workers=1,
                preserve_structure=True, output_names=names,
            )
            results.append(extractor._extract_single(FakeFS({path: JPEG}), image_task(path)))

        assert [result.rel_path for result in results] == [path, "Users/alice/Pictures/one_2.jpg"]


class TestFilesystemImagesRun:
    """The sequential copy of a whole run, with the folders of the evidence kept."""

    @pytest.fixture
    def collector(self, monkeypatch):
        from core.statistics_collector import StatisticsCollector

        monkeypatch.setattr(StatisticsCollector, "_instance", Mock())

    def test_usable_paths_are_as_before(self, run_listed, collector):
        paths = ["Users/alice/Pictures/one.jpg", "Users/bob/Pictures/two.jpg"]

        _returned, manifest, output_dir = run_listed(
            "filesystem_images", {path: JPEG + path.encode() for path in paths},
            {"preserve_folder_structure": True, "min_size_bytes": 0},
        )

        assert sorted(entry["rel_path"] for entry in manifest["files"]) == paths
        assert files_below(output_dir / "extracted") == paths

    def test_paths_that_differ_only_in_case_are_copied_and_ingested(self, run_listed, collector, case_context, extractor_registry):
        """
        The second image gets a numbered name (names are compared without
        case); the manifest gives it, and ingestion finds both copies.
        """
        paths = ["Users/alice/Pictures/one.jpg", "Users/alice/pictures/one.jpg"]
        contents = {path: JPEG + path.encode() for path in paths}

        _returned, manifest, output_dir = run_listed(
            "filesystem_images", contents,
            {"preserve_folder_structure": True, "min_size_bytes": 0},
        )

        by_source = {entry["fs_path"].lstrip("/"): entry["rel_path"] for entry in manifest["files"]}
        assert sorted(by_source) == sorted(paths)
        assert sorted(by_source.values()) == ["Users/alice/Pictures/one.jpg", "Users/alice/pictures/one_2.jpg"]
        for path, rel_path in by_source.items():
            assert (output_dir / "extracted" / rel_path).read_bytes() == contents[path]
            entry = next(e for e in manifest["files"] if e["rel_path"] == rel_path)
            assert entry["sha256"] == hashlib.sha256(contents[path]).hexdigest()

        result = extractor_registry.get("filesystem_images").run_ingestion(
            output_dir, run_listed.conn, case_context.evidence_id, run_listed.config, mock_callbacks(),
        ).counts

        assert result["errors"] == 0
        assert result["inserted"] == 2
        stored = run_listed.conn.execute(
            "SELECT sha256 FROM images WHERE evidence_id = ? ORDER BY sha256", (case_context.evidence_id,),
        ).fetchall()
        assert [row[0] for row in stored] == sorted(hashlib.sha256(c).hexdigest() for c in contents.values())
