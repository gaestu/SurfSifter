"""The search for many patterns at once: ``EvidenceFS.search_paths`` (issue #225).

``iter_paths`` searches one pattern and starts at the root every time. The
discovery of Chromium Cache and Chromium Extensions has thousands of patterns
per partition, so ``search_paths`` takes them all and opens every folder
once. What it finds for a pattern must be what ``iter_paths`` finds for it:
the tests here compare the two on the same trees, for ``MountedFS`` and for
``PyEwfTskFS`` (over the directory stand-in of ``tests/fixtures/tsk_stand_in``
and over stand-ins for what a directory of the host cannot show: names
without regard to case, short names, a name that is there twice, a listing
that ends early). ``test_evidence_fs_search_paths_image.py`` does the same on
real images.
"""
from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import core.evidence_fs as evidence_fs_module
from core.evidence_fs import EvidenceFS, MountedFS, PathSearch, PyEwfTskFS, escape_glob
from tests.fixtures.search_tree import CHROME, FILES, ORIGIN, PATTERNS, write_tree
from tests.fixtures.tsk_stand_in import tsk_fs


def one_by_one(make_fs, patterns):
    """``iter_paths`` once per pattern, each on a file system of its own:
    (paths per pattern, type of the error per pattern)."""
    paths, errors = {}, {}
    for pattern in patterns:
        try:
            paths[pattern] = list(make_fs().iter_paths(pattern))
        except Exception as error:
            paths[pattern] = []
            errors[pattern] = type(error)
    return paths, errors


def assert_same_as_one_by_one(make_fs, patterns, *, in_order: bool = True) -> PathSearch:
    search = make_fs().search_paths(patterns)
    paths, errors = one_by_one(make_fs, patterns)

    assert list(search.paths) == list(dict.fromkeys(patterns))
    for pattern in patterns:
        found, expected = search.paths[pattern], paths[pattern]
        if not in_order:
            found, expected = sorted(found), sorted(expected)
        assert found == expected, pattern
    assert {pattern: type(error) for pattern, error in search.errors.items()} == errors
    return search


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    return write_tree(tmp_path / "evidence")


# ---------------------------------------------------------------------------
# The same paths as iter_paths, pattern by pattern
# ---------------------------------------------------------------------------


class TestSameAsIterPaths:
    def test_pyewf_tsk_fs(self, tree):
        search = assert_same_as_one_by_one(lambda: tsk_fs(tree), PATTERNS)

        # The comparison is not one of empty lists
        assert sum(1 for found in search.paths.values() if found) > 30

    def test_mounted_fs(self, tree):
        # The order of a folder of the host is not fixed between two listings
        search = assert_same_as_one_by_one(lambda: MountedFS(tree), PATTERNS, in_order=False)

        assert sum(1 for found in search.paths.values() if found) > 25

    @pytest.mark.parametrize("make_fs", [tsk_fs, MountedFS], ids=["PyEwfTskFS", "MountedFS"])
    def test_what_is_found(self, tree, make_fs):
        """Some of the answers by their value, not only by the comparison."""
        search = make_fs(tree).search_paths(PATTERNS)

        history = [f"Users/alice/{CHROME}/Default/History"]
        assert search.paths[f"Users/*/{CHROME}/Default/History"] == history
        assert search.paths[f"/Users/*/{CHROME}/Default/History"] == history
        assert search.paths[f"//Users//*/{CHROME}/Default/History"] == history
        assert search.paths[f"Users/*/{CHROME}/Profile */History"] == [
            f"Users/alice/{CHROME}/Profile 1/History"
        ]
        assert sorted(search.paths["Users/*/AppData/Local/*/*/User Data/*/History"]) == [
            "Users/Bob/AppData/Local/Microsoft/Edge/User Data/Default/History",
            f"Users/alice/{CHROME}/Default/History",
            f"Users/alice/{CHROME}/Profile 1/History",
        ]
        # A level that is not there
        assert search.paths["Users/*/AppData/Local/Vivaldi/User Data/Default/History"] == []
        assert search.paths["Users/*/AppData/Roaming/Opera Software/Opera Stable/History"] == [
            "Users/Bob/AppData/Roaming/Opera Software/Opera Stable/History"
        ]
        # An escaped level names one folder
        assert search.paths[f"{escape_glob('Data/App [x]')}/User Data/History"] == [
            "Data/App [x]/User Data/History"
        ]
        assert search.paths["Data/App [xy]/User Data/History"] == ["Data/App y/User Data/History"]
        assert search.paths[f"{escape_glob(ORIGIN)}/*/[0-9a-f]*_0"] == [f"{ORIGIN}/cache1/0123abcd_0"]
        assert search.paths[f"{escape_glob(ORIGIN)}/*/*/the-real-index"] == [
            f"{ORIGIN}/cache1/index-dir/the-real-index"
        ]
        assert search.errors == {}

    @pytest.mark.parametrize("make_fs", [tsk_fs, MountedFS], ids=["PyEwfTskFS", "MountedFS"])
    def test_a_star_stays_inside_one_folder_name(self, tree, make_fs):
        """``Extensions/*/*/manifest.json`` takes no ``manifest.json`` further down."""
        pattern = f"Users/*/{CHROME}/*/Extensions/*/*/manifest.json"

        found = make_fs(tree).search_paths([pattern]).paths[pattern]

        assert sorted(found) == [
            f"Users/alice/{CHROME}/Default/Extensions/abcdefgh/1.0_0/manifest.json",
            f"Users/alice/{CHROME}/Default/Extensions/ijklmnop/2.1_0/manifest.json",
        ]
        assert any("node_modules" in rel for rel in FILES)

    def test_a_level_in_another_case_gives_the_name_of_the_file_system(self, tree):
        """As ``iter_paths`` of ``PyEwfTskFS`` on a file system that compares with case."""
        pattern = f"users/*/{CHROME.lower()}/default/history"

        found = tsk_fs(tree).search_paths([pattern]).paths[pattern]

        assert found == [f"Users/alice/{CHROME}/Default/History"]

    @pytest.mark.parametrize("make_fs", [tsk_fs, MountedFS], ids=["PyEwfTskFS", "MountedFS"])
    def test_a_pattern_given_twice_is_one_entry(self, tree, make_fs):
        pattern = f"Users/*/{CHROME}/Default/History"

        search = make_fs(tree).search_paths([pattern, pattern])

        assert search.paths == {pattern: [f"Users/alice/{CHROME}/Default/History"]}

    @pytest.mark.parametrize("make_fs", [tsk_fs, MountedFS], ids=["PyEwfTskFS", "MountedFS"])
    def test_no_patterns(self, tree, make_fs):
        search = make_fs(tree).search_paths([])

        assert (search.paths, search.errors, search.folders_listed) == ({}, {}, 0)

    def test_a_link_to_a_folder_is_not_followed_on_a_mounted_folder(self, tree, tmp_path):
        outside = tmp_path / "outside" / "User Data" / "Default"
        outside.mkdir(parents=True)
        (outside / "History").write_bytes(b"x")
        (tree / "Users" / "carol").mkdir()
        (tree / "Users" / "carol" / "link").symlink_to(tmp_path / "outside", target_is_directory=True)
        patterns = ["Users/*/link/User Data/Default/History", "Users/*/link", "Users/carol/*"]

        search = assert_same_as_one_by_one(lambda: MountedFS(tree), patterns, in_order=False)

        assert search.paths["Users/*/link/User Data/Default/History"] == []
        assert search.paths["Users/*/link"] == ["Users/carol/link"]


# ---------------------------------------------------------------------------
# Every folder is listed once
# ---------------------------------------------------------------------------


class CountingMountedFS(MountedFS):
    def __init__(self, mount_point: Path) -> None:
        super().__init__(mount_point)
        self.listed: list[str] = []

    def _folder_entries(self, folder: str):
        self.listed.append(folder)
        return super()._folder_entries(folder)


class TestEveryFolderIsListedOnce:
    def test_pyewf_tsk_fs(self, tree):
        fs = tsk_fs(tree)

        search = fs.search_paths(PATTERNS_BY_LEVELS)

        listed = fs._fs.listed
        assert len(listed) == len(set(listed))
        assert search.folders_listed == len(listed)
        # A level that is not there is not opened
        assert not [path for path in listed if "Vivaldi" in path or "Nothing" in path]

    def test_pyewf_tsk_fs_lists_far_less_than_one_search_per_pattern(self, tree):
        together = tsk_fs(tree)
        together.search_paths(PATTERNS_BY_LEVELS)
        alone = tsk_fs(tree)
        for pattern in PATTERNS_BY_LEVELS:
            list(alone.iter_paths(pattern))

        assert len(together._fs.listed) * 5 < len(alone._fs.listed)

    def test_mounted_fs(self, tree):
        fs = CountingMountedFS(tree)

        search = fs.search_paths(PATTERNS_BY_LEVELS)

        assert len(fs.listed) == len(set(fs.listed))
        assert search.folders_listed == len(fs.listed)
        # Only folders that a pattern leads into, not the whole evidence
        assert not [path for path in fs.listed if "node_modules" in path]
        assert "Users/Bob/AppData/Local/Microsoft/Edge/User Data/Default" in fs.listed

    def test_a_pattern_and_its_form_with_a_leading_slash_are_one_search(self, tree):
        pattern = f"Users/*/{CHROME}/Default/History"
        once = tsk_fs(tree)
        once.search_paths([pattern])
        twice = tsk_fs(tree)

        search = twice.search_paths([pattern, f"/{pattern}"])

        assert twice._fs.listed == once._fs.listed
        assert search.paths[pattern] == search.paths[f"/{pattern}"] != []


# The patterns of PATTERNS that are matched level by level; the others are
# searched on their own with iter_paths, which walks everything
PATTERNS_BY_LEVELS = [pattern for pattern in PATTERNS if "/" in pattern and "**" not in pattern]


# ---------------------------------------------------------------------------
# A file system that reads names as NTFS and FAT do
# ---------------------------------------------------------------------------

_TYPE_REG = 1
_TYPE_DIR = 2


class FakeEntry:
    """One entry of a folder listing of ``FakeTsk``."""

    def __init__(self, name: str, kind: int = _TYPE_REG, *, short_name: str = "", meta: bool = True):
        self.name = name
        self.kind = kind
        self.short_name = short_name
        self.info = SimpleNamespace(
            name=SimpleNamespace(
                name=name.encode("utf-8"),
                shrt_name=short_name.encode("utf-8") if short_name else None,
            ),
            meta=SimpleNamespace(type=kind, addr=0, size=0) if meta else None,
        )


class FakeTsk:
    """
    The two calls of ``pytsk3.FS_Info`` that the search uses, over a tree
    that is written down: folder path -> entries.

    A path is resolved as The Sleuth Kit resolves it on NTFS and FAT: without
    regard to case (``ignore_case``), and also by the short name of an entry.
    ``fail`` gives the error that reading a folder raises: when it is opened
    and when a path that goes through it is resolved. ``ends_early`` names
    folders whose listing stops with an ``IOError`` after its first entry
    (a path through them is still resolved).
    """

    def __init__(self, folders: dict[str, list[FakeEntry]], *, ignore_case: bool = True,
                 fail: dict[str, Exception] | None = None, ends_early: tuple[str, ...] = (),
                 breaks: dict[str, Exception] | None = None):
        self.folders = folders
        self.ignore_case = ignore_case
        self.fail = fail or {}
        self.ends_early = ends_early
        # folder -> the error its listing raises after its first entry
        self.breaks = breaks or {}
        self.listed: list[str] = []

    def _same(self, entry: FakeEntry, name: str) -> bool:
        if self.ignore_case:
            return name.lower() in {entry.name.lower(), entry.short_name.lower()} - {""}
        return name == entry.name

    def _resolve(self, path: str):
        """(folder path as stored, entry) of a path; the root has no entry."""
        assert path.startswith("/"), path
        stored, entry = "", None
        for name in [part for part in path.split("/") if part]:
            if entry is not None and entry.kind != _TYPE_DIR:
                raise IOError(f"not a directory: {path}")
            if stored in self.fail:
                raise self.fail[stored]
            for candidate in self.folders.get(stored, []):
                if self._same(candidate, name):
                    entry = candidate
                    break
            else:
                raise IOError(f"not found: {path}")
            stored = f"{stored}/{entry.name}" if stored else entry.name
        return stored, entry

    def open_dir(self, path: str):
        stored, entry = self._resolve(path)
        if entry is not None and entry.kind != _TYPE_DIR:
            raise IOError(f"not a directory: {path}")
        if stored in self.fail:
            raise self.fail[stored]
        self.listed.append(path)
        return self._entries(stored)

    def _entries(self, stored: str):
        for number, entry in enumerate(self.folders.get(stored, [])):
            if stored in self.ends_early and number == 1:
                raise IOError("bad sector")
            if stored in self.breaks and number == 1:
                raise self.breaks[stored]
            yield entry

    def open(self, path: str):
        _stored, entry = self._resolve(path)
        if entry is not None and entry.info.meta is None:
            raise IOError(f"no metadata: {path}")
        return entry


def fake_tsk_fs(tsk: FakeTsk) -> PyEwfTskFS:
    fs = object.__new__(PyEwfTskFS)
    fs._fs = tsk
    fs._pytsk3 = SimpleNamespace(TSK_FS_META_TYPE_DIR=_TYPE_DIR, TSK_FS_META_TYPE_REG=_TYPE_REG)
    return fs


def folder(name: str, **arguments) -> FakeEntry:
    return FakeEntry(name, _TYPE_DIR, **arguments)


def file(name: str, **arguments) -> FakeEntry:
    return FakeEntry(name, _TYPE_REG, **arguments)


def windows_tree() -> dict[str, list[FakeEntry]]:
    return {
        "": [folder("Users"), folder("Program Files", short_name="PROGRA~1"), file("pagefile.sys")],
        "Users": [folder("Alice"), folder("bob"), file("desktop.ini")],
        "Users/Alice": [folder("AppData"), file("NTUSER.DAT")],
        "Users/Alice/AppData": [folder("Local")],
        "Users/Alice/AppData/Local": [folder("Google"), file("IconCache.db")],
        "Users/Alice/AppData/Local/Google": [folder("Chrome")],
        "Users/Alice/AppData/Local/Google/Chrome": [file("History"), folder("Default")],
        "Users/Alice/AppData/Local/Google/Chrome/Default": [file("History"), file("Cookies")],
        "Users/bob": [folder("AppData")],
        "Users/bob/AppData": [folder("Local")],
        "Users/bob/AppData/Local": [],
        "Program Files": [folder("App"), file("readme.txt")],
        "Program Files/App": [file("History")],
    }


WINDOWS_PATTERNS = [
    "Users/*/AppData/Local/Google/Chrome/Default/History",
    "/Users/*/AppData/Local/Google/Chrome/Default/History",
    "Users/*/AppData/Local/Google/Chrome/History",
    "Users/*/AppData/Local/Google/Chrome/Default",
    "Users/*/AppData/Local/Google/Chrome/Default/",
    "Users/*/AppData/Local/Google/Chrome/History/",
    "Users/*/AppData/Local/Mozilla/Firefox/Profiles/*/places.sqlite",
    # Levels in another case: the path is given as the pattern writes it
    "users/*/appdata/local/google/chrome/default/history",
    "USERS/alice/AppData/Local/GOOGLE/Chrome/Default/*",
    "Users/Alice/appdata/*",
    "Users/BOB/AppData",
    "Users/BOB/AppData/",
    "Users/ALICE/ntuser.dat",
    "Users/ALICE/ntuser.dat/",
    "Users/ALICE/ntuser.dat/x",
    # A short name of FAT
    "PROGRA~1/App/History",
    "progra~1/*/History",
    "Program Files/App/History",
    "/PROGRA~1",
    "/PROGRA~1/",
    # A name with ":" (an attribute of a file on NTFS) is opened by its name
    "Users/Alice/NTUSER.DAT:stream",
    "Users/*/NTUSER.DAT:stream/x",
    "/pagefile.sys",
    "/",
]


class TestNamesAsNtfsAndFatReadThem:
    def test_same_as_iter_paths(self):
        search = assert_same_as_one_by_one(
            lambda: fake_tsk_fs(FakeTsk(windows_tree())), WINDOWS_PATTERNS
        )

        assert search.paths["users/*/appdata/local/google/chrome/default/history"] == [
            "users/Alice/appdata/local/google/chrome/default/history"
        ]
        assert search.paths["PROGRA~1/App/History"] == ["PROGRA~1/App/History"]
        assert search.paths["Users/BOB/AppData"] == ["Users/BOB/AppData"]

    def test_same_as_iter_paths_with_regard_to_case(self):
        assert_same_as_one_by_one(
            lambda: fake_tsk_fs(FakeTsk(windows_tree(), ignore_case=False)), WINDOWS_PATTERNS
        )

    def test_every_folder_is_listed_once_per_spelling(self):
        tsk = FakeTsk(windows_tree())

        fake_tsk_fs(tsk).search_paths(WINDOWS_PATTERNS)

        assert len(tsk.listed) == len(set(tsk.listed))

    def test_a_name_that_is_there_twice(self):
        """A deleted and a live entry of one name: both are followed, as by ``iter_paths``."""
        tree = windows_tree()
        tree["Users"] = [folder("Alice"), folder("Alice"), file("Alice"), folder("bob")]
        patterns = [
            "Users/*/AppData/Local/Google/Chrome/Default/History",
            "Users/Alice/AppData/Local/Google/Chrome/Default/History",
            "Users/alice/AppData/*",
            "Users/*",
            "Users/Alice",
        ]
        tsk = FakeTsk(tree)

        search = assert_same_as_one_by_one(lambda: fake_tsk_fs(FakeTsk(tree)), patterns)
        fake_tsk_fs(tsk).search_paths(patterns)

        assert search.paths["Users/*/AppData/Local/Google/Chrome/Default/History"] == [
            "Users/Alice/AppData/Local/Google/Chrome/Default/History"
        ] * 2
        assert len(tsk.listed) == len(set(tsk.listed))

    def test_an_entry_without_metadata(self):
        tree = windows_tree()
        tree["Users"] = [folder("Alice", meta=False), folder("alice"), folder("bob")]
        tree["Users/alice"] = [file("NTUSER.DAT")]
        patterns = ["Users/Alice", "Users/Alice/", "Users/Alice/*", "Users/alice/*", "Users/*/*", "Users/*"]

        for ignore_case in (True, False):
            assert_same_as_one_by_one(
                lambda: fake_tsk_fs(FakeTsk(tree, ignore_case=ignore_case)), patterns
            )

    def test_a_file_before_a_folder_of_the_same_name_in_another_case(self):
        tree = {
            "": [file("data"), folder("Data"), folder("DATA")],
            "Data": [file("History")],
            "DATA": [file("History")],
        }
        patterns = ["data/History", "Data/History", "DATA/History", "dAtA/History", "data", "dAtA", "dAtA/"]

        for ignore_case in (True, False):
            assert_same_as_one_by_one(
                lambda: fake_tsk_fs(FakeTsk(tree, ignore_case=ignore_case)), patterns
            )

    def test_a_listing_that_ends_early(self):
        """The entries read before the error count; a name is still opened as written."""
        make_fs = lambda: fake_tsk_fs(FakeTsk(windows_tree(), ends_early=("Users", "Users/Alice")))  # noqa: E731

        search = assert_same_as_one_by_one(make_fs, WINDOWS_PATTERNS + ["Users/bob/AppData", "Users/*"])

        # "bob" is the second entry of Users: no listing shows it, its name opens it
        assert search.paths["Users/*"] == ["Users/Alice"]
        assert search.paths["Users/bob/AppData"] == ["Users/bob/AppData"]
        assert search.errors == {}


# ---------------------------------------------------------------------------
# A search that fails
# ---------------------------------------------------------------------------


class TestASearchThatFails:
    PATTERNS = [
        "Users/*/AppData/Local/Google/Chrome/Default/History",
        "/Users/*/AppData/Local/Google/Chrome/Default/History",
        "Users/*/AppData/Local/Google/Chrome/*/History",
        "Users/*/AppData/Local/Google/Chrome/History",
        "Users/Alice/AppData/Local/Google/Chrome/Default/Cookies",
        "Users/*/AppData/*",
        "Program Files/*/History",
        "Users/*",
    ]

    def test_only_the_patterns_that_go_through_the_folder_fail(self):
        """An error that is not an ``IOError``: ``iter_paths`` raises it for the same patterns."""
        broken = "Users/Alice/AppData/Local/Google/Chrome"
        make_fs = lambda: fake_tsk_fs(FakeTsk(windows_tree(), fail={broken: RuntimeError("bad entry")}))  # noqa: E731

        search = assert_same_as_one_by_one(make_fs, self.PATTERNS)

        assert sorted(search.errors) == sorted([
            "Users/*/AppData/Local/Google/Chrome/Default/History",
            "/Users/*/AppData/Local/Google/Chrome/Default/History",
            "Users/*/AppData/Local/Google/Chrome/*/History",
            "Users/*/AppData/Local/Google/Chrome/History",
            "Users/Alice/AppData/Local/Google/Chrome/Default/Cookies",
        ])
        assert str(search.errors["Users/*/AppData/Local/Google/Chrome/History"]) == "bad entry"
        assert all(search.paths[pattern] == [] for pattern in search.errors)
        assert search.paths["Program Files/*/History"] == ["Program Files/App/History"]
        assert search.paths["Users/*"] == ["Users/Alice", "Users/bob", "Users/desktop.ini"]

    def test_a_folder_that_cannot_be_opened_is_not_there(self):
        """An ``IOError`` is no failure of the search, as in ``iter_paths``."""
        broken = "Users/Alice/AppData/Local/Google/Chrome"
        make_fs = lambda: fake_tsk_fs(FakeTsk(windows_tree(), fail={broken: IOError("bad sector")}))  # noqa: E731

        search = assert_same_as_one_by_one(make_fs, self.PATTERNS)

        assert search.errors == {}
        assert search.paths["Users/*/AppData/Local/Google/Chrome/Default/History"] == []

    def test_the_failed_folder_is_opened_once(self):
        broken = "Users/Alice/AppData/Local/Google/Chrome"
        opened: list[str] = []

        class Counting(FakeTsk):
            def open_dir(self, path: str):
                opened.append(path)
                return super().open_dir(path)

        tsk = Counting(windows_tree(), fail={broken: RuntimeError("bad entry")})

        fake_tsk_fs(tsk).search_paths(self.PATTERNS)

        assert opened.count(f"/{broken}") == 1

    def test_a_failed_folder_does_not_end_the_pattern_that_ends_at_it(self):
        """``.../Cache`` and ``.../Cache/Cache_Data`` share a level: the folder
        that cannot be listed is still found by the pattern that ends at it."""
        broken = "Users/Alice/AppData/Local/Google/Chrome/Default"
        patterns = [
            "Users/*/AppData/Local/Google/Chrome/Default",
            "Users/*/AppData/Local/Google/Chrome/Default/History",
            "Users/*/AppData/Local/Google/Chrome/Default/",
            "Users/*/AppData/Local/Google/Chrome/History",
        ]
        make_fs = lambda: fake_tsk_fs(FakeTsk(windows_tree(), fail={broken: RuntimeError("bad entry")}))  # noqa: E731

        search = assert_same_as_one_by_one(make_fs, patterns)

        assert search.paths[patterns[0]] == [broken]
        assert sorted(search.errors) == sorted(patterns[1:3])
        assert search.paths[patterns[3]] == ["Users/Alice/AppData/Local/Google/Chrome/History"]

    def test_a_file_that_cannot_be_opened_does_not_end_the_patterns_below_its_name(self):
        """The reverse: the lookup of the entry fails, the lookup of the folder does not."""

        class OpenFails(FakeTsk):
            def open(self, path: str):
                if path.endswith("/Chrome/Default"):
                    raise RuntimeError("bad entry")
                return super().open(path)

        patterns = [
            "Users/*/AppData/Local/Google/Chrome/Default",
            "Users/*/AppData/Local/Google/Chrome/Default/History",
        ]

        search = assert_same_as_one_by_one(lambda: fake_tsk_fs(OpenFails(windows_tree())), patterns)

        assert list(search.errors) == [patterns[0]]
        assert search.paths[patterns[1]] == ["Users/Alice/AppData/Local/Google/Chrome/Default/History"]

    @pytest.mark.parametrize("ignore_case", [True, False])
    def test_an_error_late_in_a_listing_counts_only_if_the_name_was_not_read_before_it(self, ignore_case):
        """The root listing breaks after ``Users``: a level in another case
        still finds it, a wildcard and a name that was not read fail."""
        patterns = [
            "users/Alice/AppData",
            "Users/Alice/AppData",
            "program files/App/History",
            "/*",
            "/pagefile.sys",
            "/PAGEFILE.SYS",
        ]
        make_fs = lambda: fake_tsk_fs(  # noqa: E731
            FakeTsk(windows_tree(), ignore_case=ignore_case, breaks={"": RuntimeError("bad entry")})
        )

        search = assert_same_as_one_by_one(make_fs, patterns)

        assert search.paths["users/Alice/AppData"] == [
            "users/Alice/AppData" if ignore_case else "Users/Alice/AppData"
        ]
        assert "/*" in search.errors

    def test_mounted_fs_takes_an_entry_whose_kind_cannot_be_read_as_no_folder(self, tree, monkeypatch):
        """As ``iter_paths``: the other entries of the folder are found, and so is the entry itself.

        The paths are checked by their value, not compared with
        ``iter_paths``: from Python 3.13 ``Path.rglob`` (which ``iter_paths``
        uses) takes ``os.scandir`` when ``glob`` is imported, so the patch
        below does not reach it there (#236)."""
        chrome = tree / "Users" / "alice" / Path(CHROME)
        monkeypatch.setattr(
            evidence_fs_module.os, "scandir",
            scandir_with(chrome, entry=BrokenEntry()),
        )
        patterns = [
            f"Users/*/{CHROME}/Default/History",
            f"Users/*/{CHROME}/Profile */History",
            f"Users/*/{CHROME}/*",
            f"Users/*/{CHROME}/broken/History",
            "Users/Bob/AppData/Roaming/Opera Software/Opera Stable/History",
        ]

        search = MountedFS(tree).search_paths(patterns)

        assert search.errors == {}
        assert {pattern: sorted(found) for pattern, found in search.paths.items()} == {
            patterns[0]: [f"Users/alice/{CHROME}/Default/History"],
            patterns[1]: [f"Users/alice/{CHROME}/Profile 1/History"],
            patterns[2]: sorted(
                f"Users/alice/{CHROME}/{name}"
                for name in ("Default", "Profile 1", "Profile 2", "Local State", "broken")
            ),
            patterns[3]: [],
            patterns[4]: [patterns[4]],
        }

    def test_mounted_fs_keeps_the_error_of_a_folder_whose_entries_cannot_be_read(self, tree, monkeypatch):
        """Only the patterns that go through the folder fail (``iter_paths``
        walks everything and raises for every pattern)."""
        chrome = tree / "Users" / "alice" / Path(CHROME)
        fs = CountingMountedFS(tree)
        monkeypatch.setattr(
            evidence_fs_module.os, "scandir",
            scandir_with(chrome, error=OSError(5, "Input/output error")),
        )
        patterns = [
            f"Users/*/{CHROME}/Default/History",
            f"Users/*/{CHROME}/Profile */History",
            f"Users/*/{CHROME}",
            "Users/Bob/AppData/Roaming/Opera Software/Opera Stable/History",
            "Users/*",
        ]

        search = fs.search_paths(patterns)

        assert sorted(search.errors) == sorted(patterns[:2])
        assert all(isinstance(error, OSError) for error in search.errors.values())
        assert search.paths[patterns[2]] == [f"Users/alice/{CHROME}"]
        assert search.paths[patterns[3]] == [patterns[3]]
        assert sorted(search.paths["Users/*"]) == ["Users/Bob", "Users/Public", "Users/alice"]
        assert len(fs.listed) == len(set(fs.listed))

    def test_mounted_fs_does_not_go_into_a_junction(self, tree, monkeypatch):
        """On Windows a junction looks like a folder to ``is_dir``; it is a link (``_is_link_entry``)."""
        junction = tree / "Users" / "alice" / "Application Data"
        (junction / "Google").mkdir(parents=True)
        (junction / "Google" / "History").write_bytes(b"x")
        real = evidence_fs_module._is_link_entry
        monkeypatch.setattr(
            evidence_fs_module, "_is_link_entry",
            lambda entry: entry.name == "Application Data" or real(entry),
        )

        search = MountedFS(tree).search_paths([
            "Users/*/Application Data/Google/History",
            "Users/*/Application Data",
            "Users/*/AppData/Local",
        ])

        assert search.paths["Users/*/Application Data/Google/History"] == []
        assert search.paths["Users/*/Application Data"] == ["Users/alice/Application Data"]
        assert sorted(search.paths["Users/*/AppData/Local"]) == [
            "Users/Bob/AppData/Local", "Users/alice/AppData/Local",
        ]
        assert search.errors == {}


class BrokenEntry:
    """An entry of a folder whose kind the host cannot read."""

    name = "broken"

    def is_dir(self, follow_symlinks=True):  # noqa: ARG002
        raise OSError(5, "Input/output error")

    def is_symlink(self):
        raise OSError(5, "Input/output error")


def scandir_with(folder: Path, *, entry=None, error: Exception | None = None):
    """``os.scandir`` that adds ``entry`` to the listing of ``folder``, or
    raises ``error`` after its entries; any other folder is listed as it is."""
    real_scandir = evidence_fs_module.os.scandir

    class Listing:
        def __init__(self, path):
            self._real = real_scandir(path)

        def __enter__(self):
            self._real.__enter__()
            return self

        def __exit__(self, *arguments):
            return self._real.__exit__(*arguments)

        def __iter__(self):
            yield from self._real
            if entry is not None:
                yield entry
            if error is not None:
                raise error

        def close(self):
            self._real.close()

    def scandir(path="."):
        if isinstance(path, (str, Path)) and Path(path) == folder:
            return Listing(path)
        return real_scandir(path)

    return scandir


# ---------------------------------------------------------------------------
# A pattern with more levels than the call stack is deep
# ---------------------------------------------------------------------------


def test_a_pattern_with_more_levels_than_the_recursion_limit():
    """A path of the evidence (an embedded root) can be very deep; the search
    by ``iter_paths`` finds a file below it, and so does this one."""
    depth = sys.getrecursionlimit() + 200
    tree: dict[str, list[FakeEntry]] = {}
    stored = ""
    for _ in range(depth):
        tree[stored] = [folder("d")]
        stored = f"{stored}/d" if stored else "d"
    tree[stored] = [file("History"), file("Cookies")]
    patterns = [f"{stored}/History", f"/{stored}/*", f"{stored}/Nothing"]

    search = fake_tsk_fs(FakeTsk(tree, ignore_case=False)).search_paths(patterns)

    assert search.errors == {}
    assert search.paths[patterns[0]] == [f"{stored}/History"]
    assert search.paths[patterns[1]] == [f"{stored}/History", f"{stored}/Cookies"]
    assert search.paths[patterns[2]] == []
    assert list(fake_tsk_fs(FakeTsk(tree, ignore_case=False)).iter_paths(patterns[0])) == [f"{stored}/History"]


# ---------------------------------------------------------------------------
# A file system class without a search of its own
# ---------------------------------------------------------------------------


class OneByOneFS(EvidenceFS):
    """Keeps ``search_paths`` of the base class."""

    def __init__(self) -> None:
        self.searched: list[str] = []

    def iter_paths(self, glob_pattern: str):
        self.searched.append(glob_pattern)
        if "broken" in glob_pattern:
            raise OSError("bad sector")
        return iter([f"found by {glob_pattern}"])

    def open_for_read(self, path):
        raise NotImplementedError

    def list_users(self):
        return []

    def stat(self, path):
        raise NotImplementedError

    def open_for_stream(self, path, chunk_size=65536):
        raise NotImplementedError

    def iter_all_files(self):
        return iter(())


def test_the_base_class_searches_every_different_pattern_once():
    fs = OneByOneFS()

    search = fs.search_paths(["a/*", "broken/*", "a/*", "/a/*"])

    assert fs.searched == ["a/*", "broken/*", "/a/*"]
    assert search.paths == {"a/*": ["found by a/*"], "broken/*": [], "/a/*": ["found by /a/*"]}
    assert list(search.errors) == ["broken/*"]
    assert isinstance(search.errors["broken/*"], OSError)
