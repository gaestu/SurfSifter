"""A path from the evidence as part of an ``iter_paths`` pattern.

``*``, ``?`` and ``[`` are wildcards in a pattern, and a folder name can hold
them. ``escape_glob`` turns a path into a pattern that matches that path
only, in both file system classes.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from core.evidence_fs import EvidenceFS, MountedFS, escape_glob
from tests.fixtures.file_list_discovery import write_file
from tests.fixtures.tsk_stand_in import tsk_fs

SRC = Path(__file__).resolve().parents[2] / "src"

# A folder name with a wildcard character, and a neighbour that the name
# matches when it is read as a pattern
NAMES = [
    ("App*", "AppX"),
    ("App?", "AppX"),
    ("App[XY]", "AppX"),
    ("App [beta]", "App b"),
    ("App[!X]", "AppY"),
    ("App**", "AppXY"),
    ("[", "x"),
    ("a]b", "a]b2"),
    ("*", "anything"),
]


@pytest.mark.parametrize("text, expected", [
    ("Users/alice/AppData", "Users/alice/AppData"),
    ("", ""),
    ("a*b", "a[*]b"),
    ("a?b", "a[?]b"),
    ("a[b]c", "a[[]b]c"),
    ("**", "[*][*]"),
    ("Data/App [x64]/User Data", "Data/App [[]x64]/User Data"),
    ("a]b!c", "a]b!c"),
])
def test_only_the_three_wildcard_characters_are_changed(text, expected):
    assert escape_glob(text) == expected


def make_fs(kind: str, root: Path):
    return MountedFS(root) if kind == "mounted" else tsk_fs(root)


@pytest.fixture(params=["mounted", "tsk"])
def kind(request):
    return request.param


@pytest.mark.parametrize("name, neighbour", NAMES)
def test_an_escaped_path_matches_only_itself(kind, tmp_path, name, neighbour):
    own = f"Data/{name}/User Data/History"
    other = f"Data/{neighbour}/User Data/History"
    write_file(tmp_path, own, b"own")
    write_file(tmp_path, other, b"other")
    fs = make_fs(kind, tmp_path)

    assert list(fs.iter_paths(escape_glob(own))) == [own]
    assert fs.read_file(own) == b"own"


@pytest.mark.parametrize("name, neighbour", NAMES)
def test_wildcards_after_an_escaped_folder_still_work(kind, tmp_path, name, neighbour):
    folder = f"Data/{name}/logs"
    for path in [f"{folder}/V0100001.log", f"{folder}/V0100002.log", f"{folder}/other.txt",
                 f"Data/{neighbour}/logs/V0100003.log"]:
        write_file(tmp_path, path, b"x")
    fs = make_fs(kind, tmp_path)

    found = sorted(fs.iter_paths(f"{escape_glob(folder)}/V01*.log"))

    assert found == [f"{folder}/V0100001.log", f"{folder}/V0100002.log"]


def test_the_image_search_takes_an_escaped_path_with_a_leading_slash(tmp_path):
    # The file list of an image gives paths with a leading "/"
    own = "Data/App [x64]/User Data/History"
    write_file(tmp_path, own, b"own")
    write_file(tmp_path, "Data/App x/User Data/History", b"other")

    assert list(tsk_fs(tmp_path).iter_paths(escape_glob(f"/{own}"))) == [own]


def test_an_escaped_path_does_not_start_a_walk_of_the_whole_file_system(tmp_path):
    # "**" in a pattern makes PyEwfTskFS walk every folder; in a folder name
    # it is two characters
    own = "Data/App**/History"
    write_file(tmp_path, own, b"own")
    write_file(tmp_path, "Elsewhere/deep/folder/file", b"x")
    fs = tsk_fs(tmp_path)

    assert list(fs.iter_paths(escape_glob(own))) == [own]
    assert "/Elsewhere" not in fs._fs.listed


class TestEscapedLevelInTheImageSearch:
    """``PyEwfTskFS`` looks an escaped folder name up like a name without wildcards."""

    def test_a_folder_that_differs_only_in_case_is_not_taken_too(self, tmp_path):
        # ext4 and APFS can hold both; a name without wildcard characters
        # ("App" beside "app") gives its own folder only, and so does this
        own = "Data/App [x]/User Data/History"
        write_file(tmp_path, own, b"own")
        write_file(tmp_path, "Data/app [x]/User Data/History", b"other")
        fs = tsk_fs(tmp_path)

        assert list(fs.iter_paths(escape_glob(own))) == [own]
        assert list(fs.iter_paths(f"{escape_glob('Data/App [x]')}/*/History")) == [own]

    def test_the_name_is_found_when_only_its_case_differs(self, tmp_path):
        # NTFS: the file list can give another case than the folder has
        real = "Data/App [x]/User Data/History"
        write_file(tmp_path, real, b"own")
        fs = tsk_fs(tmp_path)

        assert list(fs.iter_paths(escape_glob("data/app [X]/user data/history"))) == [real]

    def test_a_name_listed_twice_gives_each_file_once(self, tmp_path):
        # A folder listing of an image can hold a name twice (an entry of a
        # deleted file beside the live one)
        folder = "Users/A [x]/WebCache"
        write_file(tmp_path, f"{folder}/V0100001.log", b"x")
        fs = tsk_fs(tmp_path)
        open_dir = fs._fs.open_dir
        fs._fs.open_dir = lambda path: open_dir(path=path) * (2 if path == "/Users" else 1)

        found = list(fs.iter_paths(f"{escape_glob(folder)}/V01*.log"))

        assert found == [f"{folder}/V0100001.log"]

    def test_a_level_with_a_real_wildcard_is_still_a_pattern(self, tmp_path):
        for path in ["Data/App [x]/Profile 1/History", "Data/App [x]/Profile 2/History",
                     "Data/App [x]/Default/History"]:
            write_file(tmp_path, path, b"x")
        fs = tsk_fs(tmp_path)

        found = sorted(fs.iter_paths(f"{escape_glob('Data/App [x]')}/Profile [[]x] */History"))
        assert found == []
        found = sorted(fs.iter_paths(f"{escape_glob('Data/App [x]')}/Profile */History"))
        assert found == ["Data/App [x]/Profile 1/History", "Data/App [x]/Profile 2/History"]

    @pytest.mark.parametrize("level, name", [
        ("History", "History"),
        ("App [[]x]", "App [x]"),
        ("a[*]b[?]c[[]d", "a*b?c[d"),
        ("[*][*]", "**"),
        ("a]b", "a]b"),
        ("", ""),
        ("Profile *", None),
        ("a?b", None),
        ("[0-9a-f]*_0", None),
        ("[", None),
        ("a[b", None),
        ("[*]*", None),
        ("[*", None),
    ])
    def test_which_levels_name_one_folder(self, level, name):
        from core.evidence_fs import _unescape_glob_level

        assert _unescape_glob_level(level) == name

    @pytest.mark.parametrize("name", ["App*", "a?b", "[", "a]b", "[*]", "[[]", "x[!a]", "**", "plain"])
    def test_an_escaped_name_names_itself(self, name):
        from core.evidence_fs import _unescape_glob_level

        assert _unescape_glob_level(escape_glob(name)) == name


class _PatternRecorder(EvidenceFS):
    """A file system class that keeps the ``walk_directory`` of the base class."""

    def __init__(self) -> None:
        self.patterns: list[str] = []

    def iter_paths(self, glob_pattern: str):
        self.patterns.append(glob_pattern)
        return iter(())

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


def test_the_walk_of_the_base_class_escapes_the_folder():
    fs = _PatternRecorder()

    list(fs.walk_directory("/Data/App*/User Data/"))

    assert fs.patterns == ["Data/App[*]/User Data/**/*"]


# -- no pattern is built from a path that is not escaped ----------------------
#
# A scan of the source code for one form this code base has used: a call of
# iter_paths with an f-string as its argument (also as glob_pattern=), or of
# search_paths with f-strings in its argument (a list or a comprehension of
# them, #225). Every value put into such a string must be a call of
# escape_glob.
#
# What it does not see: a pattern that is built first and passed as a variable
# (get_patterns_for_root and the two places in Chromium Cache are of that
# kind), a pattern joined with "+", "%" or .format(), and the other functions
# that take a pattern (fnmatch, Path.glob, PurePath.match, re). Those places
# are covered by the tests of their extractors, not by this scan.

def unescaped_patterns(root: Path) -> list[str]:
    found = []
    for path in sorted(root.rglob("*.py")):
        where = path.relative_to(root)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            called = getattr(node.func, "attr", "")
            if called not in ("iter_paths", "search_paths"):
                continue
            arguments = node.args + [keyword.value for keyword in node.keywords]
            if called == "search_paths":
                # The patterns are the elements of the argument
                arguments = [inner for argument in arguments for inner in ast.walk(argument)]
            for argument in arguments:
                if not isinstance(argument, ast.JoinedStr):
                    continue
                for value in argument.values:
                    if not isinstance(value, ast.FormattedValue):
                        continue
                    inner = value.value
                    escaped = (
                        isinstance(inner, ast.Call)
                        and getattr(inner.func, "id", getattr(inner.func, "attr", "")) == "escape_glob"
                    )
                    if not escaped:
                        found.append(f"{where}:{node.lineno} {ast.unparse(inner)}")
    return sorted(found)


def test_no_iter_paths_pattern_is_built_from_an_unescaped_value():
    assert unescaped_patterns(SRC) == []


def test_the_scan_finds_what_it_looks_for(tmp_path):
    (tmp_path / "old.py").write_text(
        "from core.evidence_fs import escape_glob\n"
        "def f(fs, folder, name):\n"
        "    a = fs.iter_paths(f'{folder}/V01*.log')\n"
        "    b = fs.iter_paths(f'{escape_glob(folder)}/V01*.log')\n"
        "    c = fs.iter_paths('Users/*/History')\n"
        "    d = fs.iter_paths(f'{escape_glob(folder)}/{name}')\n"
        "    e = fs.iter_paths(glob_pattern=f'{folder}/*')\n"
        "    g = fs.search_paths([f'{folder}/*', f'{escape_glob(folder)}/*', 'Users/*'])\n"
        "    h = fs.search_paths(f'{escape_glob(folder)}/{name}' for name in names)\n",
        encoding="utf-8",
    )

    assert unescaped_patterns(tmp_path) == [
        "old.py:3 folder", "old.py:6 name", "old.py:7 folder", "old.py:8 folder", "old.py:9 name",
    ]
