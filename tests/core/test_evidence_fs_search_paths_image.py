"""``EvidenceFS.search_paths`` on real images (issue #225).

``tests/core/test_evidence_fs_search_paths.py`` compares the search for many
patterns with ``iter_paths`` over stand-ins for The Sleuth Kit. Here the same
tree is written to an ext4 and to a FAT file system, acquired with
``ewfacquirestream`` and read with pyewf and pytsk3: the folders, the names
and the way a path is resolved are those of the libraries. ext4 compares
names with regard to case; FAT compares them without it, as NTFS does, and
has short names.

Marker ``e01``: no CI job runs it. The default command of AGENTS.md runs it;
it is skipped where one of the programs is missing.
"""
from __future__ import annotations

import pytest

from core.evidence_fs import PyEwfTskFS, escape_glob
from tests.fixtures.search_tree import CHROME, PATTERNS, write_tree
from tests.fixtures.tree_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    make_ext4_e01,
    make_fat_e01,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

MAKERS = {"ext4": make_ext4_e01, "fat": make_fat_e01}

# The patterns that are matched level by level. The others walk the whole
# file system with iter_paths in both searches; a few stay in the comparison
PATTERNS_BY_LEVELS = [pattern for pattern in PATTERNS if "/" in pattern and "**" not in pattern]


@pytest.fixture(scope="module", params=list(MAKERS))
def image(request, tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    folder = tmp_path_factory.mktemp(f"{request.param}_image")
    tree = write_tree(folder / "tree")
    return request.param, MAKERS[request.param](folder, tree)


@pytest.fixture
def fs(image):
    evidence_fs = PyEwfTskFS([image[1]], partition_index=0)
    yield evidence_fs
    evidence_fs.close()


def test_same_paths_as_iter_paths_once_per_pattern(fs):
    search = fs.search_paths(PATTERNS)

    for pattern in PATTERNS:
        assert search.paths[pattern] == list(fs.iter_paths(pattern)), pattern
    assert search.errors == {}
    assert sum(1 for found in search.paths.values() if found) > 30


def test_what_is_found(fs, image):
    kind = image[0]

    search = fs.search_paths(PATTERNS_BY_LEVELS)

    history = f"Users/alice/{CHROME}/Default/History"
    assert search.paths[f"Users/*/{CHROME}/Default/History"] == [history]
    assert search.paths[f"/Users/*/{CHROME}/Default/History"] == [history]
    assert search.paths[f"Users/*/{CHROME}/Profile */History"] == [
        f"Users/alice/{CHROME}/Profile 1/History"
    ]
    # "*" stays inside one folder name
    assert sorted(search.paths[f"Users/*/{CHROME}/*/Extensions/*/*/manifest.json"]) == [
        f"Users/alice/{CHROME}/Default/Extensions/abcdefgh/1.0_0/manifest.json",
        f"Users/alice/{CHROME}/Default/Extensions/ijklmnop/2.1_0/manifest.json",
    ]
    assert search.paths["Users/*/AppData/Local/Vivaldi/User Data/Default/History"] == []
    assert search.paths[f"{escape_glob('Data/App [x]')}/User Data/History"] == [
        "Data/App [x]/User Data/History"
    ]
    # A level in another case. With regard to case (ext4) the name is not
    # there as written, and the name of the file system is given; without
    # it (FAT, NTFS) the level opens as written and is given so
    in_another_case = f"users/*/{CHROME.lower()}/default/history"
    assert search.paths[in_another_case] == [
        history if kind == "ext4" else f"users/alice/{CHROME.lower()}/default/history"
    ]
    assert fs.read_file(search.paths[in_another_case][0]) == history.encode("utf-8")


def test_far_fewer_folders_are_opened_than_the_patterns_have_levels(fs):
    search = fs.search_paths(PATTERNS_BY_LEVELS)

    levels = sum(len([level for level in pattern.split("/") if level]) for pattern in PATTERNS_BY_LEVELS)
    # FAT opens more: a level in another case opens as written, under its own spelling
    assert 0 < search.folders_listed < levels / 3
