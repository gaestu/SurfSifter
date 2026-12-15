"""A folder tree and patterns for the tests of ``EvidenceFS.search_paths`` (issue #225).

The tree has what the discovery of Chromium Cache and Chromium Extensions
meets: several users, a browser that only one user has, profiles named by a
wildcard, a folder name with a wildcard character, a file where a pattern
expects a folder, and a ``manifest.json`` further down than its pattern goes.
Every name is valid on FAT, ext4 and NTFS, so the same tree is used on a
directory and in the images of the ``e01`` tests.

``PATTERNS`` are compared one by one: ``search_paths`` must give for each of
them what ``iter_paths`` gives for it alone.
"""
from __future__ import annotations

from pathlib import Path

from core.evidence_fs import escape_glob

CHROME = "AppData/Local/Google/Chrome/User Data"
ORIGIN = f"Users/alice/{CHROME}/Default/Service Worker/CacheStorage/origin1"

FILES = [
    f"Users/alice/{CHROME}/Default/History",
    f"Users/alice/{CHROME}/Default/Preferences",
    f"Users/alice/{CHROME}/Default/Extensions/abcdefgh/1.0_0/manifest.json",
    f"Users/alice/{CHROME}/Default/Extensions/abcdefgh/1.0_0/node_modules/m/manifest.json",
    f"Users/alice/{CHROME}/Default/Extensions/ijklmnop/2.1_0/manifest.json",
    f"Users/alice/{CHROME}/Default/Cache/Cache_Data/index",
    f"Users/alice/{CHROME}/Default/Cache/Cache_Data/f_000001",
    f"{ORIGIN}/cache1/index",
    f"{ORIGIN}/cache1/0123abcd_0",
    f"{ORIGIN}/cache1/0123abcd_1",
    f"{ORIGIN}/cache1/index-dir/the-real-index",
    f"Users/alice/{CHROME}/Profile 1/History",
    f"Users/alice/{CHROME}/Profile 2/Preferences",
    # A file where the patterns of a profile expect a folder
    f"Users/alice/{CHROME}/Local State",
    "Users/Bob/AppData/Local/Microsoft/Edge/User Data/Default/History",
    "Users/Bob/AppData/Roaming/Opera Software/Opera Stable/History",
    "Users/Public/readme.txt",
    "Data/App [x]/User Data/History",
    "Data/App [x]/User Data/Profile [y] 1/History",
    "Data/App y/User Data/History",
    "top.log",
]

PATTERNS = [
    # "*" in the middle, with and without a leading "/"
    f"Users/*/{CHROME}/Default/History",
    f"/Users/*/{CHROME}/Default/History",
    f"//Users//*/{CHROME}/Default/History",
    "Users/*/AppData/Local/*/*/User Data/*/History",
    # A profile named by a wildcard
    f"Users/*/{CHROME}/Profile */History",
    f"Users/*/{CHROME}/Profile */Preferences",
    f"Users/*/{CHROME}/*/Preferences",
    # "*" stays inside one folder name: not the manifest.json in node_modules
    f"Users/*/{CHROME}/*/Extensions/*/*/manifest.json",
    f"/Users/*/{CHROME}/*/Extensions/*/*/manifest.json",
    # Levels in another case
    f"users/*/{CHROME.lower()}/default/history",
    f"Users/*/{CHROME}/DEFAULT/Cache/Cache_Data",
    f"Users/*/{CHROME}/default/Extensions/*/*/manifest.json",
    f"USERS/ALICE/{CHROME}/Default/History",
    # A level that is not there, and one that only one user has
    "Users/*/AppData/Local/Vivaldi/User Data/Default/History",
    "Users/*/AppData/Local/Vivaldi/User Data/Profile */History",
    "Users/*/AppData/Roaming/Opera Software/Opera Stable/History",
    "Users/*/AppData/Roaming/Opera Software/Opera Stable/Default/History",
    "Nothing/*/History",
    # A folder as the last level, with and without "/" at the end
    f"Users/*/{CHROME}/Default/Cache/Cache_Data",
    f"Users/*/{CHROME}/Default/Cache/Cache_Data/",
    f"Users/*/{CHROME}/Default/Cache",
    f"Users/*/{CHROME}/*/Cache/*",
    # A file where a folder is expected
    f"Users/*/{CHROME}/Local State",
    f"Users/*/{CHROME}/Local State/",
    f"Users/*/{CHROME}/Local State/History",
    f"Users/*/{CHROME}/*/History/",
    # Escaped levels (a folder name from the evidence)
    f"{escape_glob('Data/App [x]')}/User Data/History",
    f"{escape_glob('/Data/App [x]')}/User Data/History",
    f"{escape_glob('Data/App [x]')}/*/Profile [[]y] */History",
    f"{escape_glob('Data/App [x]')}/User Data/Profile */History",
    f"{escape_glob('data/app [X]')}/User Data/History",
    # Not escaped: "[x]" is one character
    "Data/App [x]/User Data/History",
    "Data/App [xy]/User Data/History",
    # The searches below a CacheStorage origin
    f"{escape_glob(ORIGIN)}/*/[0-9a-f]*_0",
    f"{escape_glob(ORIGIN)}/*/[0-9a-f]*_1",
    f"{escape_glob(ORIGIN)}/*/index",
    f"{escape_glob(ORIGIN)}/*/*/index",
    f"{escape_glob(ORIGIN)}/*/the-real-index",
    f"{escape_glob(ORIGIN)}/*/*/the-real-index",
    f"{escape_glob(ORIGIN)}/*/f_*",
    # Short patterns and the root
    "Users/*",
    "Users/*/*",
    "Users/[ab]*/AppData",
    "Users/?ob/AppData/*",
    "/Users",
    "/Users/",
    "/top.log",
    "/top.log/",
    "//top*",
    "/*.log",
    "/",
    # Not matched level by level: searched on their own
    "*.log",
    "top.log",
    "Users/**/manifest.json",
]


def write_tree(root: Path) -> Path:
    """Create ``FILES`` below ``root`` and return it."""
    for rel in FILES:
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(rel.encode("utf-8"))
    return root
