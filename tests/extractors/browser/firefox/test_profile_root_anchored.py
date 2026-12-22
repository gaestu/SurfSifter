"""A profile root starts a folder name, with or without a leading ``/`` (#195).

The Firefox extractors searched the file list with one ``LIKE`` pattern per
profile root. For a root that does not start with ``*/`` the pattern also took
a folder whose name only ends with the first folder of the root
(``MyUsers/alice/Library/Application Support/Firefox/Profiles``), and for a
root that starts with ``*/`` it needed a ``/`` in front of the root, so a
profile at the top of a volume in a file list row without a leading ``/`` was
not found. Tor State checked its paths a second time (#170) and found such
bundles, so the two disagreed. Every Firefox extractor now passes its matches
through the check of Tor State (``below_root``).
"""
from __future__ import annotations

import ast
import re
import sqlite3
import time
from pathlib import Path

import pytest

from extractors._shared.file_list_discovery import discover_from_file_list
from extractors.browser.firefox._patterns import (
    FIREFOX_BROWSERS,
    LABEL_ONLY_BROWSERS,
    below_root,
    get_artifact_like_patterns,
    get_profile_root_like_patterns,
    profile_root_check,
    root_segments,
)
from extractors.browser.firefox.tor_state._patterns import TOR_DATA_ROOTS, in_tor_data_folder
from tests.fixtures.file_list_discovery import add_to_file_list
from tests.fixtures.firefox_extractor_runs import EXTRACTOR_FILES, found_profiles, run_extractor

ALL_BROWSERS = list(FIREFOX_BROWSERS)
# The browsers with folders of their own: Firefox, Tor Browser and the forks (#3)
ROOT_BROWSERS = [browser for browser in FIREFOX_BROWSERS if browser not in LABEL_ONLY_BROWSERS]
PROFILE_NAME = {**dict.fromkeys(ROOT_BROWSERS, "abcd1234.default-release"), "tor": "profile.default"}


def _roots(browser: str) -> list[str]:
    """The roots of a browser, each once (without the absolute variants)."""
    return list(dict.fromkeys(root.lstrip("/") for root in FIREFOX_BROWSERS[browser]["profile_roots"]))


PROFILE_ROOTS = [(browser, root) for browser in ROOT_BROWSERS for root in _roots(browser)]


def _tail(root: str) -> str:
    """The root without the folders a leading ``*/`` stands for."""
    root = root.lstrip("/")
    return root[2:] if root.startswith("*/") else root


def _example(root: str) -> str:
    """A folder of a root, with its wildcards filled in."""
    return root.lstrip("/").replace("tor-browser*", "tor-browser_en-US").replace("*", "alice")


def _oracle(path: str, roots) -> bool:
    """Reference for the tests only: a regular expression per root. The root
    starts the path or follows a ``/``, ``*`` is any text (line breaks too),
    ASCII letters in any case, and the path goes on below the root."""
    for root in roots:
        regex = "(?:^|/)" + ".*".join(re.escape(part) for part in _tail(root).split("*")) + "/"
        if re.search(regex, path, re.DOTALL | re.IGNORECASE | re.ASCII):
            return True
    return False


def _like(path: str, pattern: str) -> bool:
    conn = sqlite3.connect(":memory:")
    try:
        return bool(conn.execute("SELECT ? LIKE ? ESCAPE '\\'", (path, pattern)).fetchone()[0])
    finally:
        conn.close()


ALL_PROFILE_ROOTS = [root for _, root in PROFILE_ROOTS]
CHECK = profile_root_check(ALL_BROWSERS)


def _paths_of(root: str) -> list[str]:
    """Paths around one root: below it at the top, below another folder, in
    upper case, with a line break in the part of a ``*``; the root folder
    itself, a folder that only starts like the root's last folder, a folder
    that only ends like the root's first folder."""
    folder = _example(root)
    top = _example(_tail(root))
    paths = [
        f"{top}/x.default/places.sqlite",
        f"Windows.old/{folder}/x.default/places.sqlite",
        f"{top.upper()}/places.sqlite",
        f"{top}",
        f"{top}X/places.sqlite",
        f"x/My{top}/x.default/places.sqlite",
        f"My{top}/places.sqlite",
    ]
    if "*" in _tail(root):
        filled = _tail(root).replace("*", "a\nb", 1).replace("*", "c")
        paths.append(filled + "/places.sqlite")
    return paths


GENERATED = list(dict.fromkeys(path for root in ALL_PROFILE_ROOTS for path in _paths_of(root)))


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "path,expected",
    [
        ("/Users/alice/Library/Application Support/Firefox/Profiles/x.default/places.sqlite", True),
        ("Users/alice/Library/Application Support/Firefox/Profiles/x.default/places.sqlite", True),
        ("/MyUsers/alice/Library/Application Support/Firefox/Profiles/x.default/places.sqlite", False),
        ("MyUsers/alice/Library/Application Support/Firefox/Profiles/x.default/places.sqlite", False),
        ("/Volumes/Backup/OldUsers/alice/Library/Application Support/Firefox/Profiles/x/places.sqlite", False),
        (".mozilla/firefox/x.default/places.sqlite", True),
        ("/.mozilla/firefox/x.default/places.sqlite", True),
        ("home/alice/my.mozilla/firefox/x.default/places.sqlite", False),
        ("TorBrowser-Data/Browser/profile.default/places.sqlite", True),
        ("x/NotTorBrowser-Data/Browser/profile.default/places.sqlite", False),
        ("Tor Browser/Data/Browser/profile.default/places.sqlite", True),
        ("x/MyTor Browser/Data/Browser/profile.default/places.sqlite", False),
        # Below another root, which starts a folder name: found
        ("MyUsers/alice/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/places.sqlite", True),
        # The root folder itself, and a folder that only starts like its last folder
        ("/home/alice/.mozilla/firefox", False),
        ("/home/alice/.mozilla/firefoxold/x.default/places.sqlite", False),
        # ASCII letters in any case
        ("/USERS/ALICE/LIBRARY/APPLICATION SUPPORT/FIREFOX/PROFILES/X/places.sqlite", True),
    ],
)
def test_profile_root_check(path: str, expected: bool) -> None:
    assert CHECK(path) is expected
    assert _oracle(path, ALL_PROFILE_ROOTS) is expected


def test_check_agrees_with_the_reference_on_every_root() -> None:
    """Generated from FIREFOX_BROWSERS: a root added later is checked too."""
    differ = [path for path in GENERATED if CHECK(path) is not _oracle(path, ALL_PROFILE_ROOTS)]
    assert differ == []
    for path in GENERATED:
        assert CHECK(f"/{path}") is _oracle(f"/{path}", ALL_PROFILE_ROOTS), path


def test_like_patterns_find_every_path_the_check_takes() -> None:
    """The check runs on what the LIKE step found: every path it takes must be
    found by a LIKE pattern, with and without a leading ``/``."""
    patterns = get_profile_root_like_patterns(ALL_BROWSERS)
    for path in GENERATED:
        for form in (path, f"/{path}"):
            if CHECK(form):
                assert any(_like(form, pattern) for pattern in patterns), form


def test_check_of_one_browser_uses_its_roots() -> None:
    firefox = profile_root_check(["firefox"])
    tor = profile_root_check(["tor"])
    path = "TorBrowser-Data/Browser/profile.default/places.sqlite"
    assert tor(path) and not firefox(path)
    assert profile_root_check(["firefox_esr"])("/home/a/.mozilla/firefox/x.default-esr/places.sqlite")
    assert not profile_root_check(["chrome"])("/home/a/.mozilla/firefox/x.default/places.sqlite")


def test_tor_state_uses_the_shared_check() -> None:
    """Tor State keeps its answers; its roots go through below_root."""
    for subdir in (None, "keys"):
        segments = root_segments(TOR_DATA_ROOTS, subdir)
        for root in TOR_DATA_ROOTS:
            path = f"{_example(_tail(root))}/{subdir or 'x'}/state"
            assert in_tor_data_folder(path, subdir) is below_root(path, segments) is True


def test_artifact_like_patterns_are_below_the_roots() -> None:
    patterns = get_artifact_like_patterns(ALL_BROWSERS, "indexeddb")
    path = ".mozilla/firefox/x.default/storage/default/https+++a.org/idb/1.sqlite"
    assert any(_like(path, pattern) for pattern in patterns)
    assert CHECK(path)
    assert get_artifact_like_patterns(["chrome"], "indexeddb") == []
    assert "%Users/%/AppData/Roaming/Mozilla/Firefox/Profiles/webappsstore.sqlite" in (
        get_artifact_like_patterns(["firefox"], "local_storage")
    )


@pytest.mark.parametrize("below", [False, True])
def test_long_path_is_answered_in_time(below: bool) -> None:
    count = 20000 // len("/Users/Library/Application Support/Firefox") + 1
    path = "/Users/Library/Application Support/Firefox" * count + "/Mozilla/Firefox"
    path += "/Profiles/x/places.sqlite" if below else "/Profile/x/places.sqlite"
    assert len(path) >= 20000
    start = time.perf_counter()
    assert CHECK(path) is below
    assert time.perf_counter() - start < 1.0


def test_discovery_leaves_out_what_the_check_does_not_take(evidence_db, case_context) -> None:
    """The result, its counts and its partitions hold only the rows kept."""
    kept = "/Users/a/Library/Application Support/Firefox/Profiles/x.default/places.sqlite"
    add_to_file_list(evidence_db, case_context.evidence_id, kept, 1)
    add_to_file_list(
        evidence_db, case_context.evidence_id,
        "/MyUsers/a/Library/Application Support/Firefox/Profiles/x.default/places.sqlite", 2,
    )
    patterns = get_profile_root_like_patterns(["firefox"])
    unchecked = discover_from_file_list(
        evidence_db, case_context.evidence_id,
        filename_patterns=["places.sqlite"], path_patterns=patterns, path_patterns_are_like=True,
    )
    assert unchecked.total_matches == 2
    result = discover_from_file_list(
        evidence_db, case_context.evidence_id,
        filename_patterns=["places.sqlite"], path_patterns=patterns, path_patterns_are_like=True,
        path_check=profile_root_check(["firefox"]),
    )
    assert [match.file_path for match in result.get_all_matches()] == [kept]
    assert result.total_matches == 1
    assert result.partitions_with_matches == [1]


# ---------------------------------------------------------------------------
# Every extractor and Tor State: the same bundles with and without a leading /
# ---------------------------------------------------------------------------


def _profile_folders() -> dict[str, str]:
    """Profile folder -> label: every root at the top of the volume and below
    another folder."""
    folders: dict[str, str] = {}
    for browser, root in PROFILE_ROOTS:
        folders[f"{_example(_tail(root))}/{PROFILE_NAME[browser]}"] = browser
        folders[f"Windows.old/{_example(root)}/{PROFILE_NAME[browser]}"] = browser
    return folders


def _tor_data_files() -> list[str]:
    files: list[str] = []
    for root in TOR_DATA_ROOTS:
        files += [f"{_example(_tail(root))}/state", f"Windows.old/{_example(root)}/state"]
    return list(dict.fromkeys(files))


@pytest.mark.parametrize("leading_slash", [True, False], ids=["slash", "no-slash"])
@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_every_extractor_finds_every_root_with_and_without_a_leading_slash(
    name, leading_slash, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Before #195, a root that starts with ``*/`` at the top of the volume was
    not found in a row without a leading ``/``."""
    folders = _profile_folders()
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{folder}/{EXTRACTOR_FILES[name]}" for folder in folders], leading_slash=leading_slash,
    )
    assert manifest["status"] == "ok"
    assert {path: label for label, _, path in found_profiles(manifest)} == folders


@pytest.mark.parametrize("leading_slash", [True, False], ids=["slash", "no-slash"])
def test_tor_state_finds_every_root_with_and_without_a_leading_slash(
    leading_slash, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    files = _tor_data_files()
    manifest = run_extractor(
        "tor_state", extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        files, leading_slash=leading_slash,
    )
    assert {entry["logical_path"].lstrip("/") for entry in manifest["files"]} == set(files)


def test_tor_state_and_the_extractors_agree_on_the_bundles_at_the_top_without_a_slash() -> None:
    """The layouts on which they disagreed before #195: a profile root and
    its Tor data folder at the top of the volume, without a leading ``/``."""
    for profile_root, data_root in (
        ("*/TorBrowser/Data/Browser", "*/TorBrowser/Data/Tor"),
        ("*/Tor Browser/Data/Browser", "*/Tor Browser/Data/Tor"),
        ("*/tor-browser*/Data/Browser", "*/tor-browser*/Data/Tor"),
        ("*/TorBrowser.app/Data/Browser", "*/TorBrowser.app/Data/Tor"),
        ("*/TorBrowser_*.app/Data/Browser", "*/TorBrowser_*.app/Data/Tor"),
        ("*/TorBrowser-Data/Browser", "*/TorBrowser-Data/Tor"),
        ("*/org.torproject.torbrowser*/files", "*/org.torproject.torbrowser*/files/tor"),
    ):
        assert profile_root in _roots("tor") and data_root in TOR_DATA_ROOTS
        assert CHECK(f"{_example(_tail(profile_root))}/profile.default/places.sqlite")
        assert in_tor_data_folder(f"{_example(_tail(data_root))}/state")


# ---------------------------------------------------------------------------
# A folder whose name only ends with the first folder of a root
# ---------------------------------------------------------------------------


def _look_alike(root: str) -> str:
    """``My`` in front of the first folder of the root (after its ``*/``)."""
    return f"x/My{_example(_tail(root))}"


def test_look_alikes_are_not_below_their_own_root() -> None:
    for root in ALL_PROFILE_ROOTS + TOR_DATA_ROOTS:
        assert not _oracle(f"{_look_alike(root)}/p/f", [root]), root
    # At least the macOS Firefox root lies below no other root
    look = f"{_look_alike('Users/*/Library/Application Support/Firefox/Profiles')}/p/f"
    assert not _oracle(look, ALL_PROFILE_ROOTS)


@pytest.mark.parametrize("leading_slash", [True, False], ids=["slash", "no-slash"])
@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_every_extractor_leaves_out_the_look_alike_folders(
    name, leading_slash, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """A look-alike folder is found only where the path lies below another
    root that starts a folder name there (``MyUsers/alice/AppData/Roaming/
    Mozilla/Firefox/Profiles`` is below ``*/Mozilla/Firefox/Profiles``)."""
    folders = list(dict.fromkeys(
        f"{_look_alike(root)}/{PROFILE_NAME[browser]}" for browser, root in PROFILE_ROOTS
    ))
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{folder}/{EXTRACTOR_FILES[name]}" for folder in folders], leading_slash=leading_slash,
    )
    assert manifest["status"] in ("ok", "skipped")
    expected = {folder for folder in folders if _oracle(f"{folder}/{EXTRACTOR_FILES[name]}", ALL_PROFILE_ROOTS)}
    assert {path for _, _, path in found_profiles(manifest)} == expected
    assert len(expected) < len(folders)


@pytest.mark.parametrize("leading_slash", [True, False], ids=["slash", "no-slash"])
def test_tor_state_leaves_out_the_look_alike_folders(
    leading_slash, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    files = list(dict.fromkeys(f"{_look_alike(root)}/state" for root in TOR_DATA_ROOTS))
    manifest = run_extractor(
        "tor_state", extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        files, leading_slash=leading_slash,
    )
    expected = {path for path in files if _oracle(path, TOR_DATA_ROOTS)}
    assert {entry["logical_path"].lstrip("/") for entry in manifest.get("files", [])} == expected


# ---------------------------------------------------------------------------
# Every search with the root patterns passes the check
# ---------------------------------------------------------------------------

FIREFOX_SOURCE = Path(__file__).resolve().parents[4] / "src" / "extractors" / "browser" / "firefox"
ROOT_PATTERN_HELPERS = {"get_profile_root_like_patterns", "get_artifact_like_patterns"}


def _discovery_calls(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
            if name == "discover_from_file_list":
                yield node


def test_every_search_with_the_root_patterns_passes_the_check() -> None:
    """The root patterns find more than the roots (``MyUsers/…``): they are
    built in one place (``_profile_search.py``, #6), and a module that uses
    them from there must pass ``ProfileSearch.check`` to every search with
    LIKE patterns."""
    own_patterns = []
    users = []
    missing = []
    for source in sorted(FIREFOX_SOURCE.rglob("*.py")):
        name = source.relative_to(FIREFOX_SOURCE).as_posix()
        if name in ("_patterns.py", "_profile_search.py"):
            continue
        tree = ast.parse(source.read_text(encoding="utf-8"))
        imported = {
            alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) for alias in node.names
        }
        if imported & ROOT_PATTERN_HELPERS:
            own_patterns.append(name)
        if "ProfileSearch" not in imported:
            continue
        users.append(name)
        for call in _discovery_calls(tree):
            keywords = {keyword.arg: keyword.value for keyword in call.keywords}
            like = keywords.get("path_patterns_are_like")
            if isinstance(like, ast.Constant) and like.value is True and (
                ast.unparse(keywords.get("match_check", ast.Constant(None))) != "profiles.check"
            ):
                missing.append(f"{name}:{call.lineno}")
    assert own_patterns == []
    assert len(users) == 14, users
    assert missing == []
