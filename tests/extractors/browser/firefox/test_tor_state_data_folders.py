"""Tor State finds the Tor data folder wherever the bundle lies (#170).

Tor State searched a fixed list of folders, while the Firefox extractors
find a Tor Browser profile below any ``TorBrowser/Data/Browser`` folder, in
the Tor Browser 3.x layout and on Android (#136). A bundle in a folder of
another name, a Linux bundle outside ``home``, the 3.x layout and Android
were missed. Tor State now takes its folders from the Tor Browser profile
roots of the Firefox extractors, so a test fails when the two drift apart
(the Tails root is named as the exception).
"""
from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

import pytest

from extractors.browser.firefox.tor_state._patterns import (
    NO_TOR_DATA_FOLDER,
    OTHER_TOR_DATA_FOLDERS,
    TOR_DATA_ROOTS,
    get_tor_data_like_patterns,
    in_tor_data_folder,
    tor_data_root_of,
    tor_profile_roots,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)


def _example(root: str) -> str:
    """A folder of a root, with its wildcards filled in."""
    return root.lstrip("/").replace("tor-browser*", "tor-browser_en-US").replace("*", "alice")


def _like(path: str, pattern: str) -> bool:
    conn = sqlite3.connect(":memory:")
    try:
        return bool(conn.execute("SELECT ? LIKE ? ESCAPE '\\'", (path, pattern)).fetchone()[0])
    finally:
        conn.close()


def _run(
    runs, files, extractor_registry, case_context, evidence_db, tmp_path: Path, monkeypatch,
    leading_slash: bool = True,
) -> dict:
    """Write ``files`` (relative path -> content) to partition 1, list them in
    the file list (with or without a leading ``/``) and run each extractor
    of ``runs`` (name -> browsers). Returns name -> manifest."""
    root = tmp_path / "partition1"
    root.mkdir()
    patch_open_ewf_partition(monkeypatch, {1: root})
    for path, content in files.items():
        write_file(root, path, content)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}" if leading_slash else path, 1)
    manifests = {}
    for name, browsers in runs.items():
        output_dir = tmp_path / f"output_{name}"
        config = {
            "evidence_conn": evidence_db,
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "browsers": list(browsers),
        }
        extractor_registry.get(name).run_extraction(
            PartitionFS(root, 1, EWF_PATHS), output_dir, config, mock_callbacks()
        )
        manifests[name] = json.loads((output_dir / "manifest.json").read_text())
    return manifests


def _found(manifest: dict) -> set[str]:
    return {entry["logical_path"].lstrip("/") for entry in manifest["files"]}


# ---------------------------------------------------------------------------
# The roots come from the Tor Browser profile roots of the Firefox extractors
# ---------------------------------------------------------------------------


def test_every_tor_profile_root_has_a_tor_data_folder_or_a_named_exception() -> None:
    """A profile root added to the Firefox extractors is searched by Tor State
    (``…/Data/Browser`` and ``…/TorBrowser-Data/Browser`` give ``…/Tor``), or
    it needs an entry in OTHER_TOR_DATA_FOLDERS or NO_TOR_DATA_FOLDER."""
    roots = tor_profile_roots()
    unmatched = [root for root in roots if tor_data_root_of(root) is None and root not in NO_TOR_DATA_FOLDER]
    assert unmatched == [], (
        f"Tor Browser profile roots without a Tor data folder for Tor State: {unmatched}. "
        "Add the Tor data folder to OTHER_TOR_DATA_FOLDERS or the reason to NO_TOR_DATA_FOLDER "
        "in tor_state/_patterns.py."
    )
    # No stale or contradicting entry
    assert set(OTHER_TOR_DATA_FOLDERS) <= set(roots)
    assert set(NO_TOR_DATA_FOLDER) <= set(roots)
    assert not set(OTHER_TOR_DATA_FOLDERS) & set(NO_TOR_DATA_FOLDER)
    assert all(tor_data_root_of(root) is None for root in NO_TOR_DATA_FOLDER)
    assert TOR_DATA_ROOTS == list(dict.fromkeys(filter(None, map(tor_data_root_of, roots))))


def test_tails_is_the_named_exception() -> None:
    """Tails starts tor as a service of its own: Tor Browser's profile root
    ``.tor-browser`` has no Tor data folder of Tor Browser."""
    assert set(NO_TOR_DATA_FOLDER) == {"*/.tor-browser"}
    assert NO_TOR_DATA_FOLDER["*/.tor-browser"].startswith("Tails:")


def test_android_tor_data_folder() -> None:
    """Tor Browser for Android: the folder ``tor`` in the files folder of the app."""
    assert tor_data_root_of("*/org.torproject.torbrowser*/files") == "*/org.torproject.torbrowser*/files/tor"
    assert "*/org.torproject.torbrowser*/files/tor" in TOR_DATA_ROOTS


def test_roots_found_before_are_still_roots() -> None:
    for root in (
        "*/Tor Browser/Browser/TorBrowser/Data/Tor",
        "*/TorBrowser/Browser/TorBrowser/Data/Tor",
        "Users/*/Library/Application Support/TorBrowser-Data/Tor",
        "*/TorBrowser-Data/Tor",
        "home/*/tor-browser*/Browser/TorBrowser/Data/Tor",
    ):
        assert root in TOR_DATA_ROOTS


# ---------------------------------------------------------------------------
# Tor State and the Firefox extractors agree on every bundle
# ---------------------------------------------------------------------------

DATA_ROOT_CASES = [root for root in tor_profile_roots() if tor_data_root_of(root)]


@pytest.mark.parametrize("profile_root", DATA_ROOT_CASES)
def test_tor_state_finds_the_bundle_of_every_tor_profile_root(
    profile_root, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Generated from the Firefox profile roots: where Firefox History finds
    the profile, Tor State finds the Tor files beside it."""
    profile = f"{_example(profile_root)}/profile.default/places.sqlite"
    data = _example(tor_data_root_of(profile_root))
    tor_files = [f"{data}/state", f"{data}/torrc", f"{data}/keys/secret_id_key"]
    manifests = _run(
        {"firefox_history": ["tor"], "tor_state": ["tor"]},
        {path: b"x" * 64 for path in [profile, *tor_files]},
        extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
    )
    assert _found(manifests["firefox_history"]) == {profile}
    assert _found(manifests["tor_state"]) == set(tor_files)


# (data folder of a bundle, True: its profile in Browser and its Tor files in
# Tor are found; False: neither is found). The paths of the issue are first.
BUNDLES = [
    # Missed before #170
    ("Users/alice/Desktop/tb/Browser/TorBrowser/Data", True),
    ("opt/tor-browser/Browser/TorBrowser/Data", True),
    ("media/alice/STICK/tor-browser_en-US/Browser/TorBrowser/Data", True),
    ("Users/alice/Desktop/Tor Browser/Data", True),
    ("Volumes/USB/TorBrowser/Data", True),
    ("home/alice/tor-browser_en-US/Data", True),
    ("Applications/TorBrowser.app/Data", True),
    ("Users/alice/Desktop/TorBrowser_en-US.app/Data", True),
    ("home/alice/.local/share/torbrowser/tbb/x86_64/tor-browser/Browser/TorBrowser/Data", True),
    ("Browser/TorBrowser/Data", True),
    ("Tor Browser/Data", True),
    ("TorBrowser/Data", True),
    # Found before
    ("Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data", True),
    ("Users/alice/Downloads/Tor Browser/Browser/TorBrowser/Data", True),
    ("Users/alice/AppData/Local/Tor Browser/Browser/TorBrowser/Data", True),
    ("Users/alice/Desktop/TorBrowser/Browser/TorBrowser/Data", True),
    ("Applications/Tor Browser.app/Contents/Resources/TorBrowser/Data", True),
    ("Users/alice/Applications/Tor Browser.app/Contents/Resources/TorBrowser/Data", True),
    ("Users/alice/Library/Application Support/TorBrowser-Data", True),
    ("Users/alice/Desktop/Tools/TorBrowser-Data", True),
    ("home/alice/tor-browser_en-US/Browser/TorBrowser/Data", True),
    ("home/alice/.tor-browser/Browser/TorBrowser/Data", True),
    ("home/amnesia/Persistent/Tor Browser/Browser/TorBrowser/Data", True),
    ("Tor Browser/Browser/TorBrowser/Data", True),
    ("TorBrowser-Data", True),
    # Not a data folder of Tor Browser
    ("Users/alice/Desktop/NotTorBrowser/Data", False),
    ("Users/alice/Desktop/TorBrowserBackup/Data", False),
    ("Users/alice/Documents/Data", False),
    ("home/tor/Data", False),
]
# Android: the profile files in "files", the Tor files in "files/tor"
ANDROID = [
    "data/data/org.torproject.torbrowser/files",
    "data/user/0/org.torproject.torbrowser_alpha/files",
]


def _bundle_files() -> list[tuple[str, str, str, bool]]:
    """(name of the bundle, profile file, Tor file, expected) of every bundle."""
    cases = [
        (data, f"{data}/Browser/profile.default/places.sqlite", f"{data}/Tor/state", expected)
        for data, expected in BUNDLES
    ]
    cases += [(files, f"{files}/places.sqlite", f"{files}/tor/state", True) for files in ANDROID]
    return cases


def test_tor_state_and_firefox_agree_on_every_bundle(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Every bundle whose profile Firefox History finds has its Tor files found
    by Tor State, and the other way round (paths as the File List writes
    them, with a leading ``/``)."""
    cases = _bundle_files()
    files = {path: b"x" * 64 for _, profile, tor, _ in cases for path in (profile, tor)}
    manifests = _run(
        {"firefox_history": ["tor"], "tor_state": ["tor"]},
        files, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
    )
    firefox_found = _found(manifests["firefox_history"])
    tor_found = _found(manifests["tor_state"])
    disagree = [name for name, profile, tor, _ in cases if (profile in firefox_found) != (tor in tor_found)]
    assert disagree == [], f"Tor State and the Firefox extractors disagree on: {disagree}"
    wrong = [name for name, profile, tor, expected in cases if (tor in tor_found) != expected]
    assert wrong == []
    tor_entries = manifests["tor_state"]["files"]
    assert {(entry["browser"], entry["profile"]) for entry in tor_entries} == {("tor", "tor_data")}


def test_tor_state_finds_the_bundles_without_a_leading_slash(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """A file list row may have no leading ``/`` (rows of the removed CSV
    import in an older case): a bundle at the top of a volume is found in
    both forms."""
    cases = _bundle_files()
    manifests = _run(
        {"tor_state": ["tor"]},
        {tor: b"x" * 64 for _, _, tor, _ in cases},
        extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        leading_slash=False,
    )
    assert _found(manifests["tor_state"]) == {tor for _, _, tor, expected in cases if expected}


# ---------------------------------------------------------------------------
# What is not Tor data, deeper files, subfolders, two bundles
# ---------------------------------------------------------------------------

BUNDLE = "Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data"

# (path, below a Tor data folder)
PATHS = [
    (f"{BUNDLE}/Tor/state", True),
    ("Browser/TorBrowser/Data/Tor/state", True),
    ("TorBrowser-Data/Tor/torrc", True),
    ("Tor Browser/Data/Tor/torrc", True),
    ("TorBrowser/Data/Tor/geoip", True),
    ("opt/tor-browser/Browser/TorBrowser/Data/Tor/cached-microdescs", True),
    ("data/data/org.torproject.torbrowser/files/tor/state", True),
    # Deeper below the Tor data folder: found, as before
    (f"{BUNDLE}/Tor/sub/sub/state", True),
    # Not a Tor data folder
    ("Users/alice/Desktop/NotTorBrowser/Data/Tor/state", False),
    ("NotTorBrowser/Data/Tor/state", False),
    (f"{BUNDLE}/Torrent/state", False),
    (f"{BUNDLE}/Tor Backup/state", False),
    (f"{BUNDLE}/Browser/profile.default/state", False),
    (f"{BUNDLE}/Tor", False),
    ("Users/alice/Documents/Tor/torrc", False),
    ("home/alice/Data/Tor/state", False),
    ("data/data/org.torproject.torbrowser/files/torrc", False),
    ("data/data/org.torproject.torbrowser/files/mozilla/x.default/state", False),
]


@pytest.mark.parametrize("path,expected", PATHS, ids=[path for path, _ in PATHS])
def test_in_tor_data_folder(path: str, expected: bool) -> None:
    """With and without a leading ``/``; the LIKE patterns find at least the
    paths in a Tor data folder."""
    for form in (path, f"/{path}"):
        assert in_tor_data_folder(form) is expected, form
        if expected:
            assert any(_like(form, pattern) for pattern in get_tor_data_like_patterns()), form


def test_subfolder_right_below_the_tor_data_folder() -> None:
    assert in_tor_data_folder(f"{BUNDLE}/Tor/keys/secret_id_key", "keys")
    assert in_tor_data_folder("/Tor Browser/Data/Tor/pt_state/obfs4_state.json", "pt_state")
    assert in_tor_data_folder("TorBrowser/Data/Tor/keys/secret_onion_key", "keys")
    assert not in_tor_data_folder(f"{BUNDLE}/Tor/sub/keys/secret_id_key", "keys")
    assert not in_tor_data_folder(f"{BUNDLE}/Tor/keysX/secret_id_key", "keys")
    assert not in_tor_data_folder("NotTorBrowser/Data/Tor/keys/secret_id_key", "keys")


def test_tor_state_leaves_out_what_is_not_tor_data(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    found = [
        f"{BUNDLE}/Tor/state",
        f"{BUNDLE}/Tor/sub/sub/state",
        f"{BUNDLE}/Tor/keys/secret_id_key",
        "Users/alice/Desktop/Tor Browser/Data/Tor/pt_state/obfs4_state.json",
        "Volumes/USB/TorBrowser/Data/Tor/keys/secret_onion_key",
    ]
    not_found = [
        "Users/alice/Desktop/NotTorBrowser/Data/Tor/state",
        f"{BUNDLE}/Torrent/state",
        f"{BUNDLE}/Tor Backup/state",
        f"{BUNDLE}/Tor Backup/keys/secret_id_key",
        "Users/alice/Desktop/NotTorBrowser/Data/Tor/keys/secret_id_key",
        "home/alice/Data/Tor/torrc",
    ]
    manifests = _run(
        {"tor_state": ["tor"]},
        {path: b"x" * 64 for path in found + not_found},
        extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
    )
    assert _found(manifests["tor_state"]) == set(found)


def test_two_bundles_on_one_partition_are_copied_apart(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    files = {
        "Users/alice/Desktop/tb/Browser/TorBrowser/Data/Tor/state": b"first bundle",
        "opt/tor-browser/Browser/TorBrowser/Data/Tor/state": b"second bundle",
        "Users/alice/Desktop/Tor Browser/Data/Tor/state": b"third bundle",
    }
    manifests = _run(
        {"tor_state": ["tor"]},
        files, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
    )
    entries = manifests["tor_state"]["files"]
    assert len(entries) == 3
    assert len({entry["extracted_path"] for entry in entries}) == 3
    output_dir = tmp_path / "output_tor_state"
    for entry in entries:
        copy = output_dir / entry["extracted_path"]
        assert copy.read_bytes() == files[entry["logical_path"].lstrip("/")]


@pytest.mark.parametrize(
    "path",
    [
        "home/u/tor-browser\nx/Data/Tor/state",
        "home/u/tor-browser_en/a\nb/Data/Tor/state",
        "data/data/org.torproject.torbrowser\n/files/tor/state",
    ],
)
def test_line_break_in_the_part_of_a_star(path: str) -> None:
    """A ``*`` stands for any text, a line break too, as ``%`` in the LIKE
    pattern: Tor State takes what the LIKE step and the Firefox extractors take."""
    assert in_tor_data_folder(path)
    assert in_tor_data_folder(f"/{path}")
    assert any(_like(path, pattern) for pattern in get_tor_data_like_patterns())


@pytest.mark.parametrize("path", ["foo\nTorBrowser/Data/Tor/state", f"{BUNDLE}/Torrent/state"])
def test_line_break_does_not_start_a_root(path: str) -> None:
    assert not in_tor_data_folder(path)
    assert not in_tor_data_folder(f"/{path}")


@pytest.mark.parametrize(
    "path",
    [
        "/x/TORBROWSER/DATA/TOR/state",
        "x/torbrowser/data/tor/state",
        "/Volumes/USB/TORBROWSER-DATA/TOR/torrc",
        "/data/data/ORG.TORPROJECT.TORBROWSER/FILES/TOR/state",
    ],
)
def test_case_of_ascii_letters_is_ignored(path: str) -> None:
    assert in_tor_data_folder(path)


def test_case_of_subfolder_is_ignored() -> None:
    assert in_tor_data_folder("/x/TorBrowser/Data/Tor/KEYS/secret_id_key", "keys")


def test_tails_profile_gives_no_tor_state_files(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """The Tails profile root has no Tor data folder: Tor State finds nothing
    there and ends without an error."""
    folder = "home/amnesia/.tor-browser/profile.default"
    manifests = _run(
        {"tor_state": ["tor"]},
        {f"{folder}/{name}": b"x" * 64 for name in ("places.sqlite", "prefs.js", "state", "torrc")},
        extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
    )
    manifest = manifests["tor_state"]
    assert manifest["files"] == []
    assert manifest["status"] == "skipped"


@pytest.mark.parametrize("subdir", [None, "keys"])
def test_long_path_is_answered_in_time(subdir) -> None:
    """A long path is answered in time."""
    count = 20000 // len("/home/tor-browser") + 1
    path = "/home" * count + "/tor-browser" * count + "/XTorBrowser-Data/Tor/state"
    assert len(path) >= 20000
    start = time.perf_counter()
    assert not in_tor_data_folder(path, subdir)
    assert time.perf_counter() - start < 1.0
