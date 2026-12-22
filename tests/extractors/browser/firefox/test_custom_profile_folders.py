"""Profiles that ``profiles.ini`` places outside the default folders (#6).

Every Firefox extractor searched only below the profile roots, so the history,
the cookies and the rest of a profile in another folder were never extracted,
without a word. Each now reads the ``profiles.ini`` files of the evidence
first and searches the folders they name.
"""
from __future__ import annotations

import json
import tracemalloc
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors.browser.firefox import _profile_search
from extractors.browser.firefox._patterns import get_all_browsers, get_profile_root_like_patterns
from extractors.browser.firefox._profile_search import (
    STATE_CUSTOM,
    STATE_DEFAULT,
    STATE_DELETED,
    STATE_NOT_FOUND,
    STATE_UNRESOLVED,
    ProfileSearch,
    find_profiles,
    load_profiles,
    read_profiles_ini_files,
    resolve_profiles,
)
from extractors.browser.firefox._profiles_ini import MAX_INI_BYTES, parse_ini
from tests.fixtures.file_list_discovery import finished_statuses, mock_callbacks
from tests.fixtures.firefox_evidence import ROAMING, FirefoxEvidence, ini_text
from tests.fixtures.firefox_extractor_runs import EXTRACTOR_FILES

BROWSERS = get_all_browsers()


class Evidence(FirefoxEvidence):
    """With the profile search over it."""

    def load(self) -> ProfileSearch:
        return load_profiles(self.fs, self.conn, self.evidence_id, BROWSERS)

    def resolve(self):
        """Every profile, also those in the default folders: (state, folder, partition)."""
        notes: list = []
        ini_files = read_profiles_ini_files(self.fs, self.conn, self.evidence_id, BROWSERS, notes, [])
        assert notes == []
        folders = resolve_profiles(self.conn, self.evidence_id, BROWSERS, ini_files, notes)
        assert notes == []
        return [(item.state, item.folder, item.partition) for item in folders]


@pytest.fixture
def evidence(evidence_db, case_context, tmp_path, monkeypatch):
    return Evidence(evidence_db, case_context.evidence_id, tmp_path, monkeypatch)


# ---------------------------------------------------------------------------
# The INI rules of Firefox
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("content, sections", [
    (b"[A]\nKey=1\nkey=2\n", {"A": {"Key": "1", "key": "2"}}),
    (b"[A]\r\nKey=1\r\n\r\n[A]\r\nOther=x=y\r\nKey=3\r\n", {"A": {"Key": "3", "Other": "x=y"}}),
    (b"# c\n; c\n[A]\n  \tKey= 1 \n #no=comment\n", {"A": {"Key": " 1 ", "#no": "comment"}}),
    (b"\xef\xbb\xbf[A]\nK=\xc3\xa4\n", {"A": {"K": "\u00e4"}}),
    ("\ufeff[A]\nK=\u00e4\n".encode("utf-16-le"), {"A": {"K": "\u00e4"}}),
    (b"K=0\n[A\nK=1\n[B] x\nK=2\n[C]  \nK=3\n", {"C": {"K": "3"}}),
    (b"[A]\nK=\nnothing\n=x\n", {"A": {"K": ""}}),
    (b"[A]\nK=1\x00\nL=2\n", {"A": {"K": "1"}}),
    (b"", {}),
])
def test_ini_is_read_as_firefox_reads_it(content, sections):
    assert parse_ini(content).sections == sections


def test_ignored_lines_have_their_number():
    ini = parse_ini(b"[A]\r\nK=1\r\n\r\nlost\r\n[B\r\nK=2\r\n")
    assert ini.ignored == [(4, "lost"), (5, "[B"), (6, "K=2")]


# ---------------------------------------------------------------------------
# Every extractor
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_every_extractor_reads_a_profile_in_another_folder(
    name, evidence, extractor_registry, case_context, tmp_path,
):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("D:\\Work\\ff"))
    # No file name of a folder beside the profile, or of another program
    # below it, is taken; and not the same folder on the other partition
    file_name = EXTRACTOR_FILES[name]
    evidence.add(f"Work/ff/{file_name}", partition=2)
    if file_name != "prefs.js":
        evidence.add("Work/ff/prefs.js", partition=2)
    evidence.add(f"Work/ff2/{file_name}", partition=2)
    evidence.add(f"Work/ff/other program/{file_name}", partition=2)
    evidence.add(f"Work/ff/{file_name}", partition=1)

    output_dir = tmp_path / "output"
    ok = extractor_registry.get(name).run_extraction(evidence.fs, output_dir, {
        "evidence_conn": evidence.conn,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    }, mock_callbacks())

    assert ok
    manifest = json.loads((output_dir / "manifest.json").read_text())
    entries = manifest.get("files") or manifest.get("storage_locations")
    found = {
        (entry["browser"], entry["profile"], entry["logical_path"], entry["partition_index"])
        for entry in entries if entry["logical_path"].endswith("/" + file_name)
    }
    markers_on_1 = file_name in ("places.sqlite", "cookies.sqlite", "compatibility.ini", "permissions.sqlite",
                                 "formhistory.sqlite", "favicons.sqlite", "prefs.js", "sessionstore.jsonlz4")
    # A file that marks a profile makes the folder on partition 1 one too: the
    # path in profiles.ini does not say which partition D: is
    partitions = (1, 2) if markers_on_1 else (2,)
    assert found == {("firefox", "ff", f"/Work/ff/{file_name}", partition) for partition in partitions}
    assert [(item["folder"], item["partition_index"], item["profiles_ini"]) for item in manifest["custom_profiles"]
            ] == [("Work/ff", partition, f"/{ROAMING}/profiles.ini") for partition in partitions]
    assert manifest["status"] in ("ok", "partial")


def test_storage_of_a_profile_in_another_folder(evidence, extractor_registry, case_context, tmp_path):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("D:\\ff"))
    evidence.add("ff/prefs.js")
    evidence.add("ff/storage/default/https+++a.example/ls/data.sqlite")
    evidence.add("ff/storage/default/https+++a.example/idb/1.sqlite")
    extractor_registry.get("firefox_browser_storage").run_extraction(evidence.fs, tmp_path / "output", {
        "evidence_conn": evidence.conn, "evidence_id": case_context.evidence_id, "evidence_label": "x",
    }, mock_callbacks())
    manifest = json.loads((tmp_path / "output" / "manifest.json").read_text())
    assert sorted(item["logical_path"].rsplit("/", 2)[1] for item in manifest["storage_locations"]) == ["idb", "ls"]
    assert {item["profile"] for item in manifest["storage_locations"]} == {"ff"}


# ---------------------------------------------------------------------------
# Where a path of profiles.ini leads
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("ini, path, relative, listed, expected", [
    # Windows: the drive has no partition; the case of a path does not count
    (ROAMING, "D:\\Work\\ff", False, "Work/ff", (STATE_CUSTOM, "Work/ff")),
    (ROAMING, "d:/work/FF/", False, "Work/ff", (STATE_CUSTOM, "Work/ff")),
    (ROAMING, f"C:\\{ROAMING}\\Profiles\\a.b".replace("/", "\\"), False, f"{ROAMING}/Profiles/a.b",
     (STATE_DEFAULT, f"{ROAMING}/Profiles/a.b")),
    # Relative: from the folder of profiles.ini
    (ROAMING, "Profiles/a.b", True, f"{ROAMING}/Profiles/a.b", (STATE_DEFAULT, f"{ROAMING}/Profiles/a.b")),
    (ROAMING, "beside", True, f"{ROAMING}/beside", (STATE_CUSTOM, f"{ROAMING}/beside")),
    (ROAMING, "../../ff", True, "Users/alice/AppData/Roaming/ff", (STATE_CUSTOM, "Users/alice/AppData/Roaming/ff")),
    (ROAMING, "../../../../../../../x", True, "x", (STATE_UNRESOLVED, None)),
    # Linux: the whole path, or below a mount point
    ("home/bob/.mozilla/firefox", "/home/bob/ff", False, "home/bob/ff", (STATE_CUSTOM, "home/bob/ff")),
    ("home/bob/.mozilla/firefox", "/home/bob/ff", False, "bob/ff", (STATE_CUSTOM, "bob/ff")),
    ("Users/eve/Library/Application Support/Firefox", "/Users/eve/FF", False, "Users/eve/ff",
     (STATE_CUSTOM, "Users/eve/ff")),
    # Not in the evidence, or no folder at all
    (ROAMING, "D:\\gone", False, "other", (STATE_NOT_FOUND, None)),
    (ROAMING, "Profiles/gone", True, "other", (STATE_NOT_FOUND, f"{ROAMING}/Profiles/gone")),
    (ROAMING, "\\\\server\\share\\ff", False, "share/ff", (STATE_UNRESOLVED, None)),
    (ROAMING, "D:\\", False, "other", (STATE_UNRESOLVED, None)),
    ("home/bob/.mozilla/firefox", "/", False, "other", (STATE_UNRESOLVED, None)),
    (ROAMING, "AAAAAAFuAAIAAQ==", False, "other", (STATE_UNRESOLVED, None)),
])
@pytest.mark.parametrize("slash", [True, False])
def test_folder_of_a_profile(evidence, ini, path, relative, listed, expected, slash):
    evidence.add(f"{ini}/profiles.ini", ini_text(path, relative=relative), slash=slash)
    evidence.add(f"{listed}/prefs.js", slash=slash)
    partition = 1 if expected[1] else None
    assert evidence.resolve() == [(*expected, partition)]


def test_exact_spelling_counts_on_linux(evidence):
    evidence.add("home/bob/.mozilla/firefox/profiles.ini", ini_text("/data/ff"))
    evidence.add("data/ff/prefs.js")
    evidence.add("data/FF/prefs.js")
    assert evidence.resolve() == [(STATE_CUSTOM, "data/ff", 1)]


def test_relative_path_stays_on_its_partition(evidence):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("beside", relative=True))
    evidence.add(f"{ROAMING}/beside/prefs.js")
    evidence.add(f"{ROAMING}/beside/prefs.js", partition=2)
    assert evidence.resolve() == [(STATE_CUSTOM, f"{ROAMING}/beside", 1)]


def test_deleted_profile_is_named_and_not_searched(evidence):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("D:\\ff"))
    evidence.add("ff/prefs.js")
    evidence.conn.execute("UPDATE file_list SET deleted = 1 WHERE file_path = '/ff/prefs.js'")
    assert evidence.resolve() == [(STATE_DELETED, "ff", 1)]
    search = evidence.load()
    assert search.custom_folders == []
    assert search.like_patterns() == get_profile_root_like_patterns(BROWSERS)
    # Firefox Cache reads deleted files and labels them
    assert search.custom_labels("/ff/cache2/entries/AB", 1) == ("firefox", "ff")


# ---------------------------------------------------------------------------
# Whose profiles.ini it is, and the labels
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("ini, folder, browser", [
    (ROAMING, "Work/ff", "firefox"),
    (ROAMING, "Work/x.default-esr", "firefox_esr"),
    ("home/bob/.mozilla/firefox", "data/ab.dev-edition-default", "firefox_developer"),
    ("home/bob/.librewolf", "data/lw", "librewolf"),
    ("Users/a/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser", "data/tb", "tor"),
])
def test_browser_is_that_of_the_profiles_ini(evidence, ini, folder, browser):
    evidence.add(f"{ini}/profiles.ini", ini_text(f"/{folder}"))
    evidence.add(f"{folder}/prefs.js")
    search = evidence.load()
    path = f"/{folder}/places.sqlite"
    assert (search.browser_of(path, 1), search.profile_of(path, 1)) == (browser, folder.rsplit("/", 1)[-1])
    # Only on its partition; anywhere else the path decides
    assert search.custom_labels(path, 2) is None


@pytest.mark.parametrize("folder", [
    "Users/alice/AppData/Roaming/Thunderbird",
    "Users/alice/AppData/Roaming/Mozilla/SeaMonkey",
    "Users/alice/Documents",
])
def test_profiles_ini_of_another_program_is_not_read(evidence, folder):
    evidence.add(f"{folder}/profiles.ini", ini_text("D:\\mail"))
    evidence.add("mail/prefs.js")
    assert evidence.load().folders == []


def test_default_folders_are_searched_as_before(evidence):
    """The usual case: one more query for profiles.ini, the same search."""
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("Profiles/a.b", relative=True))
    evidence.add(f"{ROAMING}/Profiles/a.b/prefs.js")
    search = evidence.load()
    assert search.folders == []
    assert search.like_patterns() == get_profile_root_like_patterns(BROWSERS)


def test_profile_in_a_home_folder_keeps_to_its_own_places(evidence):
    evidence.add("home/bob/.mozilla/firefox/profiles.ini", ini_text("/home/bob"))
    evidence.add("home/bob/prefs.js")
    search = evidence.load()
    paths = {
        "home/bob/places.sqlite": True,
        "home/bob/bookmarkbackups/a.jsonlz4": True,
        "home/bob/.config/other/places.sqlite": False,
        "home/bobby/places.sqlite": False,
    }
    for path, taken in paths.items():
        assert (search.custom_labels(path, 1) is not None) is taken, path
    # A default profile below it keeps its own labels
    assert search.profile_of("/home/bob/.mozilla/firefox/x.default/places.sqlite", 1) == "x.default"


# ---------------------------------------------------------------------------
# A profiles.ini that cannot be read
# ---------------------------------------------------------------------------

def test_unreadable_profiles_ini_makes_the_run_partial(evidence):
    evidence.add(f"{ROAMING}/profiles.ini", b"[Profile0]\n" + b"x" * MAX_INI_BYTES)
    evidence.add("home/bob/.mozilla/firefox/profiles.ini", ini_text("/ff"))
    evidence.add("ff/prefs.js")
    manifest = {"status": "ok", "notes": []}
    search = find_profiles(evidence.fs, evidence.conn, evidence.evidence_id, BROWSERS, mock_callbacks(), manifest)
    assert manifest["status"] == "partial"
    assert len(manifest["notes"]) == 1 and f"/{ROAMING}/profiles.ini" in manifest["notes"][0]
    # The other one is read all the same
    assert [item.folder for item in search.custom_folders] == ["ff"]


@pytest.mark.parametrize("name", EXTRACTOR_FILES)
def test_nothing_found_with_an_unread_profiles_ini_is_not_skipped(
    name, evidence, extractor_registry, case_context, tmp_path, monkeypatch,
):
    """No files and an unread profiles.ini: the evidence may have them. The
    statistics say so too, once (#249)."""
    collector = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", collector)
    evidence.add(f"{ROAMING}/profiles.ini", b"x" * (MAX_INI_BYTES + 1))
    extractor_registry.get(name).run_extraction(evidence.fs, tmp_path / "output", {
        "evidence_conn": evidence.conn, "evidence_id": case_context.evidence_id, "evidence_label": "x",
    }, mock_callbacks())
    manifest = json.loads((tmp_path / "output" / "manifest.json").read_text())
    assert manifest["status"] == "partial"
    assert finished_statuses(collector) == ["partial"]


def test_path_with_like_wildcards_is_searched_as_written(evidence):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("D:\\100%_a"))
    evidence.add("100%_a/prefs.js")
    evidence.add("100x_a/prefs.js")
    search = evidence.load()
    assert [item.folder for item in search.custom_folders] == ["100%_a"]
    assert "%100\\%\\_a/%" in search.like_patterns()


# ---------------------------------------------------------------------------
# Several folders for one path
# ---------------------------------------------------------------------------

LINUX_INI = "home/bob/.mozilla/firefox/profiles.ini"


def _delete(evidence, path: str) -> None:
    evidence.conn.execute("UPDATE file_list SET deleted = 1 WHERE file_path = ?", (path,))


@pytest.mark.parametrize("deleted", [True, False])
def test_an_old_copy_does_not_hide_the_profile_below_a_mount_point(evidence, deleted):
    """/home was moved to a partition of its own: the old folder is still on
    the first one, deleted or below the mount point."""
    evidence.add(LINUX_INI, ini_text("/home/bob/ff"))
    evidence.add("home/bob/ff/prefs.js")
    evidence.add("bob/ff/prefs.js", partition=2)
    if deleted:
        _delete(evidence, "/home/bob/ff/prefs.js")
    expected = [(STATE_CUSTOM, "bob/ff", 2)]
    if not deleted:
        expected.insert(0, (STATE_CUSTOM, "home/bob/ff", 1))
    assert evidence.resolve() == expected


def test_deleted_folder_of_another_spelling_does_not_hide_the_live_one(evidence):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("D:\\FF"))
    evidence.add("FF/prefs.js")
    evidence.add("ff/prefs.js")
    _delete(evidence, "/FF/prefs.js")
    assert evidence.resolve() == [(STATE_CUSTOM, "ff", 1)]


def test_two_profiles_that_differ_in_case_only(evidence):
    evidence.add(LINUX_INI, ini_text("Work", "work", relative=True))
    evidence.add("home/bob/.mozilla/firefox/Work/prefs.js")
    evidence.add("home/bob/.mozilla/firefox/work/prefs.js")
    assert [folder.rsplit("/", 1)[-1] for _, folder, _ in evidence.resolve()] == ["Work", "work"]


@pytest.mark.parametrize("folder", ["Profiles/a.b/old", "Profiles/a.b"])
def test_copy_of_a_profiles_ini_in_a_profile_is_not_read(evidence, folder):
    evidence.add(f"{ROAMING}/Profiles/a.b/prefs.js")
    evidence.add(f"{ROAMING}/{folder}/profiles.ini", ini_text("D:\\ff"))
    evidence.add("ff/prefs.js")
    callbacks = mock_callbacks()
    search = find_profiles(evidence.fs, evidence.conn, evidence.evidence_id, BROWSERS, callbacks,
                           {"status": "ok", "notes": []})
    assert search.folders == []
    (line,) = [call.args[0] for call in callbacks.on_log.call_args_list]
    assert f"/{ROAMING}/{folder}/profiles.ini (partition 1)" in line


# Where the browsers have their profiles.ini
INI_FOLDERS = [
    (ROAMING, "firefox"),
    ("Users/a/Library/Application Support/Firefox", "firefox"),
    ("home/b/.mozilla/firefox", "firefox"),
    ("home/b/.config/mozilla/firefox", "firefox"),
    ("home/b/snap/firefox/common/.mozilla/firefox", "firefox"),
    ("home/b/.var/app/org.mozilla.firefox/config/mozilla/firefox", "firefox"),
    ("data/data/org.mozilla.firefox/files/mozilla", "firefox"),
    ("data/data/org.mozilla.fenix/files/mozilla", "firefox"),
    ("Users/a/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser", "tor"),
    ("home/b/.tor-browser", "tor"),
    ("home/b/.tor-browser/Browser/TorBrowser/Data/Browser", "tor"),
    ("Users/a/Library/Application Support/TorBrowser-Data/Browser", "tor"),
    ("data/data/org.torproject.torbrowser/files/mozilla", "tor"),
    ("Users/a/AppData/Roaming/Waterfox", "waterfox"),
    ("home/b/.waterfox", "waterfox"),
    ("Users/a/AppData/Roaming/librewolf", "librewolf"),
    ("home/b/.librewolf", "librewolf"),
    ("home/b/.config/librewolf/librewolf", "librewolf"),
    ("home/b/.var/app/io.gitlab.librewolf-community/config/librewolf/librewolf", "librewolf"),
    ("home/b/.floorp", "floorp"),
    ("home/b/.mullvad/mullvadbrowser", "mullvad"),
    ("home/b/.moonchild productions/pale moon", "pale_moon"),
    ("home/b/.mozilla/icecat", "icecat"),
    ("data/data/org.gnu.icecat/files/mozilla", "icecat"),
    ("home/b/.config/zen", "zen"),
]


@pytest.mark.parametrize("folder, browser", INI_FOLDERS)
def test_profiles_ini_of_every_layout_is_read(evidence, folder, browser):
    """Some lie in a folder below a profile root, which is no copy (found in
    review: a check by the root alone refused them)."""
    evidence.add(f"{folder}/profiles.ini", ini_text("/data/ff"))
    evidence.add(f"{folder}/ab.default/prefs.js")
    evidence.add("data/ff/prefs.js")
    if folder.endswith("files/mozilla"):
        # Android has a file of the profile in the root itself
        evidence.add(f"{folder.rpartition('/')[0]}/places.sqlite")
    (found,) = evidence.load().custom_folders
    assert (found.folder, found.browser) == ("data/ff", browser)


# ---------------------------------------------------------------------------
# Profiles that cannot be searched
# ---------------------------------------------------------------------------

def test_profiles_that_are_not_searched_are_named_in_every_run(evidence):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("\\\\srv\\share\\ff", "D:\\gone", "D:\\del", "D:\\here"))
    evidence.add("del/prefs.js")
    evidence.add("here/prefs.js")
    _delete(evidence, "/del/prefs.js")
    manifest, callbacks = {"status": "ok", "notes": []}, mock_callbacks()
    find_profiles(evidence.fs, evidence.conn, evidence.evidence_id, BROWSERS, callbacks, manifest)
    assert manifest["status"] == "ok"
    assert [(item["state"], item["path"]) for item in manifest["custom_profiles"]] == [
        (STATE_CUSTOM, "D:\\here"), (STATE_UNRESOLVED, "\\\\srv\\share\\ff"),
        (STATE_NOT_FOUND, "D:\\gone"), (STATE_DELETED, "D:\\del"),
    ]
    logged = [(call.args[0], call.args[1]) for call in callbacks.on_log.call_args_list]
    assert [level for _, level in logged] == ["info", "warning", "warning", "warning"]
    assert "the path is on a network share" in logged[1][0]


# ---------------------------------------------------------------------------
# Limits: the text of profiles.ini and the folders come from the evidence
# ---------------------------------------------------------------------------

def test_more_places_than_the_limit_are_reported(evidence, monkeypatch):
    monkeypatch.setattr(_profile_search, "MAX_PLACES_PER_INI", 3)
    evidence.add(f"{ROAMING}/profiles.ini", ini_text(*(f"D:\\p{number}" for number in range(5))))
    for number in range(5):
        evidence.add(f"p{number}/prefs.js")
    manifest = {"status": "ok", "notes": []}
    search = find_profiles(evidence.fs, evidence.conn, evidence.evidence_id, BROWSERS, mock_callbacks(), manifest)
    assert [item.folder for item in search.custom_folders] == ["p0", "p1", "p2"]
    assert manifest["status"] == "partial"
    assert "more than 3 profile folders" in manifest["notes"][0]


def test_many_spellings_of_one_folder_count_as_places(evidence, monkeypatch):
    monkeypatch.setattr(_profile_search, "MAX_PLACES_PER_INI", 3)
    evidence.add(f"{ROAMING}/profiles.ini", ini_text("D:\\abc"))
    for name in ("ABC", "Abc", "aBc", "abC", "ABc"):
        evidence.add(f"{name}/prefs.js")
    search = evidence.load()
    assert len(search.custom_folders) == 3
    assert len(search.notes) == 1


def test_more_folders_than_patterns_are_all_found(evidence, monkeypatch, extractor_registry, case_context, tmp_path):
    """The search goes by file name alone then, and gives the same files."""
    evidence.add(f"{ROAMING}/profiles.ini", ini_text(*(f"D:\\p{number}" for number in range(3))))
    for number in range(3):
        evidence.add(f"p{number}/cookies.sqlite")
        evidence.add(f"p{number}/webappsstore.sqlite")
    evidence.add("other/cookies.sqlite")
    evidence.add("other/webappsstore.sqlite")
    monkeypatch.setattr(_profile_search, "_MAX_FOLDER_PATTERNS", 2)
    for name, key in (("firefox_cookies", "files"), ("firefox_browser_storage", "storage_locations")):
        extractor_registry.get(name).run_extraction(evidence.fs, tmp_path / name, {
            "evidence_conn": evidence.conn, "evidence_id": case_context.evidence_id, "evidence_label": "x",
        }, mock_callbacks())
        manifest = json.loads((tmp_path / name / "manifest.json").read_text())
        assert sorted(entry["profile"] for entry in manifest[key]) == ["p0", "p1", "p2"]


def test_the_note_about_too_many_places_is_there_once(evidence, monkeypatch):
    monkeypatch.setattr(_profile_search, "MAX_PLACES_PER_INI", 3)
    evidence.add(f"{ROAMING}/profiles.ini", ini_text(*["D:\\abc"] * 5))
    evidence.add("Abc/prefs.js")
    evidence.add("aBc/prefs.js")
    assert len(evidence.load().notes) == 1


def test_many_profiles_ini_have_a_limit_together(evidence, monkeypatch):
    """1,000 files that name one folder of 1,000 spellings gave a million places."""
    monkeypatch.setattr(_profile_search, "MAX_PLACES", 4)
    for number in range(5):
        evidence.add(f"Users/u{number}/AppData/Roaming/Mozilla/Firefox/profiles.ini", ini_text("D:\\abc"))
    evidence.add("Abc/prefs.js")
    evidence.add("aBc/prefs.js")
    search = evidence.load()
    assert len(search.custom_folders) == 4
    (note,) = search.notes
    assert "more than 4 profile folders; those of /Users/u2/" in note


def test_folders_that_are_not_there_are_not_kept():
    """A profiles.ini can name any number of them (670 MB for 10 files)."""
    folders = _profile_search._ListedFolders()
    folders.add(1, "Abc", True)
    assert folders.find("x/y", None) == [] and folders.find("abc", None) == [(1, "Abc")]
    assert list(folders._found) == [b"abc"]


def test_only_ascii_letters_are_equal_in_both_cases():
    folders = _profile_search._ListedFolders()
    folders.add(1, "B\u00fcro/\udce9", True)
    assert folders.find("b\u00fcRO/\udce9", None) == [(1, "B\u00fcro/\udce9")]
    assert folders.find("b\u00dcro/\udce9", None) == []


def test_a_folder_is_looked_up_once_for_all_sections(evidence, monkeypatch):
    evidence.add(f"{ROAMING}/profiles.ini", ini_text(*["D:\\abc"] * 50))
    evidence.add("Abc/prefs.js")
    evidence.add("aBc/prefs.js")
    _delete(evidence, "/aBc/prefs.js")
    looked_up = []
    counting = _profile_search._ListedFolders._counting
    monkeypatch.setattr(_profile_search._ListedFolders, "_counting",
                        lambda self, lower: looked_up.append(lower in self._found) or counting(self, lower))
    assert [item.folder for item in evidence.load().custom_folders] == ["Abc"] * 50
    assert looked_up == [False] + [True] * 49


def test_section_with_an_endless_number_is_no_profile():
    ini = parse_ini(b"[Profile" + b"1" * 5000 + b"]\nPath=a\n[Profile12]\nPath=b\n")
    assert [name for name, _ in _profile_search.profile_sections(ini)] == ["Profile12"]


def test_file_far_below_a_custom_profile(evidence):
    """The deepest profile that is searched has 128 folders."""
    deep = "/".join(["d"] * 128)
    evidence.add(LINUX_INI, ini_text(f"/{deep}"))
    evidence.add(f"{deep}/prefs.js")
    search = evidence.load()
    assert [item.folder for item in search.custom_folders] == [deep]
    assert search.custom_labels(f"{deep}/places.sqlite", 1) == ("firefox", "d")
    assert search.custom_labels(f"{deep}/storage/{'x/' * 3000}a.sqlite", 1) == ("firefox", "d")
    assert search.custom_labels(f"{deep}/other/places.sqlite", 1) is None
    assert search.custom_labels("d/places.sqlite", 1) is None


def test_deep_paths_take_little_time_and_memory(evidence):
    deep = "/a" * 2047
    evidence.add(LINUX_INI, ini_text(*[deep] * 200))
    evidence.add("a/prefs.js")
    tracemalloc.start()
    try:
        search = evidence.load()
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert {item.state for item in search.folders} == {STATE_UNRESOLVED}
    assert {item.note for item in search.folders} == {"the path has too many folders"}
    assert peak < 50_000_000
