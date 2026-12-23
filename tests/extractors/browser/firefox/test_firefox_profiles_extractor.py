"""Firefox Profiles: profiles.ini, installs.ini, compatibility.ini (#6) and containers.json (#4)."""
from __future__ import annotations

import json

import pytest

from core.database import get_firefox_containers, get_firefox_installs, get_firefox_profiles
from extractors._shared.unread_parts import UnreadParts
from extractors.browser.firefox._profiles_ini import MAX_INI_BYTES
from extractors.browser.firefox.profiles._parsers import (
    Problem,
    parse_compatibility_ini,
    parse_containers_json,
    parse_installs_ini,
    parse_profiles_ini,
)
from extractors.browser.firefox.profiles.extractor import FirefoxProfilesExtractor
from tests.fixtures.file_list_discovery import mock_callbacks
from tests.fixtures.firefox_evidence import ROAMING, FirefoxEvidence, ini_text

PROFILE = f"{ROAMING}/Profiles/ab12.default-release"

PROFILES_INI = b"""[Install308046B0AF4A39CB]
Default=Profiles/ab12.default-release
Locked=1

[Profile1]
Name=default
IsRelative=1
Path=Profiles/cd34.default
Default=1

[Profile0]
Name=default-release
IsRelative=1
Path=Profiles/ab12.default-release
StoreID=0a1b2c3d
ShowSelector=1

[General]
StartWithLastProfile=1
Version=2
"""
COMPATIBILITY_INI = b"""[Compatibility]
LastVersion=133.0.3_20241209150345/20241209150345
LastOSABI=WINNT_x86_64-msvc
LastPlatformDir=C:\\Program Files\\Mozilla Firefox
LastAppDir=C:\\Program Files\\Mozilla Firefox\\browser
"""


def containers_json(*identities, **keys) -> bytes:
    return json.dumps({"version": 5, "lastUserContextId": 9, "identities": list(identities), **keys}).encode()


# ---------------------------------------------------------------------------
# Parsers
# ---------------------------------------------------------------------------

def test_profiles_ini():
    content = parse_profiles_ini(PROFILES_INI)
    assert content.start_with_last == 1
    assert content.problems == []
    assert [(item.install_hash, item.default_path, item.is_locked) for item in content.installs] == [
        ("308046B0AF4A39CB", "Profiles/ab12.default-release", 1),
    ]
    old, new = content.profiles
    assert (old.section, old.name, old.path, old.is_relative, old.is_default) == (
        "Profile1", "default", "Profiles/cd34.default", 1, 1)
    assert (new.section, new.is_default, new.store_id, new.show_selector) == ("Profile0", None, "0a1b2c3d", 1)


def test_section_behind_a_gap_is_kept_and_marked():
    content = parse_profiles_ini(b"[Profile0]\nPath=a\n[Profile2]\nPath=c\n")
    assert [(item.section, item.behind_gap) for item in content.profiles] == [("Profile0", False), ("Profile2", True)]


def unread_parts() -> UnreadParts:
    return UnreadParts("Firefox Profiles", "/file", "copy")


def test_unknown_parts_of_profiles_ini_are_named():
    unread = unread_parts()
    content = parse_profiles_ini(
        b"[Profile0]\nPath=a\nNew=1\n[Other]\nx=1\n[BackgroundTasksProfiles]\nx=y\nlost\n", unread=unread,
    )
    assert unread.note == "lines of the file: 1 line(s) not read, the first: line 8: lost"
    assert Problem("unknown_key", "New", "section ProfileN") in content.problems
    assert Problem("unknown_key", "[Other]", "section") in content.problems
    assert [item.item for item in content.problems if item.kind == "ignored_lines"] == ["1 line(s)"]
    assert len(content.problems) == 3


@pytest.mark.parametrize("value, flag", [("1", 1), ("0", 0), ("2", 1), ("", 1)])
def test_start_with_last_profile_is_true_unless_0(value, flag):
    assert parse_profiles_ini(f"[General]\nStartWithLastProfile={value}\n".encode()).start_with_last == flag


def test_installs_ini():
    content = parse_installs_ini(b"[AAAA]\nDefault=Profiles/a\nLocked=1\n[BBBB]\nDefault=Profiles/b\n")
    assert [(item.install_hash, item.default_path, item.is_locked) for item in content.installs] == [
        ("AAAA", "Profiles/a", 1), ("BBBB", "Profiles/b", None)]


@pytest.mark.parametrize("last, expected", [
    ("133.0.3_20241209150345/20241208000000", ("133.0.3", "20241209150345", "20241208000000")),
    ("52.9.0_/", ("52.9.0", None, None)),
    ("something else", ("something else", None, None)),
])
def test_version_of_compatibility_ini(last, expected):
    content = parse_compatibility_ini(f"[Compatibility]\nLastVersion={last}\nEncryptedDatabases=1\n".encode())
    assert (content.last_version, content.app_build_id, content.platform_build_id) == expected
    assert content.encrypted_databases == 1


def test_containers_of_every_version():
    old = {"userContextId": 1, "public": True, "icon": "fingerprint", "color": "blue",
           "l10nID": "userContextPersonal.label", "accessKey": "userContextPersonal.accesskey", "telemetryId": 1}
    renamed = {"userContextId": 7, "public": True, "icon": "circle", "color": "red", "name": "Büro \ud83d"}
    content = parse_containers_json(containers_json(
        old, renamed,
        version=9,
        siteAssociations={"a.example": {"userContextId": 7, "includeSubdomains": True}, "b.example": 7},
    ))
    first, second = content.containers
    assert first == {
        "user_context_id": 1, "file_version": 9, "last_user_context_id": 9, "is_public": 1, "icon": "fingerprint",
        "color": "blue", "l10n_id": "userContextPersonal.label", "access_key": "userContextPersonal.accesskey",
        "telemetry_id": 1,
    }
    # Half a character of a name cannot be stored and becomes "?"
    assert second["name"] == "Büro ?"
    assert json.loads(second["site_associations"]) == [
        {"site": "a.example", "include_subdomains": True}, {"site": "b.example", "include_subdomains": False}]
    assert content.problems == []


def test_wrong_values_of_containers_json_are_named_and_cost_no_other_container():
    unread = unread_parts()
    content = parse_containers_json(containers_json(
        {"userContextId": "1"}, "text", {"userContextId": True}, {"userContextId": 2**32}, {"userContextId": -1},
        {"userContextId": 3, "icon": 5, "name": None, "extra": 1},
        siteAssociations={"a.example": "x", "gone.example": 6},
        other=1,
    ), unread=unread)
    assert unread.note == "; ".join([
        "sites of the containers: 1 site(s) not read, the first: no valid container for a.example",
        "containers: 5 container(s) not read, the first: the container has no valid number (userContextId)",
        "containers: 1 value(s) of kept container(s) not read, the first: icon of container 3 is a number",
    ])
    assert [row["user_context_id"] for row in content.containers] == [3]
    assert "icon" not in content.containers[0]
    assert {(item.kind, item.item) for item in content.problems} == {
        ("wrong_type", "identities"), ("wrong_type", "userContextId"), ("wrong_type", "icon"),
        ("wrong_type", "siteAssociations"), ("unknown_key", "extra"), ("unknown_key", "other"),
    }


def test_sites_are_written_once_for_a_number_that_is_there_more_than_once():
    """Every copy with all sites made 180 MB of a file of 57 KB."""
    content = parse_containers_json(containers_json(
        *[{"userContextId": 1}] * 500, siteAssociations={f"{number}.example": 1 for number in range(500)},
    ))
    assert ["site_associations" in row for row in content.containers].count(True) == 1
    assert [item.detail for item in content.problems] == ["container 1 is in the file more than once"]


@pytest.mark.parametrize("content", [b"", b"[]", b"{}", b'{"identities": {}}', b"{" * 100, b"[" * 200_000])
def test_a_file_that_is_no_containers_json(content):
    with pytest.raises(ValueError):
        parse_containers_json(content)


# ---------------------------------------------------------------------------
# Extraction and ingestion
# ---------------------------------------------------------------------------

class Run(FirefoxEvidence):
    """An extraction and ingestion of the extractor over a made evidence."""

    def __init__(self, conn, evidence_id, tmp_path, monkeypatch) -> None:
        super().__init__(conn, evidence_id, tmp_path, monkeypatch)
        self.output_dir = tmp_path / "output"
        self.callbacks = mock_callbacks()

    def extract(self) -> dict:
        FirefoxProfilesExtractor().run_extraction(self.fs, self.output_dir, {
            "evidence_conn": self.conn, "evidence_id": self.evidence_id, "evidence_label": "evidence",
        }, self.callbacks)
        return json.loads((self.output_dir / "manifest.json").read_text())

    def ingest(self):
        return FirefoxProfilesExtractor().run_ingestion(
            self.output_dir, self.conn, self.evidence_id,
            {"evidence_id": self.evidence_id, "evidence_label": "evidence"}, self.callbacks,
        )

    def profiles(self) -> list:
        return get_firefox_profiles(self.conn, self.evidence_id)

    def warnings(self) -> set:
        return {tuple(row) for row in self.conn.execute("SELECT warning_type, item_name FROM extraction_warnings")}


@pytest.fixture
def run(evidence_db, case_context, tmp_path, monkeypatch):
    return Run(evidence_db, case_context.evidence_id, tmp_path, monkeypatch)


def test_usual_profile_folder(run):
    run.add(f"{ROAMING}/profiles.ini", PROFILES_INI)
    run.add(f"{ROAMING}/installs.ini", b"[308046B0AF4A39CB]\nDefault=Profiles/ab12.default-release\nLocked=1\n")
    run.add(f"{PROFILE}/compatibility.ini", COMPATIBILITY_INI)
    run.add(f"{PROFILE}/containers.json", containers_json({"userContextId": 2, "l10nId": "user-context-work"}))
    # Files of the same names that are not Firefox's
    run.add("Users/alice/project/containers.json", b"{}")
    run.add("Users/alice/AppData/Roaming/Thunderbird/profiles.ini", ini_text("x"))

    manifest = run.extract()
    assert manifest["status"] == "ok"
    assert sorted(entry["file_type"] for entry in manifest["files"]) == [
        "compatibility_ini", "containers_json", "installs_ini", "profiles_ini"]
    run.ingest()
    assert run.callbacks.on_error.call_args_list == []

    # One row per profile: compatibility.ini fills the row of its profile
    rows = {row["profile_name"]: row for row in run.profiles()}
    assert len(rows) == 2
    current, old = rows["default-release"], rows["default"]
    assert current["profile"] == "ab12.default-release"
    assert current["folder_state"] == "default"
    assert (current["folder_path"], current["folder_partition"]) == (PROFILE, 1)
    assert current["last_version"] == "133.0.3"
    assert current["compatibility_path"] == f"/{PROFILE}/compatibility.ini"
    assert current["default_of_installs"] == "308046B0AF4A39CB"
    assert current["source_path"] == f"/{ROAMING}/profiles.ini"
    # The second profile is named, but its folder is gone
    assert (old["folder_state"], old["is_default"], old["last_version"]) == ("not_found", 1, None)
    assert ("profile_folder_not_found", "default") in run.warnings()

    installs = get_firefox_installs(run.conn, run.evidence_id)
    assert sorted((row["file_name"], row["install_hash"], row["default_profile"], row["is_locked"])
                  for row in installs) == [
        ("installs.ini", "308046B0AF4A39CB", "default-release", 1),
        ("profiles.ini", "308046B0AF4A39CB", "default-release", 1),
    ]
    [container] = get_firefox_containers(run.conn, run.evidence_id)
    assert (container["user_context_id"], container["profile"]) == (2, "ab12.default-release")


def test_profile_in_another_folder_on_another_partition(run):
    run.add(f"{ROAMING}/profiles.ini", ini_text("D:\\Work\\ff"))
    run.add("Work/ff/compatibility.ini", COMPATIBILITY_INI, partition=2)
    run.add("Work/ff/containers.json", containers_json({"userContextId": 6, "name": "Case"}), partition=2)
    assert run.extract()["status"] == "ok"
    run.ingest()
    [row] = run.profiles()
    assert (row["folder_state"], row["folder_path"], row["folder_partition"], row["partition_index"]) == (
        "custom", "Work/ff", 2, 1)
    assert row["last_version"] == "133.0.3"
    [container] = get_firefox_containers(run.conn, run.evidence_id)
    assert (container["profile"], container["partition_index"], container["name"]) == ("ff", 2, "Case")


def test_profile_that_profiles_ini_does_not_name(run):
    run.add(f"{ROAMING}/profiles.ini", ini_text("Profiles/other", relative=True))
    run.add(f"{ROAMING}/Profiles/other/prefs.js")
    run.add(f"{PROFILE}/compatibility.ini", COMPATIBILITY_INI)
    run.extract()
    run.ingest()
    rows = {row["profile"]: row for row in run.profiles()}
    assert rows["other"]["in_profiles_ini"] == 1
    assert rows["ab12.default-release"]["in_profiles_ini"] == 0
    assert rows["ab12.default-release"]["source_path"] == f"/{PROFILE}/compatibility.ini"


def test_unreadable_profiles_ini_leaves_it_open_whether_a_profile_is_named(run):
    run.add(f"{ROAMING}/profiles.ini", b"x" * (MAX_INI_BYTES + 1))
    run.add(f"{PROFILE}/compatibility.ini", COMPATIBILITY_INI)
    assert run.extract()["status"] == "partial"
    run.ingest()
    assert [(row["profile"], row["in_profiles_ini"]) for row in run.profiles()] == [("ab12.default-release", None)]


def test_encrypted_databases_are_a_warning(run):
    run.add(f"{PROFILE}/compatibility.ini", COMPATIBILITY_INI + b"EncryptedDatabases=1\n")
    run.extract()
    run.ingest()
    assert ("profile_encrypted", "ab12.default-release") in run.warnings()


def test_damaged_containers_json_costs_only_its_own_rows(run):
    run.add(f"{PROFILE}/compatibility.ini", COMPATIBILITY_INI)
    run.add(f"{PROFILE}/containers.json", b'{"version": 5, "identities": [')
    run.extract()
    run.ingest()
    assert len(run.profiles()) == 1
    assert get_firefox_containers(run.conn, run.evidence_id) == []
    assert ("file_corrupt", "containers.json") in run.warnings()
    assert run.callbacks.on_error.call_count == 1
    statuses = dict(run.conn.execute(
        "SELECT logical_path, ingestion_status FROM browser_cache_inventory WHERE artifact_type = 'profiles'"))
    assert statuses == {f"/{PROFILE}/compatibility.ini": "ok", f"/{PROFILE}/containers.json": "error"}


def test_nothing_to_find(run):
    run.add("Users/alice/notes.txt")
    assert run.extract()["status"] == "skipped"
    run.ingest()
    assert run.profiles() == []


def test_installations_of_one_profile_are_limited_in_its_row(run):
    run.add(f"{ROAMING}/profiles.ini", ini_text("Profiles/a", relative=True) + b"".join(
        b"[Install%04d]\nDefault=Profiles/a\n" % number for number in range(30)))
    run.add(f"{ROAMING}/Profiles/a/prefs.js")
    run.extract()
    run.ingest()
    [row] = run.profiles()
    assert row["default_of_installs"].startswith("0000, 0001, ")
    assert row["default_of_installs"].endswith("0019 and 10 more")
    assert len(get_firefox_installs(run.conn, run.evidence_id)) == 30


def test_long_values_are_not_repeated_in_every_row(run):
    """One value of 100,000 characters went into the row of every profile or
    installation it belongs to (found in review)."""
    long = b"y" * 100_000
    profiles = b"".join(b"[Profile%d]\nName=%s\nIsRelative=1\nPath=Profiles/a\n" % (number, long)
                        for number in range(3))
    installs = b"".join(b"[Install%d%s]\nDefault=Profiles/a\n" % (number, long) for number in range(3))
    run.add(f"{ROAMING}/profiles.ini", profiles + installs)
    run.add(f"{ROAMING}/Profiles/a/compatibility.ini", b"[Compatibility]\nLastVersion=1\nLastAppDir=" + long + b"\n")
    run.extract()
    run.ingest()
    rows, installs = run.profiles(), get_firefox_installs(run.conn, run.evidence_id)
    assert len(rows) == len(installs) == 3
    for row in rows:
        assert len(row["default_of_installs"]) < 250
        assert len(row["app_dir"]) == len(row["profile_name"]) == 1000
    # The row of the installation has the whole hash, the profile's name is cut
    assert {len(row["install_hash"]) for row in installs} == {100_001}
    assert {len(row["default_profile"]) for row in installs} == {1000}
    assert {("file_corrupt", "Name"), ("file_corrupt", "LastAppDir")} <= set(run.warnings())


def test_a_cut_value_is_named_also_beside_many_unknown_keys():
    unknown = b"".join(b"Key%d=1\n" % number for number in range(80))
    content = parse_profiles_ini(b"[Profile0]\n" + unknown + b"Name=" + b"n" * 1001 + b"\n")
    assert content.problems[0].item == "Name"


def test_profile_named_by_a_profiles_ini_below_the_root(run):
    """LibreWolf: .config/librewolf/librewolf/profiles.ini. The profile was
    shown as not named by it (found in review)."""
    folder = "home/bob/.config/librewolf/librewolf"
    run.add(f"{folder}/profiles.ini", ini_text("ab.default", relative=True))
    run.add(f"{folder}/ab.default/compatibility.ini", COMPATIBILITY_INI)
    run.extract()
    run.ingest()
    [row] = run.profiles()
    assert (row["browser"], row["in_profiles_ini"], row["profile_name"], row["folder_state"]) == (
        "librewolf", 1, "p0", "default")
