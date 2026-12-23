"""Site Engagement, Site Permissions, Browser Config and Sync Data read the
JSON files Preferences and Local State: what cannot be read is reported (#233)."""
from __future__ import annotations

import json

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.config import ChromiumConfigExtractor
from extractors.browser.chromium.config._parser import parse_preferences_config
from extractors.browser.chromium.permissions import ChromiumPermissionsExtractor
from extractors.browser.chromium.site_engagement import ChromiumSiteEngagementExtractor
from extractors.browser.chromium.sync_data import ChromiumSyncDataExtractor
from extractors.browser.chromium.sync_data._parsers import parse_chromium_sync
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

DEFAULT = "Users/A/AppData/Local/Google/Chrome/User Data/Default/Preferences"
TIME = "13300000000000000"
ISO = "2022-06-18T04:26:40+00:00"
A, B = "https://a.example:443,*", "https://b.example:443,*"


@pytest.fixture
def start(not_read_run):  # noqa: F811
    def start(extractor_class, data, **entry):
        run = not_read_run(extractor_class())
        run.copy = run.output_dir / "chrome_Default_Preferences"
        run.copy.write_text(data if isinstance(data, str) else json.dumps(data))
        run.manifest({"extracted_path": run.copy.name, "logical_path": DEFAULT, **entry})
        return run
    return start


def _exceptions(**types) -> dict:
    return {"profile": {"content_settings": {"exceptions": types}}}


EXTRACTORS = {
    ChromiumSiteEngagementExtractor: _exceptions(site_engagement={A: {"setting": {"rawScore": 1}}}),
    ChromiumPermissionsExtractor: _exceptions(notifications={A: {"setting": 1}}),
    ChromiumConfigExtractor: {"homepage": "https://a.example/"},
    ChromiumSyncDataExtractor: {"account_info": [{"email": "a@example.com"}]},
}

# A file that ends "ok" and gives a schema warning with a character SQLite
# cannot store
ODD = "k\ud800"
ODD_KEYS = {
    ChromiumSiteEngagementExtractor: _exceptions(site_engagement={A: {"setting": {"rawScore": 1}, ODD: 1}}),
    ChromiumPermissionsExtractor: _exceptions(notifications={A: {"setting": 1, ODD: 1}}),
    ChromiumConfigExtractor: {"extensions": {"ui": {"developer_mode": "a"}, "developer_mode": ODD}},
    ChromiumSyncDataExtractor: {"account_info": [{"email": "a@example.com", ODD: 1}]},
}

# A text of the evidence in the reason of what is not read, and what the line
# is found by
NAME = f"x\n{FORGED}\x1b[31m"
FORGED_NAMES = {
    ChromiumSiteEngagementExtractor: (
        _exceptions(site_engagement={A: {"setting": {"rawScore": 1}}, NAME: 5}), "site engagement: 1 record(s)"),
    ChromiumPermissionsExtractor: (_exceptions(notifications={A: {"setting": 1}}, **{NAME: 5}), "permission type x"),
    ChromiumConfigExtractor: ({"homepage": NAME, "session": 5}, "settings under session"),
    ChromiumSyncDataExtractor: ({"account_info": [{"email": NAME}, 5]}, "accounts: 1 record(s)"),
}


@pytest.mark.parametrize("extractor_class", EXTRACTORS)
class TestEveryExtractor:
    def test_a_file_without_a_fault(self, start, extractor_class):
        start(extractor_class, EXTRACTORS[extractor_class]).ingest().assert_success(DEFAULT)

    @pytest.mark.parametrize("data", [
        {}, {"profile": {}}, {"profile": None, "account_info": None, "sync": None, "google": None},
        _exceptions(), {"profile": {"content_settings": {"exceptions": None}}},
    ])
    def test_a_profile_without_such_entries_is_no_fault(self, start, extractor_class, data):
        start(extractor_class, data).ingest().assert_success(DEFAULT)

    @pytest.mark.parametrize("content, note", [
        ("[]", "the content of the file is a list, not an object"),
        ("{", "Expecting property name"),
        ("", "Expecting value"),
        ("[" * 200_000, "recursion"),
    ], ids=["list", "cut", "empty", "nested"])
    def test_a_file_that_cannot_be_read(self, start, extractor_class, content, note):
        run = start(extractor_class, content)
        run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    def test_one_file_does_not_cost_the_other(self, start, extractor_class):
        run = start(extractor_class, EXTRACTORS[extractor_class])
        bad, second = run.output_dir / "bad", DEFAULT.replace("Default", "Profile 1")
        bad.write_text("[]")
        run.manifest(
            {"extracted_path": bad.name, "logical_path": second, "profile": "Profile 1"},
            {"extracted_path": run.copy.name, "logical_path": DEFAULT},
        )
        run.ingest()
        assert run.statuses == ("partial", "partial")
        assert run.inventory[DEFAULT] == ("ok", None)
        assert run.inventory[second][0] == "error"

    def test_the_texts_of_the_evidence_stay_on_one_line(self, start, extractor_class):
        data, marker = FORGED_NAMES[extractor_class]
        assert_one_line_in_every_log(start(extractor_class, data), marker)

    def test_a_key_sqlite_cannot_store_costs_nothing(self, start, extractor_class):
        """The name of a key goes into the schema warnings; they are written
        after all files."""
        run = start(extractor_class, EXTRACTORS[extractor_class])
        odd, second = run.output_dir / "odd", DEFAULT.replace("Default", "Profile 1")
        odd.write_text(json.dumps(ODD_KEYS[extractor_class]))
        run.manifest(
            {"extracted_path": run.copy.name, "logical_path": DEFAULT},
            {"extracted_path": odd.name, "logical_path": second, "profile": "Profile 1"},
        )
        run.ingest().assert_success(DEFAULT, second)
        assert [text for row in run.rows("SELECT item_name, item_value FROM extraction_warnings")
                for text in row if "k\\ud800" in (text or "")]


# ------------------------------------------------------------ Site Engagement

class TestSiteEngagement:
    GOOD = {"last_modified": TIME, "setting": {"rawScore": 12.5, "lastEngagementTime": TIME, "hasHighScore": False}}
    MEDIA = {"last_modified": TIME, "setting": {"visits": 3, "mediaPlaybacks": 1, "hasHighScore": True}}
    ORIGINS = "SELECT origin FROM site_engagement"

    def test_the_values_of_both_kinds(self, start):
        run = start(ChromiumSiteEngagementExtractor, _exceptions(site_engagement={A: self.GOOD}, media_engagement={B: self.MEDIA}))
        run.ingest().assert_success(DEFAULT)
        assert run.rows(
            "SELECT origin, engagement_type, raw_score, visits, media_playbacks, has_high_score,"
            " last_engagement_time_utc FROM site_engagement ORDER BY origin"
        ) == [
            (A, "site_engagement", 12.5, None, None, 0, ISO),
            (B, "media_engagement", None, 3, 1, 1, None),
        ]

    @pytest.mark.parametrize("types, origins, reason", [
        ({"site_engagement": [1], "media_engagement": {B: MEDIA}}, [B],
         "site engagement not read: site_engagement is a list, not an object"),
        ({"site_engagement": {A: GOOD, B: 5}}, [A],
         "site engagement: 1 record(s) not read, the first: the entry is a number, not an object"),
        ({"site_engagement": {A: GOOD, B: {"setting": 1}}}, [A],
         "site engagement: 1 record(s) not read, the first: setting is a number, not an object"),
        ({"site_engagement": {A: GOOD, B: {"setting": {"rawScore": "high"}}}}, [A, B],
         "site engagement: 1 value(s) of kept record(s) not read, the first: "
         "TypeError: setting.rawScore is a text, not a number"),
        ({"media_engagement": {B: {**MEDIA, "last_modified": "soon"}}}, [B],
         "media engagement: 1 value(s) of kept record(s) not read, the first: "
         "ValueError: last_modified: the value is no integer"),
    ], ids=["type", "entry", "setting", "score", "time"])
    def test_a_part_that_cannot_be_read(self, start, types, origins, reason):
        run = start(ChromiumSiteEngagementExtractor, _exceptions(**types))
        run.ingest().assert_partial("Site Engagement", DEFAULT, run.copy, reason)
        assert run.values(self.ORIGINS) == origins

    def test_nothing_read(self, start):
        run = start(ChromiumSiteEngagementExtractor, {"profile": {"content_settings": 5}})
        run.ingest().assert_file_failed(DEFAULT, run.copy, "profile.content_settings is a number, not an object")

    def test_a_malformed_url_is_stored_without_a_domain(self, start):
        run = start(ChromiumSiteEngagementExtractor, _exceptions(site_engagement={"https://[x:443,*": self.GOOD, A: self.GOOD}))
        run.ingest().assert_success(DEFAULT)
        assert run.rows("SELECT url, domain, scheme FROM urls ORDER BY url") == [
            ("https://[x:443", None, None), ("https://a.example:443", "a.example:443", "https"),
        ]


# ------------------------------------------------------------ Site Permissions

class TestPermissions:
    ROWS = "SELECT origin, permission_value, raw_value FROM site_permissions ORDER BY origin"

    @pytest.mark.parametrize("types", [
        {"cookies": {A: {"setting": 1}}},
        # Data of the browser that is no permission
        {"cookies": {A: {"setting": 1}}, "site_engagement": {B: {"setting": {"rawScore": 1}}}},
        {"cookies": {A: {"setting": 1}}, "client_hints": {B: {"setting": [1, 2]}}},
    ])
    def test_a_file_without_a_fault(self, start, types):
        run = start(ChromiumPermissionsExtractor, _exceptions(**types))
        run.ingest().assert_success(DEFAULT)
        assert run.rows(self.ROWS) == [(A, "allow", 1)]

    def test_an_entry_without_a_setting_is_not_called_the_default(self, start):
        run = start(ChromiumPermissionsExtractor, _exceptions(cookies={A: {"last_modified": TIME}, B: {"setting": 0}}))
        run.ingest().assert_success(DEFAULT)
        assert run.rows(self.ROWS) == [(A, "unknown", None), (B, "default", 0)]

    @pytest.mark.parametrize("types, rows, reason", [
        ({"cookies": {A: {"setting": 1}}, "geolocation": 5}, [(A, "allow", 1)],
         "permission type geolocation not read: geolocation is a number, not an object"),
        ({"cookies": {A: {"setting": 1}, B: "x"}}, [(A, "allow", 1)],
         "permission type cookies: 1 record(s) not read, the first: the entry is a text, not an object"),
        ({"cookies": {A: {"setting": 1}, B: {"setting": {"x": 1}}}}, [(A, "allow", 1)],
         "permission type cookies: 1 record(s) not read, the first: "
         "ValueError: setting is an object and not a permission"),
        ({"cookies": {A: {"setting": 1}}, "new_type": {B: {"setting": "maybe"}}}, [(A, "allow", 1)],
         "permission type new_type: 1 record(s) not read, the first: ValueError: setting is a text and not a permission"),
        ({"cookies": {A: {"setting": 1, "last_modified": []}}}, [(A, "allow", 1)],
         "permission type cookies: 1 value(s) of kept record(s) not read, the first: "
         "TypeError: last_modified is a list, not an integer"),
    ], ids=["type", "entry", "object", "text", "time"])
    def test_a_part_that_cannot_be_read(self, start, types, rows, reason):
        run = start(ChromiumPermissionsExtractor, _exceptions(**types))
        run.ingest().assert_partial("Site Permissions", DEFAULT, run.copy, reason)
        assert run.rows(self.ROWS) == rows

    def test_the_url_of_an_entry_that_is_left_out_is_kept(self, start):
        run = start(ChromiumPermissionsExtractor, _exceptions(cookies={A: {"setting": 1}, B: {"setting": "maybe"}}))
        run.ingest()
        assert run.values("SELECT url FROM urls") == ["https://a.example:443", "https://b.example:443"]

    @pytest.mark.parametrize("entry, stored", [
        ({}, (None, "permanent")),
        ({"expiration": None}, (None, "permanent")),
        ({"expiration": ""}, (None, "permanent")),
        ({"expiration": 0}, (None, "permanent")),
        # As Chromium writes a permission without an end (#256)
        ({"expiration": "0"}, (None, "permanent")),
        ({"expiration": TIME}, (ISO, "expiring")),
        ({"expiration": int(TIME)}, (ISO, "expiring")),
    ])
    def test_the_end_of_a_permission(self, start, entry, stored):
        run = start(ChromiumPermissionsExtractor, _exceptions(notifications={A: {"setting": 1, **entry}}))
        run.ingest().assert_success(DEFAULT)
        assert run.rows("SELECT expires_at_utc, expires_type FROM site_permissions") == [stored]

    def test_an_end_that_cannot_be_used_is_counted_once(self, start):
        run = start(ChromiumPermissionsExtractor, _exceptions(notifications={A: {"setting": 1, "expiration": "x"}}))
        run.ingest()
        assert run.rows("SELECT expires_at_utc, expires_type FROM site_permissions") == [(None, "expiring")]
        status, note = run.inventory[DEFAULT]
        assert status == "partial" and "1 value(s)" in note

    def test_a_type_of_the_registry_is_known(self, start):
        run = start(ChromiumPermissionsExtractor, _exceptions(keyboard_lock={A: {"setting": 1}}, new_type={A: {"setting": 1}}))
        run.ingest().assert_success(DEFAULT)
        assert run.values("SELECT item_value FROM extraction_warnings WHERE item_name = 'permission_type'") == ["new_type"]

    def test_a_type_of_any_length_is_cut_in_the_context_of_the_url(self, start):
        run = start(ChromiumPermissionsExtractor, _exceptions(**{"x" * 5000: {A: {"setting": 1}}}))
        run.ingest().assert_success(DEFAULT)
        [(context, raw_type)] = run.rows("SELECT u.context, p.raw_type FROM urls u, site_permissions p")
        assert len(context) < 1100 and raw_type == "x" * 5000

    def test_a_pattern_for_subdomains_is_no_url(self, start):
        pattern = "https://[*.]b.example,*"
        run = start(ChromiumPermissionsExtractor, _exceptions(cookies={A: {"setting": 1}, pattern: {"setting": 2}}))
        run.ingest().assert_success(DEFAULT)
        assert run.rows(self.ROWS) == [(pattern, "block", 2), (A, "allow", 1)]
        assert run.values("SELECT url FROM urls") == ["https://a.example:443"]

    def test_nothing_read(self, start):
        run = start(ChromiumPermissionsExtractor, {"profile": {"content_settings": {"exceptions": []}}})
        run.ingest().assert_file_failed(DEFAULT, run.copy, "profile.content_settings.exceptions is a list, not an object")


# ------------------------------------------------------------ Browser Config

class TestConfig:
    KEYS = "SELECT config_key FROM browser_config"

    @pytest.mark.parametrize("data, keys, reason", [
        ({"homepage": "x", "session": {"startup_urls": "https://a.example/"}}, ["homepage_url"],
         "settings: 1 setting(s) not read, the first: session.startup_urls is a text"),
        ({"homepage": "x", "profile": [1]}, ["homepage_url"],
         "settings under profile not read: profile is a list, not an object"),
        ({"homepage": "x", "extensions": {"ui": 5, "disabled": True}}, ["extensions_disabled", "homepage_url"],
         "settings under extensions.ui not read: extensions.ui is a number, not an object"),
    ], ids=["type", "blocked", "blocked_inside"])
    def test_a_part_that_cannot_be_read(self, start, data, keys, reason):
        run = start(ChromiumConfigExtractor, data)
        run.ingest().assert_partial("Browser Config", DEFAULT, run.copy, reason)
        assert run.values(self.KEYS) == keys

    def test_local_state(self, start):
        run = start(ChromiumConfigExtractor, {"profile": {"last_used": "Default", "info_cache": []}},
                    file_type="local_state", profile=None)
        run.ingest().assert_partial(
            "Browser Config", DEFAULT, run.copy,
            "settings: 1 setting(s) not read, the first: profile.info_cache is a list",
        )
        assert run.values(self.KEYS) == ["last_used_profile"]

    def test_nothing_read(self, start):
        run = start(ChromiumConfigExtractor, {"session": 5})
        run.ingest().assert_file_failed(DEFAULT, run.copy, "session is a number, not an object")

    @pytest.mark.parametrize("data", [{"session": 5}, {"homepage": {}}, []])
    def test_without_the_collector_the_parser_is_strict(self, data):
        with pytest.raises(PartNotRead):
            parse_preferences_config(data, "chrome", "Default", DEFAULT, run_id="run")

    def test_texts_sqlite_cannot_store(self, start):
        run = start(ChromiumConfigExtractor, {"homepage": "a\ud800"})
        run.ingest().assert_success(DEFAULT)
        assert run.values("SELECT config_value FROM browser_config") == ["a\\ud800"]


# ------------------------------------------------------------ Sync Data

class TestSyncData:
    ACCOUNT = {"account_id": "1", "email": "a@example.com", "full_name": "A", "gaia": "9"}
    SYNC = {"has_setup_completed": True, "bookmarks": True, "last_synced_time": TIME,
            "devices": {"d1": {"name": "PC", "type": "win", "last_updated_timestamp": TIME}}}
    ACCOUNTS = "SELECT email, sync_enabled, last_sync_time FROM sync_data ORDER BY email"
    DEVICES = "SELECT device_id, device_name, last_updated FROM synced_devices ORDER BY device_id"

    def test_a_file_without_a_fault(self, start):
        run = start(ChromiumSyncDataExtractor, {"account_info": [self.ACCOUNT], "sync": self.SYNC})
        run.ingest().assert_success(DEFAULT)
        assert run.rows(self.ACCOUNTS) == [("a@example.com", 1, ISO)]
        assert run.rows(self.DEVICES) == [("d1", "PC", ISO)]

    @pytest.mark.parametrize("data, accounts, devices, reason", [
        ({"account_info": {}, "sync": SYNC}, [], 1,
         "account_info not read: account_info is an object, not a list"),
        ({"account_info": [5, ACCOUNT], "sync": SYNC}, [("a@example.com", 1, ISO)], 1,
         "accounts: 1 record(s) not read, the first: the entry is a number, not an object"),
        ({"account_info": [ACCOUNT], "sync": {**SYNC, "devices": []}}, [("a@example.com", 1, ISO)], 0,
         "sync.devices not read: devices is a list, not an object"),
        ({"account_info": [ACCOUNT], "sync": {**SYNC, "devices": {"d0": 1, **SYNC["devices"]}}},
         [("a@example.com", 1, ISO)], 1,
         "devices: 1 record(s) not read, the first: the entry is a number, not an object"),
        # Whether sync is on is not known then
        ({"account_info": [ACCOUNT], "sync": 5}, [("a@example.com", None, None)], 0,
         "sync settings and devices not read: sync is a number, not an object"),
        ({"account_info": [ACCOUNT], "sync": {**SYNC, "has_setup_completed": "x"}}, [("a@example.com", None, ISO)], 1,
         "accounts: 1 value(s) of kept record(s) not read, the first: "
         "TypeError: sync.has_setup_completed is a text, not true or false"),
        ({"account_info": [ACCOUNT], "sync": {**SYNC, "last_synced_time": "soon"}}, [("a@example.com", 1, None)], 1,
         "accounts: 1 value(s) of kept record(s) not read, the first: "
         "ValueError: sync.last_synced_time: the value is no integer"),
        ({"account_info": [ACCOUNT], "google": []}, [("a@example.com", 1, None)], 0,
         "google.services not read: google is a list, not an object"),
        # The file says no elsewhere: that is known
        ({"google": {"services": {"username": "g@example.com", "signin": {"allowed": False}}}, "sync": 5},
         [("g@example.com", 0, None)], 0,
         "sync settings and devices not read: sync is a number, not an object"),
    ], ids=["accounts", "account", "devices", "device", "sync", "setup", "time", "google", "signin_no"])
    def test_a_part_that_cannot_be_read(self, start, data, accounts, devices, reason):
        run = start(ChromiumSyncDataExtractor, data)
        run.ingest().assert_partial("Sync Data", DEFAULT, run.copy, reason)
        assert run.rows(self.ACCOUNTS) == accounts
        assert len(run.rows(self.DEVICES)) == devices

    @pytest.mark.parametrize("data, note", [
        ({"account_info": 5}, "account_info is a number, not a list"),
        ({"google": {"services": {"username": 5}}}, "username is a number, not a text"),
        ({"sync": []}, "sync is a list, not an object"),
    ])
    def test_nothing_read(self, start, data, note):
        run = start(ChromiumSyncDataExtractor, data)
        run.ingest().assert_file_failed(DEFAULT, run.copy, note)

    @pytest.mark.parametrize("services, account", [
        ({"username": "g@example.com", "account_id": "7"}, [("g@example.com", "7", 1)]),
        ({"username": "g@example.com", "signin": {"allowed": False}}, [("g@example.com", "", 0)]),
        ({"signin_scoped_device_id": "x"}, []),
    ])
    def test_the_account_of_google_services(self, services, account):
        parsed = parse_chromium_sync({"google": {"services": services}})
        assert [(a["email"], a["account_id"], a["sync_enabled"]) for a in parsed["accounts"]] == account

    def test_without_the_collector_the_parser_is_strict(self):
        with pytest.raises(PartNotRead):
            parse_chromium_sync({"account_info": [self.ACCOUNT], "sync": {"last_synced_time": "soon"}})
