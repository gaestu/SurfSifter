"""Network profile times in the local time of the system (#187).

Windows writes ``DateCreated`` and ``DateLastConnected`` of the network
profiles as SYSTEMTIME in the local time of the system. Registry Reader
stores the time as read and works out its UTC only with the time zone rules
of the same system (its SYSTEM and SOFTWARE hives).

The hives ``time_zone_SYSTEM.hive`` and ``time_zone_SOFTWARE.hive`` are built
to the layout of the registry by ``tests/fixtures/registry_bam_dam/
make_fixture.py`` (``fill_time_zone_hives.pl`` lists what they hold).
"""
from __future__ import annotations

import json
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock

import pytest

import core.database
from extractors.system.registry import ingestion
from extractors.system.registry.local_time import (
    REPEATED_HOUR,
    RULE_UNREADABLE,
    SKIPPED_HOUR,
    TIME_ZONE_UNKNOWN,
    ExportedHive,
    RuleUnreadable,
    TimeZoneRules,
    ZoneRule,
    add_utc_to_local_times,
    local_to_utc,
    parse_tzi,
    read_time_zone_rules,
    rules_from_values,
    transition_in_year,
)
from extractors.system.registry.parser import process_hive_file, systemtime_to_datetime
from extractors.system.registry.rules_util import load_registry_rules

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam"
SYSTEM_HIVE = FIXTURES / "time_zone_SYSTEM.hive"
SOFTWARE_HIVE = FIXTURES / "time_zone_SOFTWARE.hive"

SYSTEM_PATH = "Windows/System32/config/SYSTEM"
SOFTWARE_PATH = "Windows/System32/config/SOFTWARE"

# Last Sunday of October 03:00, last Sunday of March 02:00
W_EUROPE = ZoneRule(-60, 0, -60, (0, 10, 0, 5, 3, 0, 0, 0), (0, 3, 0, 5, 2, 0, 0, 0))
# First Sunday of April 03:00 (standard), first Sunday of October 02:00
AUS_EASTERN = ZoneRule(-600, 0, -60, (0, 4, 0, 1, 3, 0, 0, 0), (0, 10, 0, 1, 2, 0, 0, 0))
NO_DST = ZoneRule(-480, 0, 0, (0,) * 8, (0,) * 8)

PROFILE_1 = "Microsoft\\Windows NT\\CurrentVersion\\NetworkList\\Profiles\\{11111111-0000-0000-0000-000000000001}"
PROFILE_2 = "Microsoft\\Windows NT\\CurrentVersion\\NetworkList\\Profiles\\{11111111-0000-0000-0000-000000000002}"
PROFILE_3 = "Microsoft\\Windows NT\\CurrentVersion\\NetworkList\\Profiles\\{11111111-0000-0000-0000-000000000003}"


def software_target() -> dict:
    return next(
        target for target in load_registry_rules().targets
        if any(path.upper().endswith("CONFIG/SOFTWARE") for path in target.get("paths", []))
    )


def profile_findings(partition_index=0):
    findings = process_hive_file(SOFTWARE_HIVE, software_target())
    for finding in findings:
        finding.hive = SOFTWARE_PATH
    return [
        (finding, partition_index)
        for finding in findings
        if finding.name in ("network:profile_created", "network:profile_last_connected")
    ]


def by_path(findings) -> dict:
    return {finding.path: (finding.value, json.loads(finding.extra_json)) for finding, _ in findings}


# =============================================================================
# Conversion
# =============================================================================

class TestTransitionInYear:
    def test_last_sunday_of_march(self):
        assert transition_in_year((0, 3, 0, 5, 2, 0, 0, 0), 2025) == datetime(2025, 3, 30, 2, 0)

    def test_first_sunday_of_april(self):
        assert transition_in_year((0, 4, 0, 1, 2, 0, 0, 0), 2006) == datetime(2006, 4, 2, 2, 0)

    def test_week_5_is_the_last_of_a_month_with_four(self):
        # February 2025 has four Sundays; the last is the 23rd
        assert transition_in_year((0, 2, 0, 5, 0, 0, 0, 0), 2025) == datetime(2025, 2, 23)

    def test_milliseconds_are_kept(self):
        assert transition_in_year((0, 12, 0, 5, 23, 59, 59, 999), 2025) == datetime(
            2025, 12, 28, 23, 59, 59, 999000
        )

    def test_an_absolute_date_is_not_used(self):
        with pytest.raises(RuleUnreadable):
            transition_in_year((2025, 3, 0, 30, 2, 0, 0, 0), 2025)

    @pytest.mark.parametrize("date", [
        (0, 13, 0, 1, 2, 0, 0, 0),
        (0, 3, 7, 1, 2, 0, 0, 0),
        (0, 3, 0, 0, 2, 0, 0, 0),
        (0, 3, 0, 6, 2, 0, 0, 0),
        (0, 3, 0, 1, 24, 0, 0, 0),
    ])
    def test_a_date_out_of_range_is_not_used(self, date):
        with pytest.raises(RuleUnreadable):
            transition_in_year(date, 2025)


class TestLocalToUtc:
    @pytest.mark.parametrize("local, utc", [
        (datetime(2025, 2, 9, 12, 42, 41, 825000), datetime(2025, 2, 9, 11, 42, 41, 825000)),
        (datetime(2025, 7, 1, 12, 0), datetime(2025, 7, 1, 10, 0)),
        # last minute before and first minute after the skipped hour
        (datetime(2025, 3, 30, 1, 59), datetime(2025, 3, 30, 0, 59)),
        (datetime(2025, 3, 30, 3, 0), datetime(2025, 3, 30, 1, 0)),
        # last minute before and first minute after the repeated hour
        (datetime(2025, 10, 26, 1, 59), datetime(2025, 10, 25, 23, 59)),
        (datetime(2025, 10, 26, 3, 0), datetime(2025, 10, 26, 2, 0)),
    ])
    def test_northern_hemisphere(self, local, utc):
        assert local_to_utc(local, W_EUROPE) == (utc, None)

    def test_the_repeated_hour_gets_no_utc(self):
        assert local_to_utc(datetime(2025, 10, 26, 2, 30), W_EUROPE) == (None, REPEATED_HOUR)

    def test_the_skipped_hour_gets_no_utc(self):
        assert local_to_utc(datetime(2025, 3, 30, 2, 30), W_EUROPE) == (None, SKIPPED_HOUR)

    @pytest.mark.parametrize("local, utc", [
        (datetime(2025, 1, 15, 12, 0), datetime(2025, 1, 15, 1, 0)),  # summer: UTC+11
        (datetime(2025, 7, 15, 12, 0), datetime(2025, 7, 15, 2, 0)),  # winter: UTC+10
    ])
    def test_southern_hemisphere(self, local, utc):
        assert local_to_utc(local, AUS_EASTERN) == (utc, None)

    def test_southern_hemisphere_repeated_and_skipped_hour(self):
        assert local_to_utc(datetime(2025, 4, 6, 2, 30), AUS_EASTERN) == (None, REPEATED_HOUR)
        assert local_to_utc(datetime(2025, 10, 5, 2, 30), AUS_EASTERN) == (None, SKIPPED_HOUR)

    def test_a_zone_without_daylight_saving_time(self):
        assert local_to_utc(datetime(2025, 7, 1, 8, 0), NO_DST) == (datetime(2025, 7, 1, 0, 0), None)

    @pytest.mark.parametrize("bias", [-0x80000000, 0x7FFFFFFF])
    def test_a_bias_far_out_of_range_gives_no_utc(self, bias):
        for rule in (
            ZoneRule(bias, 0, 0, (0,) * 8, (0,) * 8),
            ZoneRule(bias, 0, -60, W_EUROPE.standard_date, W_EUROPE.daylight_date),
        ):
            assert local_to_utc(datetime(2025, 7, 1, 12, 0), rule) == (None, RULE_UNREADABLE)

    def test_a_rule_with_an_absolute_date_gives_no_utc(self):
        rule = ZoneRule(-60, 0, -60, (2025, 10, 0, 26, 3, 0, 0, 0), (0, 3, 0, 5, 2, 0, 0, 0))
        assert local_to_utc(datetime(2025, 7, 1, 12, 0), rule) == (None, RULE_UNREADABLE)


class TestRules:
    def test_parse_tzi(self):
        import struct

        data = struct.pack("<3l16H", -60, 0, -60, *W_EUROPE.standard_date, *W_EUROPE.daylight_date)
        assert parse_tzi(data) == W_EUROPE

    def test_parse_tzi_refuses_other_sizes(self):
        with pytest.raises(RuleUnreadable):
            parse_tzi(b"\x00" * 43)

    def dynamic(self, **kwargs) -> TimeZoneRules:
        values = dict(
            key_name="W. Europe Standard Time",
            static_rule=W_EUROPE,
            static_name="TZI",
            static_source="SOFTWARE\\TZI",
            dynamic_rules={2006: NO_DST, 2007: AUS_EASTERN, 2009: W_EUROPE},
            dynamic_first=2006,
            dynamic_last=2009,
            dynamic_source="SOFTWARE\\DYN",
        )
        values.update(kwargs)
        return TimeZoneRules(**values)

    def test_the_year_before_the_first_entry_takes_the_first(self):
        assert self.dynamic().rule_for_year(2001) == (NO_DST, "Dynamic DST 2006", "SOFTWARE\\DYN")

    def test_the_year_after_the_last_entry_takes_the_last(self):
        assert self.dynamic().rule_for_year(2030) == (W_EUROPE, "Dynamic DST 2009", "SOFTWARE\\DYN")

    def test_the_entry_of_the_year(self):
        assert self.dynamic().rule_for_year(2007)[1] == "Dynamic DST 2007"

    def test_a_missing_year_between_first_and_last_is_not_guessed(self):
        with pytest.raises(RuleUnreadable):
            self.dynamic().rule_for_year(2008)

    def test_dynamic_dst_disabled_takes_the_static_rule(self):
        rules = self.dynamic(dynamic_disabled=True)
        assert rules.rule_for_year(2007) == (W_EUROPE, "TZI", "SOFTWARE\\TZI")

    def test_without_dynamic_dst_the_static_rule(self):
        rules = TimeZoneRules(
            key_name=None, static_rule=W_EUROPE, static_name="TZI", static_source="SOFTWARE\\TZI"
        )
        assert rules.rule_for_year(2007) == (W_EUROPE, "TZI", "SOFTWARE\\TZI")

    def test_unusable_rules_give_no_rule(self):
        rules = self.dynamic(unusable="no TZI of the zone")
        with pytest.raises(RuleUnreadable):
            rules.rule_for_year(2007)


def tzi_bytes(rule: ZoneRule) -> bytes:
    import struct

    return struct.pack(
        "<3l16H", rule.bias, rule.standard_bias, rule.daylight_bias,
        *rule.standard_date, *rule.daylight_date,
    )


def tz_values(**changes) -> dict:
    """TimeZoneInformation of W. Europe as a real system holds it: biases as
    unsigned DWORDs, StandardStart/DaylightStart as month, week, hour."""
    import struct

    values = {
        "bias": (-60) & 0xFFFFFFFF,
        "standardbias": 0,
        "daylightbias": (-60) & 0xFFFFFFFF,
        "standardstart": struct.pack("<8H", 0, 10, 5, 3, 0, 0, 0, 0),
        "daylightstart": struct.pack("<8H", 0, 3, 5, 2, 0, 0, 0, 0),
        "dynamicdaylighttimedisabled": 0,
        "timezonekeyname": "W. Europe Standard Time",
    }
    values.update(changes)
    return values


class TestRulesFromValues:
    def test_the_transitions_come_from_tzi(self):
        rules = rules_from_values(tz_values(), "SYSTEM\\TZ", tzi_bytes(W_EUROPE), "SOFTWARE\\TZI")
        assert rules.rule_for_year(2025) == (W_EUROPE, "TZI", "SOFTWARE\\TZI")

    def test_without_daylight_saving_time_no_tzi_is_needed(self):
        import struct

        # "Adjust for daylight saving time automatically" turned off
        values = tz_values(
            standardstart=bytes(16), daylightstart=bytes(16), daylightbias=0,
            dynamicdaylighttimedisabled=1,
        )
        rules = rules_from_values(values, "SYSTEM\\TZ", tzi_bytes(W_EUROPE), "SOFTWARE\\TZI")
        rule, name, source = rules.rule_for_year(2025)
        assert (name, source) == ("TimeZoneInformation (no daylight saving time)", "SYSTEM\\TZ")
        # Summer, but no daylight saving time: UTC+1
        assert local_to_utc(datetime(2025, 7, 1, 12, 0), rule) == (datetime(2025, 7, 1, 11, 0), None)

    def test_a_zone_without_dst_today_uses_dynamic_dst_of_earlier_years(self):
        # E. South America: no daylight saving time since 2019 (months 0,
        # Dynamic DST on); in 2018 it had it from the first Sunday of
        # November to the third Sunday of February (UTC-2)
        brazil_now = ZoneRule(180, 0, -60, (0,) * 8, (0,) * 8)
        brazil_2018 = ZoneRule(180, 0, -60, (0, 2, 0, 3, 0, 0, 0, 0), (0, 11, 0, 1, 0, 0, 0, 0))
        values = tz_values(
            bias=180, daylightbias=(-60) & 0xFFFFFFFF,
            standardstart=bytes(16), daylightstart=bytes(16),
            timezonekeyname="E. South America Standard Time",
        )
        rules = rules_from_values(
            values, "SYSTEM\\TZ", tzi_bytes(brazil_now), "SOFTWARE\\TZI",
            {"firstentry": 2018, "lastentry": 2019,
             "2018": tzi_bytes(brazil_2018), "2019": tzi_bytes(brazil_now)},
            "SOFTWARE\\DYN",
        )
        rule, name, _ = rules.rule_for_year(2018)
        assert name == "Dynamic DST 2018"
        assert local_to_utc(datetime(2018, 12, 1, 10, 0), rule) == (datetime(2018, 12, 1, 12, 0), None)
        rule, name, _ = rules.rule_for_year(2024)
        assert name == "Dynamic DST 2019"
        assert local_to_utc(datetime(2024, 12, 1, 10, 0), rule) == (datetime(2024, 12, 1, 13, 0), None)

    def test_a_zone_without_dst_today_needs_its_tzi(self):
        values = tz_values(standardstart=bytes(16), daylightstart=bytes(16))
        assert rules_from_values(values, "SYSTEM\\TZ").unusable == "no TZI of the zone"

    def test_without_key_name_and_with_daylight_saving_time_no_rule(self):
        rules = rules_from_values(tz_values(timezonekeyname=None), "SYSTEM\\TZ")
        assert rules.unusable == "no TimeZoneKeyName"

    def test_without_tzi_no_rule(self):
        rules = rules_from_values(tz_values(), "SYSTEM\\TZ")
        assert rules.unusable == "no TZI of the zone"
        assert rules.key_name == "W. Europe Standard Time"

    @pytest.mark.parametrize("changes", [
        {"bias": 0},
        {"daylightbias": 0},
        {"standardstart": __import__("struct").pack("<8H", 0, 11, 1, 2, 0, 0, 0, 0)},
    ])
    def test_tzi_that_does_not_agree_is_not_used(self, changes):
        rules = rules_from_values(tz_values(**changes), "SYSTEM\\TZ", tzi_bytes(W_EUROPE), "SOFTWARE\\TZI")
        assert rules.unusable == "TZI does not agree with TimeZoneInformation"

    def test_a_tzi_of_another_size_is_not_used(self):
        rules = rules_from_values(tz_values(), "SYSTEM\\TZ", b"\x00" * 40, "SOFTWARE\\TZI")
        assert rules.unusable == "TZI value is not 44 bytes"

    @pytest.mark.parametrize("changes", [
        {"bias": None}, {"standardstart": b"\x00" * 8}, {"daylightstart": None},
    ])
    def test_unreadable_time_zone_information_is_unknown(self, changes):
        values = {k: v for k, v in tz_values(**changes).items() if v is not None}
        assert rules_from_values(values, "SYSTEM\\TZ", tzi_bytes(W_EUROPE)) is None


# =============================================================================
# Hives built to the layout of the registry
# =============================================================================

def test_fixture_hives_are_small_regf_files():
    for hive in (SYSTEM_HIVE, SOFTWARE_HIVE):
        data = hive.read_bytes()
        assert data[:4] == b"regf"
        assert len(data) < 64 * 1024


def test_the_rules_are_read_from_system_and_software():
    rules = read_time_zone_rules(SYSTEM_HIVE, SOFTWARE_HIVE)

    assert rules.key_name == "W. Europe Standard Time"
    assert rules.unusable is None
    assert rules.static_rule == W_EUROPE
    assert rules.static_name == "TZI"
    assert rules.static_source == (
        "SOFTWARE\\Microsoft\\Windows NT\\CurrentVersion\\Time Zones\\"
        "W. Europe Standard Time\\TZI"
    )
    assert rules.dynamic_disabled is False
    assert (rules.dynamic_first, rules.dynamic_last) == (2006, 2007)
    assert sorted(rules.dynamic_rules) == [2006, 2007]
    assert rules.dynamic_rules[2006].daylight_date == (0, 4, 0, 1, 2, 0, 0, 0)
    assert rules.dynamic_source == (
        "SOFTWARE\\Microsoft\\Windows NT\\CurrentVersion\\Time Zones\\"
        "W. Europe Standard Time\\Dynamic DST"
    )


def test_without_software_hive_no_rule():
    # The transitions are in the SOFTWARE hive (TZI)
    rules = read_time_zone_rules(SYSTEM_HIVE, None)
    assert rules.unusable == "no TZI of the zone"
    assert rules.key_name == "W. Europe Standard Time"


def test_a_hive_without_time_zone_gives_no_rules():
    # The SOFTWARE hive has no TimeZoneInformation
    assert read_time_zone_rules(SOFTWARE_HIVE, None) is None


def test_systemtime_is_read_without_a_zone():
    import struct

    dt = systemtime_to_datetime(struct.pack("<8H", 2025, 7, 2, 1, 14, 30, 15, 250))
    assert dt == datetime(2025, 7, 1, 14, 30, 15, 250000)
    assert dt.tzinfo is None


def test_the_parser_stores_the_local_time_as_read_and_no_utc():
    rows = by_path(profile_findings())

    value, extra = rows[f"{PROFILE_1}\\DateLastConnected"]
    assert extra["timestamp_local"] == "2025-07-01T14:30:15.250000"
    assert extra["timestamp_read_as"] == "local_time_of_system"
    assert extra["timestamp_utc_missing"] == TIME_ZONE_UNKNOWN
    assert "timestamp_utc" not in extra
    assert extra["raw_value"] == "e907070002000100" "0e001e000f00fa00"
    assert value == "2025-07-01 14:30:15 local time of the system (no UTC: time zone unknown)"
    # No value is labelled UTC before a time zone was used
    assert all("UTC" not in value.replace("no UTC", "") for value, _ in rows.values())
    assert len(rows) == 6


class TestUtcWorkedOut:
    @pytest.fixture
    def rows(self):
        findings = profile_findings(partition_index=2)
        hives = [
            ExportedHive(SYSTEM_PATH, 2, SYSTEM_HIVE),
            ExportedHive(SOFTWARE_PATH, 2, SOFTWARE_HIVE),
        ]
        assert add_utc_to_local_times(findings, hives) == 4
        return by_path(findings)

    def test_winter_and_summer_after_the_last_dynamic_entry(self, rows):
        value, extra = rows[f"{PROFILE_1}\\DateCreated"]
        assert extra["timestamp_local"] == "2024-01-15T10:00:00"
        assert extra["timestamp_utc"] == "2024-01-15T09:00:00+00:00"
        assert extra["utc_offset_minutes"] == 60
        assert extra["time_zone_rule"] == "Dynamic DST 2007"
        assert value == "2024-01-15 09:00:00 UTC (local time of the system: 2024-01-15 10:00:00)"

        value, extra = rows[f"{PROFILE_1}\\DateLastConnected"]
        assert extra["timestamp_utc"] == "2025-07-01T12:30:15.250000+00:00"
        assert extra["utc_offset_minutes"] == 120
        assert "timestamp_utc_missing" not in extra
        assert value == "2025-07-01 12:30:15 UTC (local time of the system: 2025-07-01 14:30:15)"

    def test_the_rule_of_the_year_is_used(self, rows):
        # 2006-04-01 is standard time by the Dynamic DST entry of 2006
        # (daylight saving time from 2 April); the static rule would give
        # daylight saving time (from 26 March) and 10:00
        _, extra = rows[f"{PROFILE_2}\\DateCreated"]
        assert extra["timestamp_utc"] == "2006-04-01T11:00:00+00:00"
        assert extra["time_zone_rule"] == "Dynamic DST 2006"
        assert extra["time_zone_source"].endswith("Time Zones\\W. Europe Standard Time\\Dynamic DST")
        assert extra["time_zone_key_name"] == "W. Europe Standard Time"

    def test_a_year_before_the_first_entry(self, rows):
        _, extra = rows[f"{PROFILE_2}\\DateLastConnected"]
        assert extra["timestamp_utc"] == "2005-07-01T10:00:00+00:00"
        assert extra["time_zone_rule"] == "Dynamic DST 2006"

    def test_repeated_and_skipped_hour_get_no_utc(self, rows):
        value, extra = rows[f"{PROFILE_3}\\DateLastConnected"]
        assert "timestamp_utc" not in extra
        assert extra["timestamp_utc_missing"] == REPEATED_HOUR
        assert extra["timestamp_local"] == "2025-10-26T02:30:00"
        assert value == (
            "2025-10-26 02:30:00 local time of the system "
            "(no UTC: hour repeated at the end of daylight saving time)"
        )

        value, extra = rows[f"{PROFILE_3}\\DateCreated"]
        assert extra["timestamp_utc_missing"] == SKIPPED_HOUR
        assert "timestamp_utc" not in extra

    def test_the_value_as_read_is_kept(self, rows):
        _, extra = rows[f"{PROFILE_1}\\DateLastConnected"]
        assert extra["raw_value"] == "e907070002000100" "0e001e000f00fa00"
        assert extra["type"] == "network:profile_last_connected"


@pytest.mark.parametrize("hives", [
    [],
    [ExportedHive(SOFTWARE_PATH, 2, SOFTWARE_HIVE)],
    # SYSTEM of another partition
    [ExportedHive(SYSTEM_PATH, 3, SYSTEM_HIVE), ExportedHive(SOFTWARE_PATH, 2, SOFTWARE_HIVE)],
    # SYSTEM of another folder (an old installation)
    [ExportedHive("Windows.old/Windows/System32/config/SYSTEM", 2, SYSTEM_HIVE),
     ExportedHive(SOFTWARE_PATH, 2, SOFTWARE_HIVE)],
])
def test_without_the_system_hive_of_the_same_system_no_utc(hives):
    findings = profile_findings(partition_index=2)

    assert add_utc_to_local_times(findings, hives) == 0
    for value, extra in by_path(findings).values():
        assert "timestamp_utc" not in extra
        assert extra["timestamp_utc_missing"] == TIME_ZONE_UNKNOWN
        assert "UTC" not in value.replace("no UTC", "")


def test_system_without_the_software_hive_of_the_same_system_no_utc():
    findings = profile_findings(partition_index=2)
    hives = [
        ExportedHive(SYSTEM_PATH, 2, SYSTEM_HIVE),
        ExportedHive("Other/System32/config/SOFTWARE", 2, SOFTWARE_HIVE),
    ]
    # The findings name the SOFTWARE hive of Windows/System32/config, which
    # is not among the hives: SYSTEM is found, its TZI is not
    assert add_utc_to_local_times(findings, hives) == 0
    for value, extra in by_path(findings).values():
        assert extra["timestamp_utc_missing"] == RULE_UNREADABLE
        assert extra["time_zone_key_name"] == "W. Europe Standard Time"
        assert "UTC" not in value.replace("no UTC", "")


def test_ingestion_stores_utc_worked_out_with_the_time_zone(tmp_path, monkeypatch):
    output_dir = tmp_path / "registry"
    (output_dir / "hives").mkdir(parents=True)
    shutil.copyfile(SYSTEM_HIVE, output_dir / "hives" / "p2_SYSTEM.hive")
    shutil.copyfile(SOFTWARE_HIVE, output_dir / "hives" / "p2_SOFTWARE.hive")
    manifest_data = {
        "run_id": "registry-run-187",
        "extracted_hives": [
            {"original_path": SYSTEM_PATH, "local_path": "hives/p2_SYSTEM.hive",
             "filename": "SYSTEM", "partition_index": 2},
            {"original_path": SOFTWARE_PATH, "local_path": "hives/p2_SOFTWARE.hive",
             "filename": "SOFTWARE", "partition_index": 2},
        ],
    }
    inserted = []
    monkeypatch.setattr(
        core.database, "insert_os_indicators",
        lambda conn, evidence_id, records: inserted.extend(records) or len(records),
    )

    result = ingestion.run_registry_ingestion(
        manifest_data=manifest_data,
        evidence_conn=sqlite3.connect(":memory:"),
        evidence_id=1,
        callbacks=Mock(),
        output_dir=output_dir,
        config={"run_id": "registry-run-187"},
    )

    assert result["errors"] == 0
    rows = {
        record["path"]: record for record in inserted
        if record["type"] == "network:profile_last_connected"
    }
    record = rows[f"{PROFILE_1}\\DateLastConnected"]
    assert record["hive"] == SOFTWARE_PATH
    assert record["partition_index"] == 2
    assert record["value"] == "2025-07-01 12:30:15 UTC (local time of the system: 2025-07-01 14:30:15)"
    extra = json.loads(record["extra_json"])
    assert extra["timestamp_local"] == "2025-07-01T14:30:15.250000"
    assert extra["timestamp_utc"] == "2025-07-01T12:30:15.250000+00:00"
    assert extra["time_zone_source"].startswith("SOFTWARE\\")
