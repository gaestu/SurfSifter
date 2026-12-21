"""Registry Reader: AppCompatCache (ShimCache) entries of a SYSTEM hive
(issue #18).

Most tests read ``tests/fixtures/registry_bam_dam/shimcache_SYSTEM.hive``, a
small made-up SYSTEM hive (``tests/fixtures/registry_artifacts.py`` lists
what it holds; ``make_fixture.py`` writes it), with the real regipy through
``process_hive_file`` and the rule of ``rules.py``. Fake key objects cover
what the hive does not. The layouts of the value have their own tests
(``test_registry_shimcache_format.py``).
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from extractors.system.registry import ingestion
from extractors.system.registry.parser import CUSTOM_HANDLERS, process_hive_file
from extractors.system.registry.rules import (
    APPLICATION_COMPATIBILITY_CACHE,
    REGISTRY_TARGETS,
    get_targets_for_hive,
    target_to_dict,
)
from tests.fixtures.registry_artifacts import (
    FT_A,
    FT_A_UTC,
    FT_B,
    FT_B_UTC,
    WIN10_PACKAGE,
    WIN10_PROGRAM,
    WIN10_SECOND,
    WIN7_FIRST,
    WIN7_SECOND,
    XP_FIRST,
    XP_SECOND,
    win10_cache_value,
)

FIXTURE = (
    Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam" / "shimcache_SYSTEM.hive"
)
KEY_FILETIME = 133000000000000000  # the time of every key of the fixture
KEY_UTC = "2022-06-18T04:26:40+00:00"
SESSION_MANAGER = "Control\\Session Manager"
CACHE_KEY = f"{SESSION_MANAGER}\\AppCompatCache"
TYPE = "presence:shimcache"


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


@pytest.fixture(scope="module")
def parsed():
    problems = []
    findings = process_hive_file(
        FIXTURE, target_to_dict(APPLICATION_COMPATIBILITY_CACHE), problems=problems
    )
    return findings, problems


@pytest.fixture(scope="module")
def findings(parsed):
    return parsed[0]


def of_control_set(findings, control_set):
    return [f for f in findings if extra_of(f)["control_set"] == control_set]


# ---------------------------------------------------------------------------
# The fixture, read with the real regipy
# ---------------------------------------------------------------------------

class TestRows:
    def test_one_row_per_entry_of_every_control_set(self, findings):
        assert [(extra_of(f)["control_set"], extra_of(f)["position"], f.value) for f in findings] == [
            ("ControlSet001", 0, WIN10_PROGRAM),
            ("ControlSet001", 1, WIN10_PACKAGE),
            ("ControlSet001", 2, WIN10_SECOND),
            ("ControlSet002", 0, WIN7_FIRST),
            ("ControlSet002", 1, WIN7_SECOND),
            # Windows XP: the order of the LRU array, the second slot first
            ("ControlSet003", 0, XP_SECOND),
            ("ControlSet003", 1, XP_FIRST),
        ]

    def test_type_and_provenance(self, findings):
        assert {f.name for f in findings} == {TYPE}
        assert {f.provenance for f in findings} == {"registry_application_compatibility_cache"}
        assert {f.detector_id for f in findings} == {"application_compatibility_cache"}
        assert {f.confidence for f in findings} == {"0.9"}

    def test_path_is_the_value_of_the_control_set(self, findings):
        assert [f.path for f in findings] == (
            [f"ControlSet001\\{CACHE_KEY}\\AppCompatCache"] * 3
            + [f"ControlSet002\\{CACHE_KEY}\\AppCompatCache"] * 2
            + [f"ControlSet003\\{SESSION_MANAGER}\\AppCompatibility\\AppCompatCache"] * 2
        )

    def test_whole_extra_of_a_windows_10_program(self, findings):
        assert extra_of(findings[0]) == {
            "type": TYPE,
            "program_path": WIN10_PROGRAM,
            "position": 0,
            "control_set": "ControlSet001",
            "layout": "Windows 10 / 11",
            "entry_offset": 0x34,
            "file_modified_filetime": FT_A,
            # Cut to the microsecond, not rounded
            "file_modified_utc": FT_A_UTC,
            "time_readable": True,
            "executed_flag": None,
            "insert_flags": None,
            "shim_flags": None,
            "file_size": None,
            "slot": None,
            "package": None,
            "checksum_ok": True,
            "path_has_replacement_character": False,
            "key_last_modified_filetime": KEY_FILETIME,
            "key_last_modified_utc": KEY_UTC,
        }

    def test_packaged_app_is_kept_without_a_time(self, findings):
        extra = extra_of(findings[1])

        assert findings[1].value == WIN10_PACKAGE
        assert extra["file_modified_filetime"] == 0
        assert extra["file_modified_utc"] is None
        assert extra["time_readable"] is False
        assert extra["time_unreadable_reason"] == "filetime_zero"

    def test_windows_7_has_the_executed_flag(self, findings):
        first, second = (extra_of(f) for f in of_control_set(findings, "ControlSet002"))

        assert first["layout"] == second["layout"] == "Windows 7 / Server 2008 R2 (64 bit)"
        assert (first["executed_flag"], first["insert_flags"], first["shim_flags"]) == (True, 2, 0)
        assert (second["executed_flag"], second["insert_flags"], second["shim_flags"]) == (False, 0, 1)
        assert (first["file_modified_utc"], second["file_modified_utc"]) == (FT_A_UTC, FT_B_UTC)
        assert first["checksum_ok"] is None

    def test_windows_xp_has_size_update_time_and_slot(self, findings):
        first, second = (extra_of(f) for f in of_control_set(findings, "ControlSet003"))

        assert first["layout"] == "Windows XP (32 bit)"
        assert (first["slot"], first["file_size"]) == (1, 2048)
        assert (first["file_modified_utc"], first["last_update_utc"]) == (FT_A_UTC, FT_B_UTC)
        assert (first["file_modified_filetime"], first["last_update_filetime"]) == (FT_A, FT_B)
        assert (second["slot"], second["file_size"]) == (0, 114688)
        assert first["executed_flag"] is None

    def test_other_layouts_have_no_update_time(self, findings):
        assert "last_update_utc" not in extra_of(findings[0])
        assert "last_update_utc" not in extra_of(of_control_set(findings, "ControlSet002")[0])

    def test_key_that_is_no_control_set_is_not_read(self, findings):
        """``Select`` holds the same value as ``ControlSet001``."""
        assert {extra_of(f)["control_set"] for f in findings} == {
            "ControlSet001", "ControlSet002", "ControlSet003",
        }

    def test_extra_is_the_same_on_every_run(self):
        first = process_hive_file(FIXTURE, target_to_dict(APPLICATION_COMPATIBILITY_CACHE))
        second = process_hive_file(FIXTURE, target_to_dict(APPLICATION_COMPATIBILITY_CACHE))

        assert [(f.value, f.path, f.extra_json) for f in first] == [
            (f.value, f.path, f.extra_json) for f in second
        ]


class TestReports:
    def test_what_is_reported(self, parsed):
        _findings, problems = parsed

        assert [(p.subject, p.detail) for p in problems] == [
            (
                f"AppCompatCache key ControlSet004\\{CACHE_KEY}",
                "value 'AppCompatCache' is no binary data (type REG_SZ); no entry was read",
            ),
            (
                f"AppCompatCache key ControlSet006\\{CACHE_KEY}",
                "value 'AppCompatCache': the layout is not known (the value has 64 bytes "
                "and starts with 0102030405060708); no entry was read",
            ),
        ]

    def test_key_without_the_value_is_not_reported(self, parsed):
        _findings, problems = parsed

        assert not [p for p in problems if "ControlSet005" in p.subject]


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------

class TestRule:
    def test_target_is_a_system_target(self):
        assert APPLICATION_COMPATIBILITY_CACHE in REGISTRY_TARGETS
        assert APPLICATION_COMPATIBILITY_CACHE in get_targets_for_hive("SYSTEM")
        assert [a.hive for a in APPLICATION_COMPATIBILITY_CACHE.actions] == ["SYSTEM"]
        assert "**/Windows/System32/config/SYSTEM" in APPLICATION_COMPATIBILITY_CACHE.paths

    def test_both_keys_with_a_known_handler(self):
        keys = APPLICATION_COMPATIBILITY_CACHE.actions[0].keys

        assert [(k.path, k.indicator, k.custom_handler) for k in keys] == [
            ("*\\Control\\Session Manager\\AppCompatCache", TYPE, "shimcache"),
            ("*\\Control\\Session Manager\\AppCompatibility", TYPE, "shimcache"),
        ]
        assert "shimcache" in CUSTOM_HANDLERS

    def test_type_does_not_claim_an_execution(self):
        """An entry shows that the file was present (#18)."""
        for key in APPLICATION_COMPATIBILITY_CACHE.actions[0].keys:
            assert not key.indicator.startswith("execution:")

    def test_handler_is_kept_in_the_dict_form(self):
        keys = target_to_dict(APPLICATION_COMPATIBILITY_CACHE)["actions"][0]["keys"]

        assert [k["custom_handler"] for k in keys] == ["shimcache", "shimcache"]


# ---------------------------------------------------------------------------
# Ingestion of the fixture
# ---------------------------------------------------------------------------

SYSTEM_PATH = "/Windows/System32/config/SYSTEM"


def manifest_for(output_dir: Path, hive: Path) -> dict:
    (output_dir / "hives").mkdir(parents=True, exist_ok=True)
    shutil.copy(hive, output_dir / "hives" / "p2_SYSTEM.hive")
    return {
        "run_id": "run-18",
        "extracted_hives": [{
            "original_path": SYSTEM_PATH,
            "partition_index": 2,
            "filename": "SYSTEM",
            "logical_hive": "SYSTEM",
            "copy_status": "ok",
            "local_path": "hives/p2_SYSTEM.hive",
        }],
    }


def stored_rows(evidence_db, case_context):
    return evidence_db.execute(
        "SELECT type, name, value, path, hive, partition_index, provenance, run_id, "
        "detected_at_utc, extra_json "
        "FROM os_indicators WHERE evidence_id = ? AND type = ? ORDER BY id",
        (case_context.evidence_id, TYPE),
    ).fetchall()


def test_ingestion_stores_the_rows_and_reports_what_it_could_not_read(
    tmp_path, evidence_db, case_context,
):
    output_dir = tmp_path / "registry"
    callbacks = Mock()

    result = ingestion.run_registry_ingestion(
        manifest_data=manifest_for(output_dir, FIXTURE),
        evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id,
        callbacks=callbacks,
        output_dir=output_dir,
        config={"run_id": "run-18"},
    )

    rows = stored_rows(evidence_db, case_context)
    assert len(rows) == 7
    assert result == {"inserted": 7, "errors": 2}
    assert {(r[0], r[1], r[4], r[5], r[6], r[7], r[8]) for r in rows} == {
        (TYPE, TYPE, SYSTEM_PATH, 2, "registry_application_compatibility_cache", "run-18", None),
    }
    assert [r[2] for r in rows][:3] == [WIN10_PROGRAM, WIN10_PACKAGE, WIN10_SECOND]
    assert json.loads(rows[0][9])["file_modified_utc"] == FT_A_UTC
    reported = [call.args[0] for call in callbacks.on_error.call_args_list]
    assert reported == [
        f"AppCompatCache key ControlSet004\\{CACHE_KEY} of {SYSTEM_PATH} (partition 2): "
        "value 'AppCompatCache' is no binary data (type REG_SZ); no entry was read",
        f"AppCompatCache key ControlSet006\\{CACHE_KEY} of {SYSTEM_PATH} (partition 2): "
        "value 'AppCompatCache': the layout is not known (the value has 64 bytes and "
        "starts with 0102030405060708); no entry was read",
    ]


def test_what_could_not_be_read_ends_the_ingestion_partial(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    output_dir = tmp_path / "registry"
    manifest = manifest_for(output_dir, FIXTURE)
    (output_dir / "manifest.json").write_text(json.dumps(manifest))
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }

    result = extractor_registry.get("system_registry").run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, config, Mock(),
    )

    assert result.status == "partial"
    assert len(stored_rows(evidence_db, case_context)) == 7


# ---------------------------------------------------------------------------
# Fake key objects: what the fixture does not hold
# ---------------------------------------------------------------------------

class FakeValue:
    def __init__(self, name, value, value_type="REG_BINARY"):
        self.name = name
        self.value = value
        self.value_type = value_type


class FakeKey:
    def __init__(self, name, subkeys=(), values=(), last_modified=KEY_FILETIME):
        self.name = name
        self._subkeys = list(subkeys)
        self._values = list(values)
        self.values_count = len(self._values)
        self.subkey_count = len(self._subkeys)
        self.header = SimpleNamespace(last_modified=last_modified)

    def iter_subkeys(self):
        return iter(self._subkeys)

    def iter_values(self, **kwargs):
        return iter(self._values)


class FakeHive:
    def __init__(self, *top_keys):
        self.root = FakeKey("ROOT", top_keys)


def cache_hive(*values, control_set="ControlSet001", key_name="AppCompatCache", **key_kwargs):
    cache = FakeKey(key_name, values=values, **key_kwargs)
    return FakeHive(FakeKey(control_set, [FakeKey("Control", [FakeKey("Session Manager", [cache])])]))


@pytest.fixture
def parse(monkeypatch):
    """Run the rule of ``rules.py`` on a fake SYSTEM hive; (findings, problems)."""
    import regipy.registry

    def run(hive: FakeHive):
        monkeypatch.setattr(regipy.registry, "RegistryHive", lambda path: hive)
        problems = []
        found = process_hive_file(
            Path("SYSTEM.hive"), target_to_dict(APPLICATION_COMPATIBILITY_CACHE), problems=problems,
        )
        return found, problems

    return run


class TestFakeKeys:
    @pytest.mark.parametrize(
        "name", ["CurrentControlSet", "ControlSet1", "ControlSet0001", "Select", "ControlSet001\n"],
    )
    def test_key_not_named_like_a_control_set_is_not_read(self, parse, name):
        found, problems = parse(cache_hive(
            FakeValue("AppCompatCache", win10_cache_value()), control_set=name,
        ))

        assert (found, problems) == ([], [])

    def test_name_of_the_value_is_compared_without_case(self, parse):
        found, problems = parse(cache_hive(FakeValue("APPCOMPATCACHE", win10_cache_value())))

        assert problems == []
        assert len(found) == 3
        assert found[0].path == f"ControlSet001\\{CACHE_KEY}\\APPCOMPATCACHE"

    def test_other_values_of_the_key_give_no_row(self, parse):
        found, problems = parse(cache_hive(
            FakeValue("CacheMainSdb", b"\x01" * 400), FakeValue("SdbTime", win10_cache_value()),
        ))

        assert (found, problems) == ([], [])

    def test_data_kept_in_the_value_record_is_read_as_its_4_bytes(self, parse):
        """regipy hands data of at most 4 bytes over as a number."""
        found, problems = parse(cache_hive(FakeValue("AppCompatCache", 0x34)))

        assert found == []
        assert [p.detail for p in problems] == [
            "value 'AppCompatCache': the layout is not known (the value has 4 bytes "
            "and starts with 34000000); no entry was read"
        ]

    def test_key_without_a_time(self, parse):
        found, _problems = parse(cache_hive(
            FakeValue("AppCompatCache", win10_cache_value()), last_modified=None,
        ))

        extra = extra_of(found[0])
        assert (extra["key_last_modified_filetime"], extra["key_last_modified_utc"]) == (None, None)

    def test_time_after_the_last_date_is_stored_as_its_number(self, parse):
        from tests.fixtures.registry_artifacts import tagged_entry, tagged_value

        out_of_range = 2650467744000000000  # the first FILETIME after 9999-12-31
        value = tagged_value(0x34, [tagged_entry(b"10ts", WIN10_PROGRAM, out_of_range, win10=True)])

        found, problems = parse(cache_hive(FakeValue("AppCompatCache", value)))

        extra = extra_of(found[0])
        assert problems == []
        assert extra["file_modified_filetime"] == out_of_range
        assert extra["file_modified_utc"] is None
        assert (extra["time_readable"], extra["time_unreadable_reason"]) == (
            False, "filetime_out_of_range",
        )

    def test_second_value_of_the_name_is_reported_and_the_first_read(self, parse):
        found, problems = parse(cache_hive(
            FakeValue("AppCompatCache", win10_cache_value()),
            FakeValue("appcompatcache", b"\x01" * 64),
        ))

        assert len(found) == 3
        assert [p.detail for p in problems] == [
            "has 2 values named 'AppCompatCache'; the first was read"
        ]

    def test_path_that_is_no_utf16_keeps_its_bytes(self, parse):
        import binascii
        import struct

        from tests.fixtures.registry_artifacts import FT_A, tagged_value

        body = struct.pack("<H", 4) + b"\x41\x00\x00\xd8" + struct.pack("<QI", FT_A, 0)
        entry = b"10ts" + struct.pack("<II", binascii.crc32(body) & 0xFFFFFFFF, len(body)) + body

        found, problems = parse(cache_hive(FakeValue("AppCompatCache", tagged_value(0x34, [entry]))))

        extra = extra_of(found[0])
        assert problems == []
        assert (found[0].value, extra["path_has_replacement_character"]) == ("A\ufffd", True)
        assert extra["program_path_hex"] == "410000d8"
        assert "package_hex" not in extra

    def test_path_that_is_utf16_has_no_hex(self, parse):
        found, _problems = parse(cache_hive(FakeValue("AppCompatCache", win10_cache_value())))

        assert "program_path_hex" not in extra_of(found[0])

    def test_many_entries_that_cannot_be_read_give_a_limited_number_of_reports(self, parse):
        """A crafted value can hold an unreadable entry every 12 bytes."""
        import struct

        from extractors.system.registry import parser
        from tests.fixtures.registry_artifacts import tagged_value

        empty = b"10ts" + struct.pack("<II", 0, 0)
        value = tagged_value(0x34, [empty] * 500)

        found, problems = parse(cache_hive(FakeValue("AppCompatCache", value)))

        assert found == []
        assert len(problems) == parser._SHIMCACHE_MAX_REPORTS + 1
        assert problems[0].detail.startswith("value 'AppCompatCache': entry 0 at offset 52 ")
        assert problems[-1].detail == (
            f"value 'AppCompatCache': {500 - parser._SHIMCACHE_MAX_REPORTS:d} more reports "
            f"about its entries are not listed"
        )

    def test_rows_of_a_hive_stop_at_the_limit(self, parse, monkeypatch):
        """A crafted hive: many control set keys, each with a full value."""
        from extractors.system.registry import parser

        monkeypatch.setattr(parser, "_SHIMCACHE_MAX_ROWS", 5)
        hive = FakeHive(*[
            FakeKey(f"ControlSet{n:03d}", [FakeKey("Control", [FakeKey("Session Manager", [
                FakeKey("AppCompatCache", values=[FakeValue("AppCompatCache", win10_cache_value())]),
            ])])])
            for n in range(1, 5)
        ])

        found, problems = parse(hive)

        # 3 entries per value: the second value is cut, the others not read
        assert len(found) == 5
        assert [extra_of(f)["control_set"] for f in found] == (
            ["ControlSet001"] * 3 + ["ControlSet002"] * 2
        )
        assert [(p.subject, p.detail) for p in problems] == [
            (
                f"AppCompatCache key ControlSet002\\{CACHE_KEY}",
                "value 'AppCompatCache': reading stopped after 2 of its 3 entries, the hive "
                "gave 5 entries; the other entries are missing",
            ),
            (
                f"AppCompatCache key ControlSet003\\{CACHE_KEY}",
                "value 'AppCompatCache' was not read: the hive gave 5 entries before it; "
                "its entries are missing",
            ),
            (
                f"AppCompatCache key ControlSet004\\{CACHE_KEY}",
                "value 'AppCompatCache' was not read: the hive gave 5 entries before it; "
                "its entries are missing",
            ),
        ]

    def test_a_value_that_ends_at_the_limit_is_not_reported(self, parse, monkeypatch):
        from extractors.system.registry import parser

        monkeypatch.setattr(parser, "_SHIMCACHE_MAX_ROWS", 3)

        found, problems = parse(cache_hive(FakeValue("AppCompatCache", win10_cache_value())))

        assert (len(found), problems) == (3, [])

    def test_entries_read_before_a_damaged_one_are_kept(self, parse):
        found, problems = parse(cache_hive(FakeValue("AppCompatCache", win10_cache_value()[:-5])))

        assert [f.value for f in found] == [WIN10_PROGRAM, WIN10_PACKAGE]
        assert len(problems) == 1
        assert problems[0].subject == f"AppCompatCache key ControlSet001\\{CACHE_KEY}"
        assert problems[0].detail.startswith("value 'AppCompatCache': entry 2 at offset ")
