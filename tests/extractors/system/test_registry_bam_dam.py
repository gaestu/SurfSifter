"""Registry Reader: BAM and DAM entries of a SYSTEM hive (issue #19).

Most tests read ``tests/fixtures/registry_bam_dam/bam_dam_SYSTEM.hive``, a
small made-up SYSTEM hive (made by ``make_fixture.py`` there), with the real
regipy through ``process_hive_file`` and the rule of ``rules.py``. Fake key
objects cover what the hive does not: names of root keys, lengths of data,
a hex string handed over, a value or a key whose reading fails. The wildcard
and control-set resolution is part of every test that parses a hive.
"""
from __future__ import annotations

import json
import logging
import shutil
import struct
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from extractors.system.registry import ingestion
from extractors.system.registry.parser import CUSTOM_HANDLERS, process_hive_file
from extractors.system.registry.rules import (
    ACTIVITY_MODERATOR,
    APPLICATION_COMPATIBILITY_CACHE,
    REGISTRY_TARGETS,
    get_targets_for_hive,
    target_to_dict,
)

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam" / "bam_dam_SYSTEM.hive"

# The made-up contents of the fixture (fill_hive.pl)
SID_A = "S-1-5-21-1000000001-1000000002-1000000003-1001"
SID_B = "S-1-5-21-1000000001-1000000002-1000000003-1002"
SID_LATIN1 = "S-1-5-21-1000000001-1000000002-1000000003-1003-é"
CMD = "\\Device\\HarddiskVolume3\\Windows\\System32\\cmd.exe"
BAM_A = f"ControlSet001\\Services\\bam\\State\\UserSettings\\{SID_A}"
FT_A = 133666049661234567  # 2024-07-28 01:49:26.1234567
FT_B = 133000000000000000  # 2022-06-18 04:26:40
FT_EDGE = 133666049669999996  # 2024-07-28 01:49:26.9999996
FT_LAST = 2650467743999999999  # the last FILETIME that gives a date
FT_OUT = 2650467744000000000  # the first that does not
KEY_FILETIME = 133000000000000000  # the time of every key of the fixture
LAST_MODIFIED_UTC = "2022-06-18T04:26:40+00:00"


def entry_data(filetime: int = FT_A) -> bytes:
    """24 bytes as winreg-kb gives them: FILETIME, 8 bytes, flag, 2."""
    return struct.pack("<Q", filetime) + bytes(8) + struct.pack("<II", 0, 2)


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


# ---------------------------------------------------------------------------
# The fixture, read with the real regipy
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def fixture_findings():
    problems = []
    findings = process_hive_file(FIXTURE, target_to_dict(ACTIVITY_MODERATOR), problems=problems)
    assert problems == []
    return findings


def by_path(findings) -> dict:
    """Rows by path; a path that two rows share maps to the list of them."""
    rows: dict = {}
    for finding in findings:
        rows.setdefault(finding.path, []).append(finding)
    return rows


def row(findings, path):
    (found,) = by_path(findings)[path]
    return found


def test_fixture_is_small_and_made_up():
    assert FIXTURE.stat().st_size < 100_000
    assert FIXTURE.read_bytes()[:4] == b"regf"


class TestFixtureKeys:
    def test_rows_per_key(self, fixture_findings):
        """Every key that holds entries, and nothing else."""
        counts: dict = {}
        for finding in fixture_findings:
            extra = extra_of(finding)
            key = (finding.name, extra["control_set"], extra["sid"])
            counts[key] = counts.get(key, 0) + 1
        assert counts == {
            # 25 values: Version, SequenceNumber and two "(default)" left out
            ("execution:bam", "ControlSet001", SID_A): 21,
            ("execution:bam", "ControlSet001", SID_B): 1,
            ("execution:bam", "ControlSet001", SID_LATIN1): 1,
            ("execution:dam", "ControlSet001", SID_A): 1,
            ("execution:dam", "ControlSet001", SID_B): 1,
            # bam with and without State
            ("execution:bam", "ControlSet002", SID_A): 2,
        }
        assert len(fixture_findings) == 27

    def test_root_key_that_is_no_control_set_is_not_read(self, fixture_findings):
        assert not [f for f in fixture_findings if "must_not_be_read" in f.path]
        assert not [f for f in fixture_findings if f.path.startswith("Backup")]

    def test_two_control_sets_give_two_rows(self, fixture_findings):
        cs1 = row(fixture_findings, f"{BAM_A}\\{CMD}")
        cs2 = row(fixture_findings, f"ControlSet002\\Services\\bam\\State\\UserSettings\\{SID_A}\\{CMD}")
        assert extra_of(cs1)["control_set"] == "ControlSet001"
        assert extra_of(cs2)["control_set"] == "ControlSet002"
        assert extra_of(cs1)["filetime"] == FT_A
        assert extra_of(cs2)["filetime"] == FT_B

    def test_layout_without_state(self, fixture_findings):
        bam = row(
            fixture_findings,
            f"ControlSet002\\Services\\bam\\UserSettings\\{SID_A}\\\\Device\\HarddiskVolume2\\Windows\\System32\\cmd.exe",
        )
        dam = row(
            fixture_findings,
            f"ControlSet001\\Services\\dam\\UserSettings\\{SID_B}\\\\Device\\HarddiskVolume3\\Windows\\notepad.exe",
        )
        assert bam.name == "execution:bam"
        assert dam.name == "execution:dam"

    def test_dam_entry(self, fixture_findings):
        dam = row(
            fixture_findings,
            f"ControlSet001\\Services\\dam\\State\\UserSettings\\{SID_A}\\\\Device\\HarddiskVolume3\\Windows\\explorer.exe",
        )
        assert dam.name == "execution:dam"
        assert dam.detector_id == "activity_moderator"
        assert dam.provenance == "registry_activity_moderator"
        assert extra_of(dam)["type"] == "execution:dam"


class TestFixtureEntries:
    def test_entry_of_24_bytes(self, fixture_findings):
        finding = row(fixture_findings, f"{BAM_A}\\{CMD}")

        assert finding.name == "execution:bam"
        assert finding.confidence == "0.9"
        # Cut to the second in the value, not rounded
        assert finding.value == f"{CMD} (last: 2024-07-28 01:49:26)"
        assert extra_of(finding) == {
            "type": "execution:bam",
            "executable_path": CMD,
            "sid": SID_A,
            "control_set": "ControlSet001",
            "name_has_replacement_character": False,
            "value_type": "REG_BINARY",
            "data_length": 24,
            "data_inline": False,
            "raw_value": entry_data(FT_A).hex(),
            "raw_value_truncated": False,
            "key_last_modified_filetime": KEY_FILETIME,
            "key_last_modified_utc": LAST_MODIFIED_UTC,
            "filetime": FT_A,
            "time_readable": True,
            # Cut to the microsecond (the float conversion gives .123457)
            "last_run_utc": "2024-07-28T01:49:26.123456+00:00",
        }

    def test_version_sequence_number_and_default_are_left_out(self, fixture_findings):
        names = {extra_of(f)["executable_path"] for f in fixture_findings}
        assert not names & {"Version", "SequenceNumber", "(default)", ""}

    @pytest.mark.parametrize("name", ["len0.exe", "len2.exe", "len4.exe"])
    def test_data_of_at_most_4_bytes_arrives_as_a_number(self, fixture_findings, name):
        extra = extra_of(row(fixture_findings, f"{BAM_A}\\{name}"))

        assert extra["value_type"] == "REG_BINARY"
        assert extra["data_inline"] is True
        assert extra["raw_value"] is None
        assert extra["data_length"] is None
        assert extra["time_readable"] is False
        assert extra["time_unreadable_reason"] == "data_too_short"
        assert extra["filetime"] is None

    def test_data_of_7_bytes(self, fixture_findings):
        finding = row(fixture_findings, f"{BAM_A}\\len7.exe")
        extra = extra_of(finding)

        assert finding.value == "len7.exe"
        assert extra["data_inline"] is False
        assert extra["data_length"] == 7
        assert extra["raw_value"] == "01020304050607"
        assert extra["time_unreadable_reason"] == "data_too_short"
        assert extra["filetime"] is None

    def test_data_of_8_bytes(self, fixture_findings):
        extra = extra_of(row(fixture_findings, f"{BAM_A}\\len8.exe"))

        assert extra["data_length"] == 8
        assert extra["filetime"] == FT_A
        assert extra["last_run_utc"] == "2024-07-28T01:49:26.123456+00:00"

    def test_large_data_is_cut_to_64_bytes(self, fixture_findings):
        extra = extra_of(row(fixture_findings, f"{BAM_A}\\large.exe"))

        assert extra["data_length"] == 300
        assert extra["raw_value"] == (entry_data(FT_A) + bytes(range(40))).hex()
        assert extra["raw_value_truncated"] is True
        assert extra["last_run_utc"] == "2024-07-28T01:49:26.123456+00:00"

    @pytest.mark.parametrize(
        ("name", "filetime", "last_run_utc", "shown"),
        [
            ("ft_one.exe", 1, "1601-01-01T00:00:00+00:00", "1601-01-01 00:00:00"),
            ("ft_edge.exe", FT_EDGE, "2024-07-28T01:49:26.999999+00:00", "2024-07-28 01:49:26"),
            ("ft_last.exe", FT_LAST, "9999-12-31T23:59:59.999999+00:00", "9999-12-31 23:59:59"),
        ],
    )
    def test_time_is_exact_and_cut(self, fixture_findings, name, filetime, last_run_utc, shown):
        finding = row(fixture_findings, f"{BAM_A}\\{name}")
        extra = extra_of(finding)

        assert extra["filetime"] == filetime
        assert extra["last_run_utc"] == last_run_utc
        assert finding.value == f"{name} (last: {shown})"

    @pytest.mark.parametrize(
        ("name", "filetime", "reason"),
        [("ft_zero.exe", 0, "filetime_zero"), ("ft_out_of_range.exe", FT_OUT, "filetime_out_of_range")],
    )
    def test_time_that_cannot_be_read(self, fixture_findings, name, filetime, reason):
        finding = row(fixture_findings, f"{BAM_A}\\{name}")
        extra = extra_of(finding)

        assert finding.value == name
        assert extra["filetime"] == filetime
        assert extra["time_readable"] is False
        assert extra["time_unreadable_reason"] == reason
        assert "last_run_utc" not in extra

    @pytest.mark.parametrize(
        ("name", "value_type", "raw_value", "data_length", "data_inline"),
        [
            # A text that is valid hex of a 24-byte entry is not read as bytes
            ("sz.exe", "REG_SZ", entry_data(FT_A).hex(), None, False),
            ("dword.exe", "REG_DWORD", 5, None, False),
            ("qword.exe", "REG_QWORD", FT_A, None, False),
            ("none.exe", "REG_NONE", entry_data(FT_A).hex(), 24, False),
            ("none_short.exe", "REG_NONE", None, None, True),
            ("multi.exe", "REG_MULTI_SZ", None, None, False),
        ],
    )
    def test_entry_of_another_type(self, fixture_findings, name, value_type, raw_value, data_length, data_inline):
        finding = row(fixture_findings, f"{BAM_A}\\{name}")
        extra = extra_of(finding)

        assert finding.value == name
        assert extra["value_type"] == value_type
        assert extra["time_readable"] is False
        assert extra["time_unreadable_reason"] == "value_not_binary"
        assert extra["filetime"] is None
        assert extra["raw_value"] == raw_value
        assert extra["data_length"] == data_length
        assert extra["data_inline"] is data_inline

    @pytest.mark.parametrize("user, filetime", [("Jörg", FT_A), ("Jürg", FT_B)])
    def test_latin1_names_are_read_with_their_letters(self, fixture_findings, user, filetime):
        # Names in the 1-byte form are read as Latin-1 (#213)
        name = f"\\Device\\HarddiskVolume3\\Users\\{user}\\tool.exe"
        finding = row(fixture_findings, f"{BAM_A}\\{name}")

        assert extra_of(finding)["executable_path"] == name
        assert extra_of(finding)["filetime"] == filetime
        assert extra_of(finding)["name_has_replacement_character"] is False
        assert finding.value.startswith(f"{name} (last: ")

    def test_utf16_name_arrives_as_it_is(self, fixture_findings):
        name = "\\Device\\HarddiskVolume3\\Users\\Пётр\\文件.exe"
        finding = row(fixture_findings, f"{BAM_A}\\{name}")

        assert extra_of(finding)["executable_path"] == name
        assert extra_of(finding)["name_has_replacement_character"] is False
        assert finding.value == f"{name} (last: 2024-07-28 01:49:26)"

    def test_latin1_key_name_is_read_with_its_letter(self, fixture_findings):
        finding = row(
            fixture_findings,
            f"ControlSet001\\Services\\bam\\State\\UserSettings\\{SID_LATIN1}\\latin1_key.exe",
        )

        assert extra_of(finding)["sid"] == SID_LATIN1
        assert extra_of(finding)["name_has_replacement_character"] is False

    def test_no_row_of_the_fixture_has_the_flag(self, fixture_findings):
        assert not [f for f in fixture_findings if extra_of(f)["name_has_replacement_character"]]


# ---------------------------------------------------------------------------
# Ingestion of the fixture
# ---------------------------------------------------------------------------

SYSTEM_PATH = "/Windows/System32/config/SYSTEM"


def manifest_for(output_dir: Path, hive: Path) -> dict:
    (output_dir / "hives").mkdir(parents=True, exist_ok=True)
    shutil.copy(hive, output_dir / "hives" / "p2_SYSTEM.hive")
    return {
        "run_id": "run-19",
        "extracted_hives": [{
            "original_path": SYSTEM_PATH,
            "partition_index": 2,
            "filename": "SYSTEM",
            "logical_hive": "SYSTEM",
            "copy_status": "ok",
            "local_path": "hives/p2_SYSTEM.hive",
        }],
    }


def ingest(manifest, evidence_db, case_context, output_dir, callbacks):
    return ingestion.run_registry_ingestion(
        manifest_data=manifest,
        evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id,
        callbacks=callbacks,
        output_dir=output_dir,
        config={"run_id": "run-19"},
    )


def stored_rows(evidence_db, case_context):
    return evidence_db.execute(
        "SELECT type, name, path, hive, partition_index, provenance, run_id, extra_json "
        "FROM os_indicators WHERE evidence_id = ? ORDER BY id",
        (case_context.evidence_id,),
    ).fetchall()


def test_ingestion_of_the_fixture(tmp_path, evidence_db, case_context):
    output_dir = tmp_path / "registry"
    callbacks = Mock()

    result = ingest(manifest_for(output_dir, FIXTURE), evidence_db, case_context, output_dir, callbacks)

    assert result == {"inserted": 27, "errors": 0}
    callbacks.on_error.assert_not_called()
    rows = stored_rows(evidence_db, case_context)
    assert len(rows) == 27
    assert {(r[3], r[4], r[5], r[6]) for r in rows} == {
        (SYSTEM_PATH, 2, "registry_activity_moderator", "run-19"),
    }
    assert sorted({r[0] for r in rows}) == ["execution:bam", "execution:dam"]
    assert all(r[0] == r[1] for r in rows)
    cmd = [r for r in rows if r[2] == f"{BAM_A}\\{CMD}"]
    assert len(cmd) == 1
    assert json.loads(cmd[0][7])["last_run_utc"] == "2024-07-28T01:49:26.123456+00:00"


def damaged_copy(tmp_path: Path, value_name: bytes) -> Path:
    """A copy of the fixture with the signature of one value record broken."""
    data = bytearray(FIXTURE.read_bytes())
    assert data.count(value_name) == 1
    position = data.find(value_name)
    # vk record: "vk", name length, data size, data offset, type, flags,
    # padding (20 bytes), then the name
    assert data[position - 20:position - 18] == b"vk"
    data[position - 20:position - 18] = b"xx"
    damaged = tmp_path / "damaged_SYSTEM.hive"
    damaged.write_bytes(bytes(data))
    return damaged


def test_damaged_value_record_is_reported(tmp_path, evidence_db, case_context):
    output_dir = tmp_path / "registry"
    callbacks = Mock()
    hive = damaged_copy(tmp_path, b"len7.exe")

    result = ingest(manifest_for(output_dir, hive), evidence_db, case_context, output_dir, callbacks)

    # The 4 entries before the damaged record and the 6 of the other keys
    assert result == {"inserted": 10, "errors": 1}
    callbacks.on_error.assert_called_once_with(
        f"BAM/DAM key {BAM_A} of {SYSTEM_PATH} (partition 2): "
        "8 of its 25 values could be read; the other 17 were not read, and entries among them may be missing"
    )
    names = [json.loads(r[7])["executable_path"] for r in stored_rows(evidence_db, case_context)
             if r[2].startswith(BAM_A + "\\")]
    assert names == [CMD, "len0.exe", "len2.exe", "len4.exe"]
    summary = json.loads((output_dir / "ingestion_registry.json").read_text())
    assert len(summary["errors"]) == 1


def test_damaged_value_record_ends_the_ingestion_partial(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    output_dir = tmp_path / "registry"
    manifest = manifest_for(output_dir, damaged_copy(tmp_path, b"len7.exe"))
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
    assert len(stored_rows(evidence_db, case_context)) == 10


# ---------------------------------------------------------------------------
# Cancel (#190)
# ---------------------------------------------------------------------------

def test_a_cancel_before_the_analysis_writes_no_finding(tmp_path, evidence_db, case_context):
    output_dir = tmp_path / "registry"
    callbacks = Mock(is_cancelled=Mock(return_value=True))

    result = ingest(manifest_for(output_dir, FIXTURE), evidence_db, case_context, output_dir, callbacks)

    assert result == {"inserted": 0, "errors": 0}
    assert stored_rows(evidence_db, case_context) == []
    summary = json.loads((output_dir / "ingestion_registry.json").read_text())
    assert (summary["cancelled"], summary["hives_processed"]) == (True, 0)


def test_a_cancel_during_the_analysis_stops_it_and_writes_no_finding(
    tmp_path, evidence_db, case_context, monkeypatch,
):
    output_dir = tmp_path / "registry"
    callbacks = Mock(is_cancelled=Mock(return_value=False))
    analysed: list = []

    def analyse_then_cancel(hive_path, target, problems=None):
        analysed.append(target.get("name"))
        callbacks.is_cancelled.return_value = True
        return process_hive_file(hive_path, target, problems=problems)

    monkeypatch.setattr(ingestion, "process_hive_file", analyse_then_cancel)

    result = ingest(manifest_for(output_dir, FIXTURE), evidence_db, case_context, output_dir, callbacks)

    # The first matching target was analysed, no other one
    assert len(analysed) == 1
    assert result["inserted"] == 0
    assert stored_rows(evidence_db, case_context) == []


def test_a_cancelled_ingestion_ends_cancelled_and_keeps_the_earlier_findings(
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
    registry = extractor_registry.get("system_registry")
    first = registry.run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, config, Mock(is_cancelled=Mock(return_value=False)),
    )
    assert first.status == "success"

    result = registry.run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, config, Mock(is_cancelled=Mock(return_value=True)),
    )

    assert result.status == "cancelled"
    assert len(stored_rows(evidence_db, case_context)) == 27


# ---------------------------------------------------------------------------
# Rule
# ---------------------------------------------------------------------------

class TestRule:
    def test_target_is_listed_for_the_system_hive(self):
        assert ACTIVITY_MODERATOR in REGISTRY_TARGETS
        assert ACTIVITY_MODERATOR in get_targets_for_hive("SYSTEM")
        assert [a.hive for a in ACTIVITY_MODERATOR.actions] == ["SYSTEM"]
        assert "**/Windows/System32/config/SYSTEM" in ACTIVITY_MODERATOR.paths

    def test_four_keys_with_a_known_handler(self):
        keys = ACTIVITY_MODERATOR.actions[0].keys
        assert {(k.path, k.indicator) for k in keys} == {
            ("*\\Services\\bam\\State\\UserSettings\\*", "execution:bam"),
            ("*\\Services\\bam\\UserSettings\\*", "execution:bam"),
            ("*\\Services\\dam\\State\\UserSettings\\*", "execution:dam"),
            ("*\\Services\\dam\\UserSettings\\*", "execution:dam"),
        }
        assert {k.custom_handler for k in keys} == {"bam_dam"}
        assert "bam_dam" in CUSTOM_HANDLERS

    def test_handler_is_kept_in_the_dict_form(self):
        keys = target_to_dict(ACTIVITY_MODERATOR)["actions"][0]["keys"]
        assert [k["custom_handler"] for k in keys] == ["bam_dam"] * 4

    def test_other_system_rules_stay_on_control_set_001(self):
        # The AppCompatCache rule reads every control set as well (#18)
        every_control_set = (ACTIVITY_MODERATOR, APPLICATION_COMPATIBILITY_CACHE)
        for target in get_targets_for_hive("SYSTEM"):
            if any(target is other for other in every_control_set):
                continue
            for action in target.actions:
                for key in action.keys:
                    assert key.path.startswith("ControlSet001\\"), key.path


# ---------------------------------------------------------------------------
# Fake key objects: what the fixture does not hold
# ---------------------------------------------------------------------------

FAKE_SID = "S-1-5-21-1111111111-2222222222-3333333333-1001"


class FakeValue:
    def __init__(self, name, value, value_type="REG_BINARY"):
        self.name = name
        self.value = value
        self.value_type = value_type


class FailingValue:
    """A value whose data cannot be got (stands for an error in the handler)."""
    name = "\\Device\\HarddiskVolume3\\broken.exe"
    value_type = "REG_BINARY"

    @property
    def value(self):
        raise ValueError("broken value")


class FakeKey:
    """A key as regipy gives it: the time a FILETIME number, values_count."""

    def __init__(self, name, subkeys=(), values=(), values_count=None, fail_after=None):
        self.name = name
        self._subkeys = list(subkeys)
        self._values = list(values)
        self.values_count = len(self._values) if values_count is None else values_count
        self._fail_after = fail_after
        self.header = SimpleNamespace(last_modified=KEY_FILETIME)

    def iter_subkeys(self):
        return iter(self._subkeys)

    def iter_values(self, **kwargs):
        for number, value in enumerate(self._values):
            if self._fail_after is not None and number == self._fail_after:
                raise RuntimeError("bad value list")
            yield value


class FakeHive:
    def __init__(self, *top_keys):
        self.root = FakeKey("ROOT", top_keys)

    def get_key(self, path):
        raise LookupError(path)


def bam_key(sid_key: FakeKey, cs: str = "ControlSet001") -> FakeHive:
    user_settings = FakeKey("UserSettings", [sid_key])
    services = FakeKey("Services", [FakeKey("bam", [FakeKey("State", [user_settings])])])
    return FakeHive(FakeKey(cs, [services]))


@pytest.fixture
def parse(monkeypatch):
    """Run the rule of ``rules.py`` on a fake SYSTEM hive; (findings, problems)."""
    import regipy.registry

    def run(hive: FakeHive):
        monkeypatch.setattr(regipy.registry, "RegistryHive", lambda path: hive)
        problems = []
        findings = process_hive_file(Path("SYSTEM.hive"), target_to_dict(ACTIVITY_MODERATOR), problems=problems)
        return findings, problems

    return run


def one_entry(*values, **key_kwargs) -> FakeHive:
    return bam_key(FakeKey(FAKE_SID, values=values, **key_kwargs))


class TestControlSetNames:
    @pytest.mark.parametrize(
        "name", ["CurrentControlSet", "ControlSet1", "ControlSet0001", "Setup", "ControlSet001\n"],
    )
    def test_key_not_named_like_a_control_set_is_not_read(self, parse, name):
        findings, problems = parse(bam_key(FakeKey(FAKE_SID, values=[FakeValue(CMD, entry_data())]), cs=name))

        assert findings == []
        assert problems == []

    @pytest.mark.parametrize("name", ["ControlSet003", "controlset002"])
    def test_key_named_like_a_control_set_is_read(self, parse, name):
        findings, _ = parse(bam_key(FakeKey(FAKE_SID, values=[FakeValue(CMD, entry_data())]), cs=name))

        assert [extra_of(f)["control_set"] for f in findings] == [name]


class TestFakeData:
    @pytest.mark.parametrize(
        ("length", "truncated"), [(24, False), (64, False), (65, True), (100_000, True)],
    )
    def test_raw_value_holds_at_most_64_bytes(self, parse, length, truncated):
        data = (entry_data() + bytes(range(256)) * (length // 256 + 1))[:length]

        findings, _ = parse(one_entry(FakeValue(CMD, data)))

        extra = extra_of(findings[0])
        assert extra["data_length"] == length
        assert extra["raw_value"] == data[:64].hex()
        assert extra["raw_value_truncated"] is truncated
        # The time is read from the first 8 bytes whatever the length
        assert extra["last_run_utc"] == "2024-07-28T01:49:26.123456+00:00"
        assert len(findings[0].extra_json) < 1000

    def test_long_text_of_another_type_is_cut(self, parse):
        findings, _ = parse(one_entry(FakeValue(CMD, "x" * 500, "REG_SZ")))

        extra = extra_of(findings[0])
        assert extra["raw_value"] == "x" * 128
        assert extra["raw_value_truncated"] is True
        assert extra["time_unreadable_reason"] == "value_not_binary"

    def test_hex_string_is_read_as_bytes(self, parse):
        # With trim_values=True regipy would hand over a hex string
        data = entry_data() + bytes(100)

        findings, _ = parse(one_entry(FakeValue(CMD, data.hex())))

        extra = extra_of(findings[0])
        assert extra["data_length"] == 124
        assert extra["raw_value"] == data[:64].hex()
        assert extra["raw_value_truncated"] is True
        assert extra["filetime"] == FT_A

    def test_string_that_is_not_hex(self, parse):
        text = "not hex " * 100

        findings, _ = parse(one_entry(FakeValue(CMD, text)))

        extra = extra_of(findings[0])
        assert extra["time_unreadable_reason"] == "data_not_readable"
        assert extra["raw_value"] == text[:128]
        assert extra["raw_value_truncated"] is True
        assert extra["data_length"] is None

    def test_key_time_that_is_no_number(self, parse):
        sid_key = FakeKey(FAKE_SID, values=[FakeValue(CMD, entry_data())])
        sid_key.header = SimpleNamespace(last_modified=None)

        findings, _ = parse(bam_key(sid_key))

        extra = extra_of(findings[0])
        assert extra["key_last_modified_filetime"] is None
        assert extra["key_last_modified_utc"] is None


class TestValuesThatCannotBeRead:
    def test_error_in_one_value_keeps_the_others(self, parse):
        findings, problems = parse(one_entry(
            FakeValue("before.exe", entry_data()),
            FailingValue(),
            FakeValue("after.exe", entry_data()),
        ))

        assert [extra_of(f)["executable_path"] for f in findings] == ["before.exe", "after.exe"]
        assert [(p.subject, p.detail) for p in problems] == [(
            f"BAM/DAM key ControlSet001\\Services\\bam\\State\\UserSettings\\{FAKE_SID}",
            "value '\\\\Device\\\\HarddiskVolume3\\\\broken.exe' could not be processed "
            "(ValueError: broken value); no row was made for it",
        )]

    def test_reading_that_stops_keeps_what_was_read(self, parse):
        findings, problems = parse(one_entry(
            FakeValue("one.exe", entry_data()),
            FakeValue("two.exe", entry_data()),
            FakeValue("three.exe", entry_data()),
            fail_after=2,
        ))

        assert [extra_of(f)["executable_path"] for f in findings] == ["one.exe", "two.exe"]
        assert [p.detail for p in problems] == [
            "reading its values stopped after 2 of 3 (RuntimeError: bad value list); "
            "the others were not read, and entries among them may be missing"
        ]

    def test_fewer_values_than_the_key_has(self, parse):
        findings, problems = parse(one_entry(FakeValue("one.exe", entry_data()), values_count=4))

        assert len(findings) == 1
        assert [p.detail for p in problems] == [
            "1 of its 4 values could be read; the other 3 were not read, and entries among them may be missing"
        ]

    def test_without_a_list_the_problem_is_only_logged(self, monkeypatch, caplog):
        import regipy.registry

        hive = one_entry(FakeValue("one.exe", entry_data()), values_count=4)
        monkeypatch.setattr(regipy.registry, "RegistryHive", lambda path: hive)

        with caplog.at_level(logging.WARNING, logger="surfsifter"):
            findings = process_hive_file(Path("SYSTEM.hive"), target_to_dict(ACTIVITY_MODERATOR))

        assert len(findings) == 1
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert [r.getMessage() for r in warnings] == [
            f"BAM/DAM key ControlSet001\\Services\\bam\\State\\UserSettings\\{FAKE_SID}: "
            "1 of its 4 values could be read; the other 3 were not read, and entries among them may be missing"
        ]
