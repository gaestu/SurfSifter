"""Registry Reader: Shellbags of an ``NTUSER.DAT`` and a ``UsrClass.dat``
(issue #17).

Most tests read ``tests/fixtures/registry_bam_dam/shellbags_USER.hive``, a
small made-up hive with the BagMRU keys of both kinds of hive
(``tests/fixtures/registry_artifacts.py`` lists what it holds;
``make_fixture.py`` writes it), with the real regipy through
``process_hive_file`` and the rules of ``rules.py``. Fake key objects cover
what the hive does not: keys with different times, a deep tree, lists that
cannot be read. The decoding of an item has its own tests
(``test_registry_shellbags_items.py``).
"""
from __future__ import annotations

import json
import shutil
import struct
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from extractors.system.registry import ingestion, parser, shellbags
from extractors.system.registry.parser import CUSTOM_HANDLERS, process_hive_file
from extractors.system.registry.rules import (
    REGISTRY_TARGETS,
    SHELLBAGS_NTUSER,
    SHELLBAGS_USRCLASS,
    get_targets_for_hive,
    target_to_dict,
)
from tests.fixtures.registry_artifacts import (
    ITEM_ACCESSED,
    ITEM_ACCESSED_UTC,
    ITEM_CREATED,
    ITEM_CREATED_UTC,
    ITEM_MODIFIED,
    ITEM_MODIFIED_UTC,
    PICTURES,
    UNREADABLE_ITEM,
    fat_time,
    folder_item,
    item_list,
    mru_list,
    root_folder_item,
    volume_item,
)

FIXTURE = (
    Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam" / "shellbags_USER.hive"
)
KEY_FILETIME = 133000000000000000  # the time of every key of the fixture
KEY_UTC = "2022-06-18T04:26:40+00:00"
TYPE = "shellbag:folder_access"
BAGS = "Local Settings\\Software\\Microsoft\\Windows\\Shell\\BagMRU"
NOROAM_BAGS = "Local Settings\\Software\\Microsoft\\Windows\\ShellNoRoam\\BagMRU"
NTUSER_BAGS = "Software\\Microsoft\\Windows\\Shell\\BagMRU"


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


@pytest.fixture(scope="module")
def parsed():
    problems = []
    findings = process_hive_file(FIXTURE, target_to_dict(SHELLBAGS_USRCLASS), problems=problems)
    return findings, problems


@pytest.fixture(scope="module")
def findings(parsed):
    return parsed[0]


def row(findings, key_path):
    (found,) = [f for f in findings if f.path == key_path]
    return found


# ---------------------------------------------------------------------------
# The fixture, read with the real regipy
# ---------------------------------------------------------------------------

class TestRows:
    def test_one_row_per_entry_in_the_order_of_the_values(self, findings):
        assert [(f.path, f.value) for f in findings] == [
            (f"{BAGS}\\0", "My Computer"),
            (f"{BAGS}\\0\\0", "My Computer\\C:\\"),
            (f"{BAGS}\\0\\0\\0", "My Computer\\C:\\Users"),
            (f"{BAGS}\\0\\0\\1", f"My Computer\\C:\\{PICTURES}"),
            (f"{BAGS}\\0\\0\\1\\0", f"My Computer\\C:\\{PICTURES}\\Day 1"),
            (f"{BAGS}\\0\\0\\2", "My Computer\\C:\\<UNREADABLE>"),
            (f"{BAGS}\\0\\0\\2\\0", "My Computer\\C:\\<UNREADABLE>\\Below"),
            (f"{BAGS}\\0\\0\\7", "My Computer\\C:\\<NO VALUE>"),
            (f"{BAGS}\\0\\0\\7\\0", "My Computer\\C:\\<NO VALUE>\\Orphan"),
            (f"{BAGS}\\1", "D:\\"),
            (f"{BAGS}\\3", "<NO ITEM>"),
            (f"{NOROAM_BAGS}\\0", "E:\\"),
        ]

    def test_type_and_provenance(self, findings):
        assert {f.name for f in findings} == {TYPE}
        assert {f.provenance for f in findings} == {"registry_shellbags"}
        assert {f.detector_id for f in findings} == {"shellbags_usrclass"}
        assert {f.confidence for f in findings} == {"0.85"}

    def test_whole_extra_of_a_folder(self, findings):
        data = item_list(folder_item(PICTURES, ITEM_MODIFIED, ITEM_CREATED, ITEM_ACCESSED))

        assert extra_of(row(findings, f"{BAGS}\\0\\0\\1")) == {
            "type": TYPE,
            "bag_root": BAGS,
            "bag_key_path": f"{BAGS}\\0\\0\\1",
            "value_name": "1",
            # MRUListEx of the parent: 1, 0, 2
            "mru_position": 0,
            # NodeSlot of the entry's own key
            "node_slot": 4,
            "key_present": True,
            "value_present": True,
            "key_last_modified_filetime": KEY_FILETIME,
            "key_last_modified_utc": KEY_UTC,
            "parent_key_last_modified_filetime": KEY_FILETIME,
            "parent_key_last_modified_utc": KEY_UTC,
            "data_length": len(data),
            "data_inline": False,
            "raw_value": data[:64].hex(),
            "raw_value_truncated": True,
            "folder_path": f"My Computer\\C:\\{PICTURES}",
            "segment": PICTURES,
            "shell_type": "Directory",
            "item_class": "file_entry",
            "class_type": 0x31,
            "item_named": True,
            "item_modified_utc": ITEM_MODIFIED_UTC,
            "item_created_utc": ITEM_CREATED_UTC,
            "item_accessed_utc": ITEM_ACCESSED_UTC,
            # The 4 stored bytes of each time, read as one number
            "item_modified_fat": struct.unpack("<I", fat_time(ITEM_MODIFIED))[0],
            "item_created_fat": struct.unpack("<I", fat_time(ITEM_CREATED))[0],
            "item_accessed_fat": struct.unpack("<I", fat_time(ITEM_ACCESSED))[0],
            "parsing_path": None,
            "location_description": None,
            "item_index": 0,
            "items_in_value": 1,
            "item_readable": True,
            "item_notes": [],
        }

    def test_mru_position_is_the_place_in_the_list_of_the_parent(self, findings):
        positions = {f.path: extra_of(f)["mru_position"] for f in findings}

        # BagMRU: 1, 0; the value 3 is not in the list
        assert (positions[f"{BAGS}\\0"], positions[f"{BAGS}\\1"], positions[f"{BAGS}\\3"]) == (1, 0, None)
        # BagMRU\0\0: 1, 0, 2; the key 7 has no value and is not in the list
        assert [positions[f"{BAGS}\\0\\0\\{n}"] for n in "0127"] == [1, 0, 2, None]
        # A key without MRUListEx
        assert positions[f"{BAGS}\\0\\0\\2\\0"] is None

    def test_node_slot_is_that_of_the_entrys_own_key(self, findings):
        slots = {f.path: extra_of(f)["node_slot"] for f in findings}

        assert slots[f"{BAGS}\\0"] == 1
        assert slots[f"{BAGS}\\0\\0"] == 2
        assert slots[f"{BAGS}\\0\\0\\0"] == 3
        assert slots[f"{BAGS}\\1"] is None

    def test_value_without_a_subkey(self, findings):
        extra = extra_of(row(findings, f"{BAGS}\\0\\0\\1\\0"))

        assert (extra["key_present"], extra["value_present"]) == (False, True)
        assert extra["segment"] == "Day 1"
        assert (extra["key_last_modified_utc"], extra["node_slot"]) == (None, None)
        assert extra["parent_key_last_modified_utc"] == KEY_UTC
        assert extra["mru_position"] == 0

    def test_subkey_without_a_value_is_kept_and_its_children_read(self, findings):
        extra = extra_of(row(findings, f"{BAGS}\\0\\0\\7"))

        assert (extra["key_present"], extra["value_present"]) == (True, False)
        assert (extra["segment"], extra["shell_type"], extra["item_readable"]) == (
            "<NO VALUE>", None, True,
        )
        assert (extra["data_length"], extra["raw_value"], extra["items_in_value"]) == (None, None, 0)
        assert extra["node_slot"] == 9
        assert "item_unreadable_reason" not in extra
        below = extra_of(row(findings, f"{BAGS}\\0\\0\\7\\0"))
        assert below["folder_path"] == "My Computer\\C:\\<NO VALUE>\\Orphan"

    def test_unreadable_item_keeps_its_row_and_its_children(self, findings):
        extra = extra_of(row(findings, f"{BAGS}\\0\\0\\2"))

        assert extra["item_readable"] is False
        assert "invalid shell item size" in extra["item_unreadable_reason"]
        assert (extra["segment"], extra["shell_type"], extra["item_named"]) == (
            "<UNREADABLE>", None, False,
        )
        assert extra["raw_value"] == UNREADABLE_ITEM[:64].hex()
        assert (extra["data_length"], extra["raw_value_truncated"]) == (80, True)
        below = extra_of(row(findings, f"{BAGS}\\0\\0\\2\\0"))
        assert (below["segment"], below["item_readable"]) == ("Below", True)

    def test_value_without_an_item(self, findings):
        """2 bytes, the end mark: the hive keeps them in the value record."""
        extra = extra_of(row(findings, f"{BAGS}\\3"))

        assert (extra["segment"], extra["item_readable"], extra["items_in_value"]) == (
            "<NO ITEM>", True, 0,
        )
        # regipy hands over the 4 bytes of the record, not how many are data
        assert (extra["data_inline"], extra["data_length"], extra["raw_value"]) == (
            True, None, "00000000",
        )

    def test_drive_and_root_folder_have_no_item_times(self, findings):
        for key_path in (f"{BAGS}\\0", f"{BAGS}\\0\\0", f"{BAGS}\\1"):
            extra = extra_of(row(findings, key_path))
            assert (
                extra["item_modified_utc"], extra["item_created_utc"], extra["item_accessed_utc"],
            ) == (None, None, None)
            assert (
                extra["item_modified_fat"], extra["item_created_fat"], extra["item_accessed_fat"],
            ) == (None, None, None)

    def test_each_bagmru_key_is_its_own_root(self, findings):
        assert {extra_of(f)["bag_root"] for f in findings} == {BAGS, NOROAM_BAGS}
        assert extra_of(row(findings, f"{NOROAM_BAGS}\\0"))["folder_path"] == "E:\\"

    def test_values_that_are_no_entries_give_no_row(self, findings):
        """``MRUListEx``, ``NodeSlot`` and ``NodeSlots``."""
        assert len(findings) == 12

    def test_extra_is_the_same_on_every_run(self, findings):
        again = process_hive_file(FIXTURE, target_to_dict(SHELLBAGS_USRCLASS))

        assert [(f.value, f.path, f.extra_json) for f in again] == [
            (f.value, f.path, f.extra_json) for f in findings
        ]


class TestReports:
    def test_only_the_unreadable_item_is_reported(self, parsed):
        _findings, problems = parsed

        (problem,) = problems
        # The key that holds the value
        assert problem.subject == f"Shellbags key {BAGS}\\0\\0"
        assert problem.detail.startswith("value '2' could not be read as shell items (OSError: ")
        assert problem.detail.endswith("; its row has no name")


class TestNtuserRule:
    def test_bagmru_of_ntuser_is_read(self):
        problems = []

        found = process_hive_file(FIXTURE, target_to_dict(SHELLBAGS_NTUSER), problems=problems)

        assert problems == []
        assert [(f.path, f.value, f.detector_id) for f in found] == [
            (f"{NTUSER_BAGS}\\0", "My Computer", "shellbags_ntuser"),
        ]
        assert extra_of(found[0])["bag_root"] == NTUSER_BAGS


class TestKeyLookup:
    """regipy's ``get_key`` drops the first part of a path that does not
    start with a backslash: asked for ``Local Settings\\Software\\...`` it gave
    the key ``Software\\...`` of the root, which this hive has."""

    def test_the_named_key_is_found_not_the_one_without_its_first_part(self):
        from regipy.registry import RegistryHive

        hive = RegistryHive(str(FIXTURE))

        key = parser._get_key_robust(hive, BAGS)

        # The BagMRU below Local Settings has 3 subkeys, that of the root 1
        assert key.subkey_count == 3
        assert parser._get_key_robust(hive, NTUSER_BAGS).subkey_count == 1

    def test_rows_of_the_usrclass_rule_come_from_local_settings(self, findings):
        assert all(f.path.startswith("Local Settings\\") for f in findings)
        assert extra_of(row(findings, f"{BAGS}\\0"))["mru_position"] == 1


# ---------------------------------------------------------------------------
# The rules
# ---------------------------------------------------------------------------

class TestRules:
    def test_targets_and_their_hives(self):
        assert SHELLBAGS_NTUSER in REGISTRY_TARGETS
        assert SHELLBAGS_USRCLASS in REGISTRY_TARGETS
        assert SHELLBAGS_NTUSER in get_targets_for_hive("NTUSER")
        assert get_targets_for_hive("USRCLASS") == [SHELLBAGS_USRCLASS]

    def test_keys_of_both_targets(self):
        assert [k.path for k in SHELLBAGS_NTUSER.actions[0].keys] == [
            NTUSER_BAGS,
            "Software\\Microsoft\\Windows\\ShellNoRoam\\BagMRU",
        ]
        assert [k.path for k in SHELLBAGS_USRCLASS.actions[0].keys] == [
            BAGS,
            NOROAM_BAGS,
            f"Wow6432Node\\{BAGS}",
            f"Wow6432Node\\{NOROAM_BAGS}",
        ]
        for target in (SHELLBAGS_NTUSER, SHELLBAGS_USRCLASS):
            keys = target.actions[0].keys
            assert {(k.custom_handler, k.indicator) for k in keys} == {("shellbags", TYPE)}
        assert "shellbags" in CUSTOM_HANDLERS

    @pytest.mark.parametrize(
        "target, path, matches",
        [
            (SHELLBAGS_USRCLASS, "Users/Example/AppData/Local/Microsoft/Windows/UsrClass.dat", True),
            (SHELLBAGS_USRCLASS, "/Users/Example/AppData/Local/Microsoft/Windows/usrclass.DAT", True),
            (
                SHELLBAGS_USRCLASS,
                "Documents and Settings/Example/Local Settings/Application Data/Microsoft/Windows/UsrClass.dat",
                True,
            ),
            (SHELLBAGS_USRCLASS, "Users/Example/NTUSER.DAT", False),
            (SHELLBAGS_NTUSER, "Users/Example/NTUSER.DAT", True),
            (SHELLBAGS_NTUSER, "Users/Example/AppData/Local/Microsoft/Windows/UsrClass.dat", False),
        ],
    )
    def test_which_hive_a_target_is_run_on(self, tmp_path, target, path, matches, monkeypatch):
        """The ingestion chooses the rules of a hive by its path in the
        evidence."""
        seen = []
        monkeypatch.setattr(
            ingestion, "process_hive_file",
            lambda hive, rule, problems=None: seen.append(rule["name"]) or [],
        )
        monkeypatch.setattr(
            ingestion, "load_registry_rules",
            lambda: SimpleNamespace(targets=[target_to_dict(target)]),
        )
        output_dir = tmp_path / "registry"
        (output_dir / "hives").mkdir(parents=True)
        shutil.copy(FIXTURE, output_dir / "hives" / "p2_USER.hive")
        manifest = {"run_id": "run-17", "extracted_hives": [{
            "original_path": path, "partition_index": 2, "filename": Path(path).name,
            "copy_status": "ok", "local_path": "hives/p2_USER.hive",
        }]}

        ingestion.run_registry_ingestion(
            manifest_data=manifest, evidence_conn=Mock(), evidence_id=1, callbacks=Mock(),
            output_dir=output_dir, config={"run_id": "run-17"},
        )

        assert seen == ([target.name] if matches else [])


# ---------------------------------------------------------------------------
# Ingestion of the fixture
# ---------------------------------------------------------------------------

USRCLASS_PATH = "/Users/Example/AppData/Local/Microsoft/Windows/UsrClass.dat"


def manifest_for(output_dir: Path) -> dict:
    (output_dir / "hives").mkdir(parents=True, exist_ok=True)
    shutil.copy(FIXTURE, output_dir / "hives" / "p2_USRCLASS.hive")
    return {
        "run_id": "run-17",
        "extracted_hives": [{
            "original_path": USRCLASS_PATH,
            "partition_index": 2,
            "filename": "UsrClass.dat",
            "logical_hive": "USRCLASS",
            "copy_status": "ok",
            "local_path": "hives/p2_USRCLASS.hive",
        }],
    }


def stored_rows(evidence_db, case_context):
    return evidence_db.execute(
        "SELECT type, name, value, path, hive, partition_index, provenance, run_id, "
        "detected_at_utc, extra_json "
        "FROM os_indicators WHERE evidence_id = ? ORDER BY id",
        (case_context.evidence_id,),
    ).fetchall()


def test_ingestion_stores_the_rows_and_reports_the_unreadable_item(
    tmp_path, evidence_db, case_context,
):
    output_dir = tmp_path / "registry"
    callbacks = Mock()

    result = ingestion.run_registry_ingestion(
        manifest_data=manifest_for(output_dir),
        evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id,
        callbacks=callbacks,
        output_dir=output_dir,
        config={"run_id": "run-17"},
    )

    rows = stored_rows(evidence_db, case_context)
    # Only the UsrClass rule is run on a UsrClass.dat: the BagMRU of the
    # NTUSER path in the same file gives no row
    assert result == {"inserted": 12, "errors": 1}
    assert {(r[0], r[1], r[4], r[5], r[6], r[7], r[8]) for r in rows} == {
        (TYPE, TYPE, USRCLASS_PATH, 2, "registry_shellbags", "run-17", None),
    }
    assert rows[3][2] == f"My Computer\\C:\\{PICTURES}"
    assert json.loads(rows[3][9])["item_modified_utc"] == ITEM_MODIFIED_UTC
    (reported,) = [call.args[0] for call in callbacks.on_error.call_args_list]
    assert reported.startswith(
        f"Shellbags key {BAGS}\\0\\0 of {USRCLASS_PATH} (partition 2): value '2' could not be "
        "read as shell items ("
    )


def test_unreadable_item_ends_the_ingestion_partial(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    output_dir = tmp_path / "registry"
    (output_dir / "hives").mkdir(parents=True)
    (output_dir / "manifest.json").write_text(json.dumps(manifest_for(output_dir)))
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }

    result = extractor_registry.get("system_registry").run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, config, Mock(),
    )

    assert result.status == "partial"
    assert len(stored_rows(evidence_db, case_context)) == 12


# ---------------------------------------------------------------------------
# Fake key objects: what the fixture does not hold
# ---------------------------------------------------------------------------

FT_OWN = 133666049661234567  # 2024-07-28 01:49:26.1234567
FT_OWN_UTC = "2024-07-28T01:49:26.123456+00:00"


class FakeValue:
    def __init__(self, name, value, value_type="REG_BINARY"):
        self.name = name
        self.value = value
        self.value_type = value_type


class FakeKey:
    def __init__(
        self, name, subkeys=(), values=(), last_modified=KEY_FILETIME,
        subkey_count=None, fail_subkeys=False, subkeys_list=None, values_list=None,
    ):
        self.name = name
        self._subkeys = list(subkeys)
        self._values = list(values)
        self.values_count = len(self._values)
        self.subkey_count = len(self._subkeys) if subkey_count is None else subkey_count
        self._fail_subkeys = fail_subkeys
        # Where the lists of the key lie in the hive; a key built without
        # them is one whose record does not say
        self.header = SimpleNamespace(
            last_modified=last_modified,
            subkeys_list_offset=subkeys_list, values_list_offset=values_list,
        )

    def iter_subkeys(self):
        if self._fail_subkeys:
            raise RuntimeError("bad subkey list")
        return iter(self._subkeys)

    def iter_values(self, **kwargs):
        return iter(self._values)


def folder(name: str) -> bytes:
    return item_list(folder_item(name, ITEM_MODIFIED, ITEM_CREATED, ITEM_ACCESSED))


def run_handler(bag_key: FakeKey, key_def=None):
    found, problems = [], []
    CUSTOM_HANDLERS["shellbags"](
        bag_key, key_def or {"indicator": TYPE, "confidence": 0.85},
        {"name": "shellbags_usrclass"}, {"provenance": "registry_shellbags"},
        "UsrClass.hive", found, BAGS, problems=problems,
    )
    return found, problems


class TestFakeKeys:
    def test_own_key_time_and_parent_key_time_are_two_times(self):
        child = FakeKey("0", last_modified=FT_OWN)
        bag = FakeKey("BagMRU", [child], [FakeValue("0", folder("Docs"))])

        (found,), problems = run_handler(bag)

        extra = extra_of(found)
        assert problems == []
        assert (extra["key_last_modified_filetime"], extra["key_last_modified_utc"]) == (
            FT_OWN, FT_OWN_UTC,
        )
        assert (
            extra["parent_key_last_modified_filetime"], extra["parent_key_last_modified_utc"],
        ) == (KEY_FILETIME, KEY_UTC)

    def test_key_without_a_time(self):
        bag = FakeKey(
            "BagMRU", [FakeKey("0", last_modified=None)], [FakeValue("0", folder("Docs"))],
            last_modified=None,
        )

        (found,), _problems = run_handler(bag)

        extra = extra_of(found)
        assert (extra["key_last_modified_filetime"], extra["key_last_modified_utc"]) == (None, None)
        assert extra["parent_key_last_modified_utc"] is None

    def test_several_items_of_one_value_give_a_row_each(self):
        data = item_list(
            volume_item("D:\\"), folder_item("Docs", ITEM_MODIFIED, ITEM_CREATED, ITEM_ACCESSED),
        )
        below = FakeKey("0", [FakeKey("0")], [FakeValue("0", folder("Below"))])
        bag = FakeKey("BagMRU", [below], [FakeValue("0", data)])

        found, problems = run_handler(bag)

        assert problems == []
        assert [(f.value, f.path) for f in found] == [
            ("D:\\", f"{BAGS}\\0"),
            ("D:\\Docs", f"{BAGS}\\0"),
            # The children lie below the last item
            ("D:\\Docs\\Below", f"{BAGS}\\0\\0"),
        ]
        assert [(extra_of(f)["item_index"], extra_of(f)["items_in_value"]) for f in found[:2]] == [
            (0, 2), (1, 2),
        ]

    def test_value_that_is_a_text_is_reported_and_keeps_a_row(self):
        bag = FakeKey("BagMRU", [FakeKey("0")], [FakeValue("0", "a text", "REG_SZ")])

        (found,), (problem,) = run_handler(bag)

        assert found.value == "<UNREADABLE>"
        assert extra_of(found)["item_unreadable_reason"] == "no binary data (type REG_SZ)"
        assert (problem.subject, problem.detail) == (
            f"Shellbags key {BAGS}",
            "value '0' could not be read as shell items (no binary data (type REG_SZ)); "
            "its row has no name",
        )

    def test_names_that_are_no_numbers_are_no_entries(self):
        bag = FakeKey(
            "BagMRU",
            [FakeKey("0"), FakeKey("Extra", [FakeKey("0")], [FakeValue("0", folder("Hidden"))])],
            [
                FakeValue("0", folder("Docs")),
                FakeValue("1a", folder("NotAnEntry")),
                FakeValue("\u0661", folder("ArabicDigit")),
                FakeValue("", folder("Unnamed")),
            ],
        )

        found, problems = run_handler(bag)

        assert problems == []
        assert [f.value for f in found] == ["Docs"]

    def test_second_value_of_one_name_is_not_read(self):
        bag = FakeKey(
            "BagMRU", [FakeKey("0")],
            [FakeValue("0", folder("First")), FakeValue("0", folder("Second"))],
        )

        found, (problem,) = run_handler(bag)

        assert [f.value for f in found] == ["First"]
        assert (problem.subject, problem.detail) == (
            f"Shellbags key {BAGS}",
            "has 1 more numbered values with a name already read; the first of each name "
            "was read",
        )

    def test_further_subkeys_of_one_name_give_one_report_and_are_not_read(self):
        first = FakeKey("0", [FakeKey("0")], [FakeValue("0", folder("Below first"))])
        others = [
            FakeKey("0", [FakeKey("0")], [FakeValue("0", folder(f"Below {n:d}"))])
            for n in range(300)
        ]
        bag = FakeKey("BagMRU", [first, *others], [FakeValue("0", folder("Docs"))])

        found, (problem,) = run_handler(bag)

        assert [f.value for f in found] == ["Docs", "Docs\\Below first"]
        assert problem.detail == (
            "has 300 more subkeys with a name already read; the first of each name was read"
        )

    def test_mru_list_and_node_slot_of_another_type(self):
        child = FakeKey("0", values=[FakeValue("NodeSlot", "seven", "REG_SZ")])
        bag = FakeKey("BagMRU", [child], [
            FakeValue("MRUListEx", "0", "REG_SZ"), FakeValue("0", folder("Docs")),
        ])

        (found,), problems = run_handler(bag)

        assert (extra_of(found)["mru_position"], extra_of(found)["node_slot"]) == (None, None)
        assert [(p.subject, p.detail) for p in problems] == [
            (
                f"Shellbags key {BAGS}",
                "value 'MRUListEx' is no binary data (type REG_SZ); its entries have no "
                "MRU position",
            ),
            (
                f"Shellbags key {BAGS}\\0",
                "value 'NodeSlot' is no number (type REG_SZ); its entry has no NodeSlot",
            ),
        ]

    def test_mru_list_kept_in_the_value_record(self):
        """An ``MRUListEx`` of 4 bytes (only the end mark) arrives as a number."""
        bag = FakeKey("BagMRU", [FakeKey("0")], [
            FakeValue("MRUListEx", 0xFFFFFFFF), FakeValue("0", folder("Docs")),
        ])

        (found,), problems = run_handler(bag)

        assert problems == []
        assert extra_of(found)["mru_position"] is None

    def test_list_of_subkeys_that_cannot_be_read_is_reported(self):
        bag = FakeKey("BagMRU", [], [FakeValue("0", folder("Docs"))], fail_subkeys=True)

        (found,), (problem,) = run_handler(bag)

        # The entry is kept, without a key of its own
        assert (found.value, extra_of(found)["key_present"]) == ("Docs", False)
        assert problem.subject == f"Shellbags key {BAGS}"
        assert problem.detail.startswith("reading the list of its subkeys stopped after 0")

    def test_fewer_subkeys_handed_over_than_the_key_counts(self):
        bag = FakeKey("BagMRU", [FakeKey("0")], [FakeValue("0", folder("Docs"))], subkey_count=4)

        found, (problem,) = run_handler(bag)

        assert [f.value for f in found] == ["Docs"]
        assert problem.detail.startswith("1 of its 4 subkeys could be read")

    def test_deep_tree_is_walked_without_recursion_up_to_the_limit(self):
        depth = parser._SHELLBAGS_MAX_DEPTH + 3
        key = FakeKey("0")
        for _level in range(depth - 1):
            key = FakeKey("0", [key], [FakeValue("0", folder("d"))])
        bag = FakeKey("BagMRU", [key], [FakeValue("0", folder("d"))])

        found, (problem,) = run_handler(bag)

        # A row per key down to the limit; the keys below it are named
        assert len(found) == parser._SHELLBAGS_MAX_DEPTH
        assert depth > sys.getrecursionlimit() // 4
        assert problem.detail == (
            f"lies {parser._SHELLBAGS_MAX_DEPTH:d} keys below the BagMRU key; the keys "
            f"below it were not read, and entries of them are missing"
        )

    def test_name_with_more_digits_than_a_number_keeps_its_row_and_the_others(self):
        """Python refuses to read more than 4300 digits as a number."""
        long_name = "1" * 5000
        bag = FakeKey("BagMRU", [FakeKey("0")], [
            FakeValue("MRUListEx", mru_list(0)),
            FakeValue(long_name, folder("Long")),
            FakeValue("0", folder("Docs")),
        ])

        found, problems = run_handler(bag)

        assert problems == []
        assert [(f.value, extra_of(f)["mru_position"]) for f in found] == [
            ("Long", None), ("Docs", 0),
        ]
        assert extra_of(found[0])["value_name"] == long_name

    def test_name_with_leading_zeros_has_the_position_of_its_number(self):
        bag = FakeKey("BagMRU", [], [
            FakeValue("MRUListEx", mru_list(5, 7)), FakeValue("007", folder("Docs")),
        ])

        (found,), _problems = run_handler(bag)

        assert extra_of(found)["mru_position"] == 1

    def test_number_twice_in_the_mru_list_has_its_first_place(self):
        bag = FakeKey("BagMRU", [], [
            FakeValue("MRUListEx", mru_list(3, 0, 3, 0)), FakeValue("0", folder("Docs")),
        ])

        (found,), _problems = run_handler(bag)

        assert extra_of(found)["mru_position"] == 1

    def test_keys_that_share_their_lists_are_walked_once(self):
        """A crafted hive: at every level two keys list the same two keys.
        Without a guard each level doubles the rows."""
        levels = 40
        below = []
        for level in range(levels, 0, -1):
            below = [
                FakeKey(
                    name, below, [FakeValue("0", folder("a")), FakeValue("1", folder("b"))],
                    subkeys_list=level * 16, values_list=level * 16 + 8,
                )
                for name in ("0", "1")
            ]
        bag = FakeKey("BagMRU", below, [FakeValue("0", folder("a")), FakeValue("1", folder("b"))])

        found, problems = run_handler(bag)

        # Two rows per key that is walked (the BagMRU key and the first key
        # of each level): every entry keeps its row, the second key of a
        # level is not walked again
        assert len(found) == 2 * (levels + 1)
        assert len(problems) == levels
        assert problems[-1].subject == f"Shellbags key {BAGS}\\1"
        assert problems[-1].detail == (
            f"has the list of subkeys or of values of the key {BAGS}\\0, which was read; "
            f"it was not read again, and no entry below it is listed here"
        )

    def test_key_that_lists_a_key_above_it_is_not_walked_again(self):
        top = FakeKey("0", [], [FakeValue("0", folder("Loop"))], subkeys_list=100, values_list=108)
        top._subkeys.append(top)
        top.subkey_count = 1
        bag = FakeKey("BagMRU", [top], [FakeValue("0", folder("Top"))])

        found, (problem,) = run_handler(bag)

        assert [(f.value, f.path) for f in found] == [
            ("Top", f"{BAGS}\\0"), ("Top\\Loop", f"{BAGS}\\0\\0"),
        ]
        assert problem.subject == f"Shellbags key {BAGS}\\0\\0"

    def test_keys_without_lists_are_not_taken_for_one_key(self):
        """Two leaf keys have no list of subkeys and none of values."""
        bag = FakeKey(
            "BagMRU",
            [FakeKey("0", subkeys_list=0, values_list=0), FakeKey("1", subkeys_list=0, values_list=0)],
            [FakeValue("0", folder("a")), FakeValue("1", folder("b"))],
        )

        found, problems = run_handler(bag)

        assert problems == []
        assert [f.value for f in found] == ["a", "b"]

    def test_fixture_hive_has_no_key_taken_for_another(self, parsed):
        """The real regipy gives the offsets; no sound key is skipped."""
        _findings, problems = parsed

        assert not [p for p in problems if "was not read again" in p.detail]

    def test_more_rows_than_the_limit_stop_the_walk(self, monkeypatch):
        monkeypatch.setattr(parser, "_SHELLBAGS_MAX_ROWS", 5)
        bag = FakeKey("BagMRU", [], [FakeValue(str(n), folder(f"f{n:d}")) for n in range(9)])

        found, (problem,) = run_handler(bag)

        assert [f.value for f in found] == ["f0", "f1", "f2", "f3", "f4"]
        assert (problem.subject, problem.detail) == (
            f"Shellbags key {BAGS}",
            "gave 5 entries; reading stopped there, and the entries after them are missing",
        )

    def test_item_of_which_a_time_cannot_be_read_is_reported(self):
        """A FAT date with month 15: the row is kept with its stored number."""
        data = bytearray(folder("Docs"))
        stored = struct.unpack("<I", fat_time(ITEM_MODIFIED))[0]
        at = bytes(data).index(fat_time(ITEM_MODIFIED))
        bad = stored | (0xF << 5)
        struct.pack_into("<I", data, at, bad)
        bag = FakeKey("BagMRU", [FakeKey("0")], [FakeValue("0", bytes(data))])

        (found,), (problem,) = run_handler(bag)

        extra = extra_of(found)
        assert (found.value, extra["item_readable"]) == ("Docs", True)
        assert (extra["item_modified_utc"], extra["item_modified_fat"]) == (None, bad)
        assert extra["item_created_utc"] == ITEM_CREATED_UTC
        assert len(extra["item_notes"]) == 1
        assert extra["item_notes"][0].startswith("modification time not read (")
        assert problem.subject == f"Shellbags key {BAGS}"
        assert problem.detail.startswith("value '0', item 0: modification time not read (")
        assert problem.detail.endswith("; its row holds what could be read")

    def test_missing_library_is_reported_and_no_row_made(self, monkeypatch):
        monkeypatch.setattr(shellbags, "_decoder", None)
        monkeypatch.setitem(sys.modules, "pyfwsi", None)
        bag = FakeKey("BagMRU", [FakeKey("0")], [FakeValue("0", folder("Docs"))])

        found, (problem,) = run_handler(bag)

        assert found == []
        assert problem.subject == f"Shellbags key {BAGS}"
        assert problem.detail.startswith("was not read: the shell items cannot be decoded (")
        assert "pyfwsi" in problem.detail

    def test_root_folder_then_drive_then_folder(self):
        users = FakeKey("0")
        drive = FakeKey("0", [users], [FakeValue("0", folder("Users"))])
        computer = FakeKey("0", [drive], [FakeValue("0", item_list(volume_item("C:\\")))])
        bag = FakeKey("BagMRU", [computer], [
            FakeValue("MRUListEx", mru_list(0)), FakeValue("0", item_list(root_folder_item())),
        ])

        found, problems = run_handler(bag)

        assert problems == []
        assert [f.value for f in found] == [
            "My Computer", "My Computer\\C:\\", "My Computer\\C:\\Users",
        ]
