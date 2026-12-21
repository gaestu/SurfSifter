"""Registry Reader: what is in a hive and cannot be read is reported (#216).

regipy hands over nothing, without an error, for a list of subkeys whose
signature it does not know, and stops without an error at a value record it
cannot parse. The parser counts what regipy hands over against the counts of
the key record and reports a list it could not read in full; the ingestion
then ends ``partial``. A key that is not in the hive is not reported.

The damaged hives are copies of the made-up hives of
``tests/fixtures/registry_bam_dam`` (``make_fixture.py``) with one record
broken, read with the real regipy. Fake key objects cover what a hive file
cannot give (a list that raises halfway, a value whose handling raises).
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from construct import Int32ul
from regipy.registry import RegistryHive
from regipy.structs import REGF_HEADER_SIZE

from extractors.system.registry import ingestion
from extractors.system.registry.parser import (
    HiveOpenError,
    HiveProblem,
    _get_key_robust,
    _process_registry_key,
    _process_user_assist,
    _resolve_wildcard_path,
    process_hive_file,
)
from extractors.system.registry.rules import (
    ACTIVITY_MODERATOR,
    REGISTRY_TARGETS,
    USER_ACTIVITY,
    target_to_dict,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam"
BAM_HIVE = FIXTURES / "bam_dam_SYSTEM.hive"
VALUES_HIVE = FIXTURES / "registry_values.hive"
ALL_HIVES = sorted(FIXTURES.glob("*.hive"))

# What two hives hold on purpose that cannot be read (#17, #18: the hives are
# listed in tests/fixtures/registry_artifacts.py), by the subject of its
# report. No other rule reports anything on them
_SESSION_MANAGER = "Control\\Session Manager\\AppCompatCache"
MADE_UNREADABLE = {
    "shimcache_SYSTEM.hive": [
        f"AppCompatCache key ControlSet004\\{_SESSION_MANAGER}",  # a text, no binary data
        f"AppCompatCache key ControlSet006\\{_SESSION_MANAGER}",  # no known layout
    ],
    "shellbags_USER.hive": [
        # Bytes that are no shell item
        "Shellbags key Local Settings\\Software\\Microsoft\\Windows\\Shell\\BagMRU\\0\\0",
    ],
}

USER_SETTINGS = "ControlSet001\\Services\\bam\\State\\UserSettings"
SERVICES = "ControlSet001\\Services"
WHEEL = "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\WordWheelQuery"
SYSTEM_PATH = "/Windows/System32/config/SYSTEM"
NTUSER_PATH = "/Users/alice/NTUSER.DAT"


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


# ---------------------------------------------------------------------------
# Damaged copies of the fixture hives
# ---------------------------------------------------------------------------

def subkey_list_broken(source: Path, key_path: str, target: Path) -> Path:
    """A copy of ``source`` with the signature of the subkey list of
    ``key_path`` broken: regipy then hands over none of its subkeys."""
    key = _get_key_robust(RegistryHive(str(source)), key_path)
    data = bytearray(source.read_bytes())
    position = REGF_HEADER_SIZE + 4 + key.header.subkeys_list_offset
    assert bytes(data[position:position + 2]) in (b"lf", b"lh", b"li", b"ri")
    data[position:position + 2] = b"xx"
    target.write_bytes(bytes(data))
    return target


def value_record_broken(source: Path, key_path: str, index: int, target: Path) -> Path:
    """A copy of ``source`` with the signature of the value record of entry
    ``index`` of the value list of ``key_path`` broken: regipy stops there."""
    key = _get_key_robust(RegistryHive(str(source)), key_path)
    data = bytearray(source.read_bytes())
    entry = REGF_HEADER_SIZE + 4 + key.header.values_list_offset + 4 * index
    position = REGF_HEADER_SIZE + 4 + Int32ul.parse(bytes(data[entry:entry + 4]))
    assert bytes(data[position:position + 2]) == b"vk"
    data[position:position + 2] = b"xx"
    target.write_bytes(bytes(data))
    return target


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------

def hive_entry(output_dir: Path, hive: Path, original_path: str, name: str, partition: int = 2) -> dict:
    (output_dir / "hives").mkdir(parents=True, exist_ok=True)
    shutil.copy(hive, output_dir / "hives" / name)
    return {
        "original_path": original_path,
        "partition_index": partition,
        "filename": Path(original_path).name,
        "copy_status": "ok",
        "local_path": f"hives/{name}",
    }


def manifest_of(*entries) -> dict:
    return {"run_id": "run-216", "extracted_hives": list(entries)}


def run_extractor(extractor_registry, output_dir, manifest, evidence_db, case_context, callbacks):
    (output_dir / "manifest.json").write_text(json.dumps(manifest))
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }
    return extractor_registry.get("system_registry").run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, config, callbacks,
    )


def stored(evidence_db, case_context) -> list:
    return evidence_db.execute(
        "SELECT path, hive, partition_index FROM os_indicators WHERE evidence_id = ? ORDER BY id",
        (case_context.evidence_id,),
    ).fetchall()


def errors_of(callbacks) -> list:
    return [c.args[0] for c in callbacks.on_error.call_args_list]


def logged(callbacks) -> list:
    return [c.args[0] for c in callbacks.on_log.call_args_list]


def test_damaged_subkey_list_on_the_way_is_reported_and_ends_partial(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    """The damage of the #19 review: the list of the SID keys below
    bam\\State\\UserSettings; their 23 entries are missing."""
    output_dir = tmp_path / "registry"
    hive = subkey_list_broken(BAM_HIVE, USER_SETTINGS, tmp_path / "SYSTEM.hive")
    callbacks = Mock()

    result = run_extractor(
        extractor_registry, output_dir,
        manifest_of(hive_entry(output_dir, hive, SYSTEM_PATH, "p2_SYSTEM.hive")),
        evidence_db, case_context, callbacks,
    )

    assert result.status == "partial"
    assert errors_of(callbacks) == [
        f"Key {USER_SETTINGS} of {SYSTEM_PATH} (partition 2): 0 of its 3 subkeys could "
        "be read; the other 3 were not read, and findings below them may be missing"
    ]
    rows = stored(evidence_db, case_context)
    assert len(rows) == 27 - 23
    assert not any(path.startswith(USER_SETTINGS + "\\") for path, _, _ in rows)
    summary = json.loads((output_dir / "ingestion_registry.json").read_text())
    assert summary["errors"] == errors_of(callbacks)


def test_damaged_subkey_list_before_an_exact_part_is_reported(tmp_path):
    """ControlSet001\\Services cannot be read: bam and dam, which the rule
    names, are not found there. The four paths of the rule pass it, each
    reports it; the ingestion gives it once per hive."""
    problems: list = []
    hive = subkey_list_broken(BAM_HIVE, SERVICES, tmp_path / "SYSTEM.hive")

    findings = process_hive_file(hive, target_to_dict(ACTIVITY_MODERATOR), problems=problems)

    assert problems == 4 * [HiveProblem(
        subject=f"Key {SERVICES}",
        detail="0 of its 2 subkeys could be read; the other 2 were not read, and "
               "findings below them may be missing",
    )]
    assert {f.path.split("\\")[0] for f in findings} == {"ControlSet002"}


def test_damaged_value_list_in_word_wheel_query_is_reported_and_ends_partial(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    """A handler other than BAM/DAM: the record of the third value (``1``)
    cannot be parsed; regipy stops there without an error."""
    output_dir = tmp_path / "registry"
    hive = value_record_broken(VALUES_HIVE, WHEEL, 2, tmp_path / "NTUSER.hive")
    callbacks = Mock()

    result = run_extractor(
        extractor_registry, output_dir,
        manifest_of(hive_entry(output_dir, hive, NTUSER_PATH, "p2_NTUSER.hive")),
        evidence_db, case_context, callbacks,
    )

    assert result.status == "partial"
    assert errors_of(callbacks) == [
        f"Key {WHEEL} of {NTUSER_PATH} (partition 2): 2 of its 6 values could be read; "
        "the other 4 were not read, and entries among them may be missing"
    ]
    wheel_rows = [path for path, _, _ in stored(evidence_db, case_context)
                  if path.startswith(WHEEL + "\\")]
    assert wheel_rows == [f"{WHEEL}\\0"]


def test_hive_without_damage_ends_success_with_its_rows(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    output_dir = tmp_path / "registry"
    callbacks = Mock()

    result = run_extractor(
        extractor_registry, output_dir,
        manifest_of(hive_entry(output_dir, BAM_HIVE, SYSTEM_PATH, "p2_SYSTEM.hive")),
        evidence_db, case_context, callbacks,
    )

    assert result.status == "success"
    callbacks.on_error.assert_not_called()
    assert len(stored(evidence_db, case_context)) == 27


@pytest.mark.parametrize("hive", ALL_HIVES, ids=lambda p: p.name)
def test_keys_that_are_not_in_the_hive_are_not_reported(hive):
    """Every rule on every fixture hive: most of the keys the rules name are
    not in these hives, and nothing is reported but what a hive holds on
    purpose that cannot be read."""
    problems: list = []
    for target in REGISTRY_TARGETS:
        process_hive_file(hive, target_to_dict(target), problems=problems)
    assert sorted(problem.subject for problem in problems) == MADE_UNREADABLE.get(hive.name, [])


def test_hive_that_cannot_be_opened_ends_error_and_names_it(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    output_dir = tmp_path / "registry"
    broken = tmp_path / "broken.hive"
    broken.write_bytes(b"not a hive" + bytes(100))
    callbacks = Mock()

    result = run_extractor(
        extractor_registry, output_dir,
        manifest_of(hive_entry(output_dir, broken, SYSTEM_PATH, "p2_SYSTEM.hive")),
        evidence_db, case_context, callbacks,
    )

    assert result.status == "error"
    (error,) = errors_of(callbacks)
    assert error.startswith(f"Hive {SYSTEM_PATH} (partition 2) could not be opened (")
    assert error.endswith("); none of its keys were read")
    assert not any("No indicators found" in line for line in logged(callbacks))


def test_hive_that_cannot_be_opened_beside_a_good_one_ends_partial(
    tmp_path, evidence_db, case_context, extractor_registry,
):
    output_dir = tmp_path / "registry"
    broken = tmp_path / "broken.hive"
    broken.write_bytes(b"")
    callbacks = Mock()

    result = run_extractor(
        extractor_registry, output_dir,
        manifest_of(
            hive_entry(output_dir, broken, NTUSER_PATH, "p3_NTUSER.hive", partition=3),
            hive_entry(output_dir, BAM_HIVE, SYSTEM_PATH, "p2_SYSTEM.hive"),
        ),
        evidence_db, case_context, callbacks,
    )

    assert result.status == "partial"
    (error,) = errors_of(callbacks)
    assert error.startswith(f"Hive {NTUSER_PATH} (partition 3) could not be opened (")
    assert len(stored(evidence_db, case_context)) == 27


def test_process_hive_file_raises_for_a_hive_that_cannot_be_opened(tmp_path):
    broken = tmp_path / "broken.hive"
    broken.write_bytes(b"regf")
    with pytest.raises(HiveOpenError):
        process_hive_file(broken, target_to_dict(ACTIVITY_MODERATOR), problems=[])


def test_the_same_problem_is_reported_once_per_hive(tmp_path, evidence_db, case_context, monkeypatch):
    """Two rules that pass the same damaged key give one error."""
    output_dir = tmp_path / "registry"
    manifest = manifest_of(hive_entry(output_dir, VALUES_HIVE, NTUSER_PATH, "p2_NTUSER.hive"))

    def same_problem(hive_path, target, problems=None):
        problems.append(HiveProblem(subject="Key Software", detail="it could not be read"))
        return []

    monkeypatch.setattr(ingestion, "process_hive_file", same_problem)
    callbacks = Mock(is_cancelled=Mock(return_value=False))

    result = ingestion.run_registry_ingestion(
        manifest_data=manifest, evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id, callbacks=callbacks,
        output_dir=output_dir, config={"run_id": "run-216"},
    )

    matching = [t for t in REGISTRY_TARGETS if any("NTUSER" in p for p in t.paths)]
    assert len(matching) >= 2
    assert errors_of(callbacks) == [
        f"Key Software of {NTUSER_PATH} (partition 2): it could not be read"
    ]
    assert result["errors"] == 1


def test_many_problems_of_a_crafted_hive_are_reported_in_linear_time(
    tmp_path, evidence_db, case_context, monkeypatch,
):
    """A hive with tens of thousands of damaged keys: neither the parser nor
    the ingestion compares each problem with all the others."""
    import time

    from extractors.system.registry import parser

    output_dir = tmp_path / "registry"
    manifest = manifest_of(hive_entry(output_dir, VALUES_HIVE, NTUSER_PATH, "p2_NTUSER.hive"))
    count = 20_000

    def many_problems(hive_path, target, problems=None):
        for index in range(count):
            parser._report(problems, f"Key K\\{index:d}", "1 of its 2 values could be read")
        return []

    monkeypatch.setattr(parser.LOGGER, "warning", lambda *args, **kwargs: None)
    monkeypatch.setattr(ingestion, "process_hive_file", many_problems)
    callbacks = Mock(is_cancelled=Mock(return_value=False))
    started = time.monotonic()

    result = ingestion.run_registry_ingestion(
        manifest_data=manifest, evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id, callbacks=callbacks,
        output_dir=output_dir, config={"run_id": "run-216"},
    )

    assert result["errors"] == count
    # A comparison of each with all others took about 30 s for 20,000
    assert time.monotonic() - started < 10


# ---------------------------------------------------------------------------
# WordWheelQuery: data kept in the value record
# ---------------------------------------------------------------------------

def test_one_letter_search_term_is_read_from_the_value_record():
    """``a`` and its end are 4 bytes, which the hive keeps in the value
    record; regipy hands them over as the number 97."""
    key = _get_key_robust(RegistryHive(str(VALUES_HIVE)), WHEEL)
    assert {v.name: v.value for v in key.iter_values(trim_values=False)}["4"] == 97
    problems: list = []

    findings = process_hive_file(VALUES_HIVE, target_to_dict(USER_ACTIVITY), problems=problems)

    (row,) = [f for f in findings if f.path == f"{WHEEL}\\4"]
    assert row.value == "a"
    assert extra_of(row)["data_inline"] is True
    # The 4 bytes the term was read from
    assert extra_of(row)["data_inline_hex"] == "61000000"
    assert problems == []
    others = [f for f in findings if f.path.startswith(WHEEL + "\\") and f.path != f"{WHEEL}\\4"]
    assert others and all("data_inline" not in extra_of(f) for f in others)


# ---------------------------------------------------------------------------
# Fake keys: what a hive file cannot give
# ---------------------------------------------------------------------------

class Key:
    """A key as the walk and the handlers read it."""

    def __init__(self, name, subkeys=(), subkey_count=None, fail_after=None,
                 values=(), values_count=None, values_fail_after=None):
        self.name = name
        self.header = SimpleNamespace(last_modified=133000000000000000)
        self._subkeys = list(subkeys)
        self.subkey_count = len(self._subkeys) if subkey_count is None else subkey_count
        self._fail_after = fail_after
        self._values = list(values)
        self.values_count = len(self._values) if values_count is None else values_count
        self._values_fail_after = values_fail_after

    def iter_subkeys(self):
        for index, subkey in enumerate(self._subkeys):
            if index == self._fail_after:
                raise ValueError("bad subkey record")
            yield subkey

    def iter_values(self, **kwargs):
        for index, value in enumerate(self._values):
            if index == self._values_fail_after:
                raise ValueError("bad value list entry")
            yield value

    def get_value(self, name, **kwargs):
        for value in self.iter_values():
            if value.name == name:
                return value.value
        return None


def hive_of(*top):
    return SimpleNamespace(root=Key("ROOT", top), get_key=Mock(side_effect=KeyError))


class TestWalk:
    def test_list_that_stops_at_a_wildcard_keeps_the_keys_before(self):
        parent = Key("Parent", [Key("A"), Key("B"), Key("C")], fail_after=2)
        problems: list = []

        results = _resolve_wildcard_path(hive_of(parent), "Parent\\*", problems)

        assert [path for path, _ in results] == ["Parent\\A", "Parent\\B"]
        assert problems == [HiveProblem(
            subject="Key Parent",
            detail="reading the list of its subkeys stopped after 2 of 3 (ValueError: "
                   "bad subkey record); the keys below the others were not read, and "
                   "findings below them may be missing",
        )]

    def test_exact_part_found_before_the_damage_is_not_reported(self):
        parent = Key("Parent", [Key("Wanted"), Key("Other")], fail_after=1)
        problems: list = []

        results = _resolve_wildcard_path(hive_of(parent), "Parent\\Wanted", problems)

        assert [path for path, _ in results] == ["Parent\\Wanted"]
        assert problems == []

    def test_exact_part_not_found_in_a_list_read_short_is_reported(self):
        parent = Key("Parent", [Key("Other")], subkey_count=4)
        problems: list = []

        results = _resolve_wildcard_path(hive_of(parent), "Parent\\Wanted\\*", problems)

        assert results == []
        assert problems == [HiveProblem(
            subject="Key Parent",
            detail="1 of its 4 subkeys could be read; the other 3 were not read, and "
                   "findings below them may be missing",
        )]

    def test_damaged_root_list_names_the_root_key(self):
        hive = SimpleNamespace(root=Key("ROOT", [], subkey_count=2), get_key=Mock(side_effect=KeyError))
        problems: list = []

        with pytest.raises(ValueError):
            _get_key_robust(hive, "Select", problems)

        assert [p.subject for p in problems] == ["The root key"]

    def test_key_not_in_a_list_read_in_full_is_not_reported(self):
        problems: list = []

        assert _resolve_wildcard_path(hive_of(Key("Parent", [Key("Other")])), "Parent\\Wanted", problems) == []
        assert problems == []


def value(name, data, value_type="REG_BINARY"):
    return SimpleNamespace(name=name, value=data, value_type=value_type)


TARGET = {"name": "t"}
ACTION = {"provenance": "p"}


class TestHandlers:
    @pytest.mark.parametrize("value_type", ["REG_DWORD", "REG_QWORD"])
    def test_word_wheel_number_of_another_type_is_no_term(self, value_type):
        """Only for the types whose data regipy hands over as the 4-byte field
        of the value record is a number read as those bytes."""
        from extractors.system.registry.parser import _process_word_wheel_query

        key = Key("WordWheelQuery", values=[value("0", 0x61, value_type)])
        problems: list = []
        findings: list = []

        _process_word_wheel_query(key, {}, TARGET, ACTION, "h", findings, "W", problems=problems)

        assert findings == []
        assert problems == [HiveProblem(
            subject="Key W",
            detail="1 of its values could not be read as search terms (data neither "
                   "binary nor text: 1); no rows were made for them",
        )]

    def test_recent_docs_data_in_the_value_record_is_named_so(self):
        from extractors.system.registry.parser import _process_recent_docs_extension

        key = Key(".jpg", values=[value("0", 0x41)])
        problems: list = []
        findings: list = []

        _process_recent_docs_extension(key, {}, TARGET, ACTION, "h", findings, "R\\.jpg",
                                       problems=problems)

        assert findings == []
        assert [p.detail for p in problems] == [
            "1 of its values could not be read as file names (data of at most 4 bytes, "
            "kept in the value record: 1); no rows were made for them"
        ]

    def test_named_value_missing_from_a_list_read_short_is_reported(self):
        key = Key("K", values=[value("A", "x", "REG_SZ")], values_count=3)
        key_def = {"path": "K", "values": [{"name": "A"}, {"name": "B"}]}
        problems: list = []
        findings: list = []

        _process_registry_key(key, key_def, TARGET, ACTION, "h", findings, "K", problems=problems)

        assert [f.path for f in findings] == ["K\\A"]
        assert problems == [HiveProblem(
            subject="Key K",
            detail="1 of its 3 values could be read; the other 2 were not read, and "
                   "entries among them may be missing",
        )]

    def test_named_values_all_found_read_no_list(self):
        key = Key("K", values=[value("A", "x", "REG_SZ")], values_count=3)
        problems: list = []
        findings: list = []

        _process_registry_key(
            key, {"path": "K", "values": [{"name": "A"}]}, TARGET, ACTION, "h", findings, "K",
            problems=problems,
        )

        assert len(findings) == 1
        assert problems == []

    def test_software_entry_with_a_list_read_short_is_reported(self):
        key = Key("App", values=[value("DisplayName", "App", "REG_SZ")], values_count=2)
        problems: list = []
        findings: list = []

        _process_registry_key(
            key, {"path": "U\\*", "extract_software_entry": True}, TARGET, ACTION, "h",
            findings, "U\\App", problems=problems,
        )

        assert [f.value for f in findings] == ["App"]
        assert [p.subject for p in problems] == ["Key U\\App"]

    def test_all_values_list_that_raises_keeps_what_was_read(self):
        key = Key("Run", values=[value("a", "x", "REG_SZ"), value("b", "y", "REG_SZ")],
                  values_fail_after=1)
        problems: list = []
        findings: list = []

        _process_registry_key(
            key, {"path": "Run", "extract_all_values": True}, TARGET, ACTION, "h", findings,
            "Run", problems=problems,
        )

        assert [f.path for f in findings] == ["Run\\a"]
        assert problems == [HiveProblem(
            subject="Key Run",
            detail="reading its values stopped after 1 of 2 (ValueError: bad value list "
                   "entry); the others were not read, and entries among them may be missing",
        )]

    def test_user_assist_value_that_cannot_be_processed_keeps_the_others(self):
        class Broken:
            name = "P:\\oebxra.rkr"
            value_type = "REG_BINARY"

            @property
            def value(self):
                raise RuntimeError("data cannot be read")

        good = value("P:\\tbbq.rkr", bytes(72))
        key = Key("Count", values=[Broken(), good])
        problems: list = []
        findings: list = []

        _process_user_assist(
            key, {"indicator": "execution:user_assist"}, TARGET, ACTION, "h", findings,
            "UA\\Count", problems=problems,
        )

        assert [f.path for f in findings] == ["UA\\Count\\P:\\tbbq.rkr"]
        assert problems == [HiveProblem(
            subject="Key UA\\Count",
            detail="value 'P:\\\\oebxra.rkr' could not be processed (RuntimeError: data "
                   "cannot be read); no row was made for it",
        )]

    def test_user_assist_values_without_a_row_are_counted(self):
        key = Key("Count", values=[
            value("P:\\n.rkr", bytes(8)),
            value("P:\\o.rkr", bytes(4)),
            value("P:\\p.rkr", 5),
            value("HRZR_PGYFRFFVBA", bytes(2)),
            value("P:\\q.rkr", bytes(16)),
        ])
        problems: list = []
        findings: list = []

        _process_user_assist(
            key, {"indicator": "execution:user_assist"}, TARGET, ACTION, "h", findings,
            "UA\\Count", problems=problems,
        )

        assert len(findings) == 1
        assert problems == [HiveProblem(
            subject="Key UA\\Count",
            detail="3 of its values could not be read as UserAssist entries (data "
                   "shorter than 16 bytes: 3); no rows were made for them",
        )]
