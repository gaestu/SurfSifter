"""DPAPI Decrypt, collection: the DPAPI files of every partition (issue #93).

The collector searched only the open partition and took hives from the output
folder of Registry Reader. It now finds hives, master keys and Local State
files through the file list on every partition, copies each one from its
partition below ``p{partition}/`` and groups them per partition in the
manifest. Two directories stand for partitions 1 and 2 of an EWF image;
partition 1 is the open one.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output
from extractors.system.dpapi_decrypt._collector import (
    collect_dpapi_evidence,
    manifest_partitions,
    new_manifest,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

NAME = "system_dpapi_decrypt"

SID = "S-1-5-21-1111111111-2222222222-3333333333-1001"
SID_DOMAIN = "S-1-5-21-4444444444-5555555555-6666666666-2107"
GUID = "01234567-89ab-cdef-0123-456789abcdef"
GUID_2 = "89abcdef-0123-4567-89ab-cdef01234567"

SYSTEM = "/Windows/System32/config/SYSTEM"
SAM = "/Windows/System32/config/SAM"
SECURITY = "/Windows/System32/config/SECURITY"
HIVES = {"SYSTEM": SYSTEM, "SAM": SAM, "SECURITY": SECURITY}
# State of a copied "hive" of these tests: a short text, no hive header (#176)
NO_HIVE_STATE = {"state": "unknown", "reason": "shorter than a hive header"}
PROTECT = f"/Users/alice/AppData/Roaming/Microsoft/Protect/{SID}"
MASTER_KEY = f"{PROTECT}/{GUID}"
PREFERRED = f"{PROTECT}/Preferred"
CHROME_ROOT = "/Users/alice/AppData/Local/Google/Chrome/User Data"
LOCAL_STATE = f"{CHROME_ROOT}/Local State"
# bob has a Local State file and no master key
LOCAL_STATE_BOB = "/Users/bob/AppData/Local/Microsoft/Edge/User Data/Local State"

# Files that are not collected
NOT_COLLECTED = [
    "/Windows/System32/config/SOFTWARE",
    "/Windows.old/Windows/System32/config/SYSTEM",
    f"/Windows.old{MASTER_KEY}",
    f"{PROTECT}/BK-CORP",
    f"{PROTECT}/{GUID}.bak",
    f"{PROTECT}/Preferred.old",
    "/Users/alice/AppData/Roaming/Microsoft/Protect/CREDHIST",
    # A folder below Protect that is not a SID
    f"/Users/alice/AppData/Roaming/Microsoft/Protect/Backup/{GUID_2}",
    "/Users/alice/AppData/Roaming/Microsoft/Protect/Backup/Preferred",
    f"{CHROME_ROOT}/Default/Local State",
]


def content_of(path: str, partition: int) -> bytes:
    return f"{path} of partition {partition}".encode()


def sha256_of(path: str, partition: int) -> str:
    return hashlib.sha256(content_of(path, partition)).hexdigest()


def put(root: Path, path: str, content: bytes) -> None:
    write_file(root, path.lstrip("/"), content)


def cancel_after(calls: int) -> Mock:
    """is_cancelled() that answers True from call ``calls + 1`` on."""
    counter = {"n": 0}

    def is_cancelled():
        counter["n"] += 1
        return counter["n"] > calls

    return Mock(side_effect=is_cancelled)


def read_manifest(output_dir: Path) -> dict:
    return json.loads((output_dir / "manifest.json").read_text())


def finish_status(collector) -> str:
    call = collector.finish_run.call_args
    return call.kwargs["status"] if "status" in call.kwargs else call.args[2]


def files_below(folder: Path) -> list[str]:
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file())


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def evidence_id(case_context):
    return case_context.evidence_id


@pytest.fixture
def config(case_context, evidence_db):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


@pytest.fixture
def extractor(extractor_registry):
    return extractor_registry.get(NAME)


@pytest.fixture
def roots(tmp_path):
    return make_partition_roots(tmp_path)


@pytest.fixture
def opened(monkeypatch, roots):
    return patch_open_ewf_partition(monkeypatch, roots)


@pytest.fixture
def open_fs(roots):
    return PartitionFS(roots[1], 1, EWF_PATHS)


@pytest.fixture
def output_dir(tmp_path):
    return tmp_path / "case" / "evidences" / "EVID" / "dpapi_decrypt"


@pytest.fixture
def add(roots, evidence_db, evidence_id):
    """Create a file on a partition and add it to the file list."""
    inodes = iter(range(1000, 2000))

    def add_file(path: str, partition: int, content: bytes | None = None) -> None:
        put(roots[partition], path, content_of(path, partition) if content is None else content)
        add_to_file_list(evidence_db, evidence_id, path, partition, inode=str(next(inodes)))

    return add_file


COLLECTED = {
    1: [SYSTEM, SAM, SECURITY, MASTER_KEY, PREFERRED, LOCAL_STATE],
    2: [SYSTEM, SAM, SECURITY, MASTER_KEY, PREFERRED, LOCAL_STATE, LOCAL_STATE_BOB],
}


@pytest.fixture
def two_installations(add, roots):
    """Two Windows installations with the same paths and their own content."""
    for partition, paths in COLLECTED.items():
        for path in paths:
            add(path, partition)
        for path in NOT_COLLECTED:
            add(path, partition)
    # On both partitions, but the file list gives it for partition 2 only
    put(roots[1], LOCAL_STATE_BOB, content_of(LOCAL_STATE_BOB, 1))


@pytest.fixture
def registry_output(output_dir):
    """Hives in the output folder of Registry Reader, with other content."""
    hives_dir = output_dir.parent / "registry" / "hives"
    hives_dir.mkdir(parents=True)
    for name in ("SYSTEM_0.hive", "SAM_1.hive", "SECURITY_2.hive", "p1_SYSTEM_0a1b2c3d.hive"):
        (hives_dir / name).write_bytes(b"hive from the Registry Reader output")
    return hives_dir


# ---------------------------------------------------------------------------
# Two partitions
# ---------------------------------------------------------------------------

class TestTwoPartitions:
    @pytest.fixture
    def run(self, two_installations, registry_output, opened, open_fs, extractor, output_dir, config, collector):
        callbacks = mock_callbacks()
        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)
        return SimpleNamespace(
            ok=ok, manifest=read_manifest(output_dir), callbacks=callbacks,
            open_fs=open_fs, opened=opened, output_dir=output_dir, collector=collector,
        )

    def test_run_ends_ok(self, run):
        assert run.ok is True
        assert run.manifest["status"] == "ok"
        assert run.manifest["notes"] == []
        assert finish_status(run.collector) == "success"
        assert run.collector.report_discovered.call_args.kwargs == {"master_keys": 2}
        run.collector.report_failed.assert_not_called()

    def test_manifest_has_one_unit_per_partition(self, run):
        partitions = run.manifest["partitions"]

        assert [part["partition_index"] for part in partitions] == [1, 2]
        # Written like the paths of the file list, with their leading "/"
        assert [part["windows_root"] for part in partitions] == ["/Windows", "/Windows"]
        # The format before #93 had hives and users at the top
        assert "hives" not in run.manifest and "users" not in run.manifest

    @pytest.mark.parametrize("partition", [1, 2])
    def test_hives_of_a_partition(self, run, partition):
        unit = run.manifest["partitions"][partition - 1]

        assert unit["hives"] == {
            name: {
                "local_path": f"p{partition}/hives/{name}",
                "source_path": path,
                "hash": f"sha256:{sha256_of(path, partition)}",
                # The files here are no hives: no state to tell (#176)
                "transaction_state": NO_HIVE_STATE,
            }
            for name, path in HIVES.items()
        }
        for name, path in HIVES.items():
            copy = run.output_dir / f"p{partition}/hives/{name}"
            assert copy.read_bytes() == content_of(path, partition)

    @pytest.mark.parametrize("partition", [1, 2])
    def test_user_with_master_key_preferred_and_local_state(self, run, partition):
        alice = run.manifest["partitions"][partition - 1]["users"][0]

        assert alice == {
            "sid": SID,
            "username": "alice",
            "profile_path": "/Users/alice",
            "master_keys": [{
                "guid": GUID,
                "local_path": f"p{partition}/master_keys/alice/{SID}/{GUID}",
                "source_path": MASTER_KEY,
                "hash": f"sha256:{sha256_of(MASTER_KEY, partition)}",
            }],
            "preferred": {
                "local_path": f"p{partition}/master_keys/alice/{SID}/Preferred",
                "source_path": PREFERRED,
            },
            "chromium_profiles": [{
                "browser": "chrome",
                "profile_root": CHROME_ROOT,
                "local_state_path": f"p{partition}/local_state/alice/AppData/Local/Google/Chrome/User Data/Local State",
                "local_state_source_path": LOCAL_STATE,
                "local_state_hash": f"sha256:{sha256_of(LOCAL_STATE, partition)}",
            }],
        }
        for local, source in [
            (alice["master_keys"][0]["local_path"], MASTER_KEY),
            (alice["preferred"]["local_path"], PREFERRED),
            (alice["chromium_profiles"][0]["local_state_path"], LOCAL_STATE),
        ]:
            assert (run.output_dir / local).read_bytes() == content_of(source, partition)

    def test_users_of_each_partition(self, run):
        users = [[user["username"] for user in part["users"]] for part in run.manifest["partitions"]]

        assert users == [["alice"], ["alice", "bob"]]

    def test_local_state_of_a_user_without_master_keys(self, run):
        bob = run.manifest["partitions"][1]["users"][1]

        assert bob == {
            "sid": "UNKNOWN-bob",
            "username": "bob",
            "profile_path": "/Users/bob",
            "master_keys": [],
            "preferred": None,
            "chromium_profiles": [{
                "browser": "edge",
                "profile_root": "/Users/bob/AppData/Local/Microsoft/Edge/User Data",
                "local_state_path": "p2/local_state/bob/AppData/Local/Microsoft/Edge/User Data/Local State",
                "local_state_source_path": LOCAL_STATE_BOB,
                "local_state_hash": f"sha256:{sha256_of(LOCAL_STATE_BOB, 2)}",
            }],
        }
        assert (run.output_dir / "p2/local_state/bob/AppData/Local/Microsoft/Edge/User Data/Local State").read_bytes() == content_of(
            LOCAL_STATE_BOB, 2
        )

    def test_files_lists_every_copy_with_partition_and_hash(self, run):
        files = run.manifest["files"]

        assert sorted((f["partition_index"], f["logical_path"]) for f in files) == sorted(
            (partition, path) for partition, paths in COLLECTED.items() for path in paths
        )
        for entry in files:
            content = content_of(entry["logical_path"], entry["partition_index"])
            assert entry["copy_status"] == "ok"
            assert entry["sha256"] == hashlib.sha256(content).hexdigest()
            assert entry["md5"] == hashlib.md5(content).hexdigest()
            assert entry["size_bytes"] == len(content)
            assert entry["inode"] is not None
            assert entry["local_filename"].startswith(f"p{entry['partition_index']}/")
            assert (run.output_dir / entry["local_filename"]).read_bytes() == content

    def test_files_has_the_preferred_file_and_the_kind_of_each_file(self, run):
        kinds = {
            (f["partition_index"], f["logical_path"]): f["artifact_type"] for f in run.manifest["files"]
        }

        for partition in (1, 2):
            assert kinds[(partition, PREFERRED)] == "DPAPI Preferred File"
            assert kinds[(partition, MASTER_KEY)] == "DPAPI Master Key"
            assert kinds[(partition, SYSTEM)] == "Registry Hive"
            assert kinds[(partition, LOCAL_STATE)] == "Chromium Local State"
        preferred = [f for f in run.manifest["files"] if f["logical_path"] == PREFERRED]
        assert [f["sha256"] for f in preferred] == [sha256_of(PREFERRED, 1), sha256_of(PREFERRED, 2)]

    def test_output_folder_has_only_the_collected_files(self, run):
        expected = ["manifest.json"]
        for partition in (1, 2):
            expected += [
                f"p{partition}/hives/SAM", f"p{partition}/hives/SECURITY", f"p{partition}/hives/SYSTEM",
                f"p{partition}/local_state/alice/AppData/Local/Google/Chrome/User Data/Local State",
                f"p{partition}/master_keys/alice/{SID}/{GUID}",
                f"p{partition}/master_keys/alice/{SID}/Preferred",
            ]
        expected.append("p2/local_state/bob/AppData/Local/Microsoft/Edge/User Data/Local State")

        assert files_below(run.output_dir) == sorted(expected)

    def test_hives_of_the_registry_reader_output_are_not_used(self, run, registry_output):
        for partition in (1, 2):
            copy = run.output_dir / f"p{partition}/hives/SYSTEM"
            assert copy.read_bytes() == content_of(SYSTEM, partition)
            assert run.manifest["partitions"][partition - 1]["hives"]["SYSTEM"]["hash"] == (
                f"sha256:{sha256_of(SYSTEM, partition)}"
            )
        # The hives were read from the evidence
        assert SYSTEM in run.open_fs.read_paths and SYSTEM in run.opened[2].read_paths
        assert b"Registry Reader" not in b"".join(
            path.read_bytes() for path in run.output_dir.rglob("*") if path.is_file()
        )
        # ... and the other extractor's folder is left as it was
        assert sorted(path.name for path in registry_output.iterdir()) == [
            "SAM_1.hive", "SECURITY_2.hive", "SYSTEM_0.hive", "p1_SYSTEM_0a1b2c3d.hive",
        ]

    def test_other_files_below_protect_are_ignored(self, run):
        read = run.open_fs.read_paths + run.opened[2].read_paths
        listed = [f["logical_path"] for f in run.manifest["files"]]

        for path in NOT_COLLECTED:
            assert path not in read, path
            assert path not in listed, path
        for part in run.manifest["partitions"]:
            assert [user["sid"] for user in part["users"] if not user["sid"].startswith(("S-", "UNKNOWN-"))] == []
            assert [key["guid"] for user in part["users"] for key in user["master_keys"]] == [GUID]

    def test_each_partition_is_read_only_for_its_own_files(self, run):
        assert sorted(run.open_fs.read_paths) == sorted(COLLECTED[1])
        assert sorted(run.opened[2].read_paths) == sorted(COLLECTED[2])
        # Listed on partition 2 only: never read from the open partition
        assert LOCAL_STATE_BOB not in run.open_fs.read_paths
        assert set(run.opened) == {2} and run.opened[2].closed is True

    def test_no_filesystem_is_searched(self, run):
        for fs in (run.open_fs, run.opened[2]):
            assert fs.scanned_patterns == []
            assert fs.walked_paths == []

    def test_extracted_files_rows_have_source_path_and_partition(self, run, evidence_db, evidence_id):
        rows = evidence_db.execute(
            "SELECT source_path, partition_index, sha256, dest_rel_path, dest_filename, status, file_type "
            "FROM extracted_files WHERE evidence_id = ? AND extractor_name = ?",
            (evidence_id, NAME),
        ).fetchall()

        assert sorted((row[1], row[0]) for row in rows) == sorted(
            (partition, path) for partition, paths in COLLECTED.items() for path in paths
        )
        for source_path, partition, sha256, rel_path, filename, status, _file_type in rows:
            assert sha256 == sha256_of(source_path, partition)
            assert rel_path.startswith(f"p{partition}/")
            assert (run.output_dir / rel_path).read_bytes() == content_of(source_path, partition)
            assert filename == Path(rel_path).name
            assert status == "ok"
        assert {row[6] for row in rows} == {
            "Registry Hive", "DPAPI Master Key", "DPAPI Preferred File", "Chromium Local State",
        }


# ---------------------------------------------------------------------------
# What belongs to a partition and a user
# ---------------------------------------------------------------------------

class TestGrouping:
    def collect(self, open_fs, output_dir, config, callbacks=None):
        manifest = new_manifest("run-1", "1.0")
        counts = collect_dpapi_evidence(open_fs, output_dir, manifest, config, callbacks or mock_callbacks())
        return manifest, counts

    def test_counts(self, two_installations, opened, open_fs, output_dir, config):
        _manifest, counts = self.collect(open_fs, output_dir, config)

        assert counts == {"partitions": 2, "users": 3, "master_keys": 2, "local_states": 3, "failed": 0}

    def test_partition_with_local_state_only(self, add, opened, open_fs, output_dir, config):
        add(SYSTEM, 1)
        add(LOCAL_STATE, 2)

        manifest, counts = self.collect(open_fs, output_dir, config)

        first, second = manifest["partitions"]
        assert (first["partition_index"], list(first["hives"]), first["users"]) == (1, ["SYSTEM"], [])
        assert second["partition_index"] == 2
        assert second["hives"] == {} and second["windows_root"] is None
        assert [(user["sid"], user["username"]) for user in second["users"]] == [("UNKNOWN-alice", "alice")]
        assert counts == {"partitions": 2, "users": 1, "master_keys": 0, "local_states": 1, "failed": 0}

    def test_master_key_of_one_partition_is_not_given_to_the_user_of_another(
        self, add, opened, open_fs, output_dir, config,
    ):
        add(MASTER_KEY, 1)
        add(LOCAL_STATE, 2)  # the same user folder, on partition 2

        manifest, _ = self.collect(open_fs, output_dir, config)

        first, second = manifest["partitions"]
        assert [user["sid"] for user in first["users"]] == [SID]
        assert first["users"][0]["chromium_profiles"] == []
        assert [user["sid"] for user in second["users"]] == ["UNKNOWN-alice"]
        assert second["users"][0]["master_keys"] == []

    def test_several_master_keys_and_browsers_of_one_user(self, add, open_fs, output_dir, config):
        add(MASTER_KEY, 1)
        add(f"{PROTECT}/{GUID_2}", 1)
        add(LOCAL_STATE, 1)
        add("/Users/alice/AppData/Local/Microsoft/Edge/User Data/Local State", 1)
        add("/Users/alice/AppData/Local/BraveSoftware/Brave-Browser/User Data/Local State", 1)
        add("/Users/alice/AppData/Roaming/Opera Software/Opera Stable/Local State", 1)
        add("/Users/alice/AppData/Local/Vivaldi/User Data/Local State", 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        [unit] = manifest["partitions"]
        [alice] = unit["users"]
        assert sorted(key["guid"] for key in alice["master_keys"]) == sorted([GUID, GUID_2])
        profiles = {profile["browser"]: profile for profile in alice["chromium_profiles"]}
        assert sorted(profiles) == ["brave", "chrome", "edge", "opera", "vivaldi"]
        assert profiles["edge"]["local_state_path"] == (
            "p1/local_state/alice/AppData/Local/Microsoft/Edge/User Data/Local State"
        )
        # Opera has no "User Data" folder: the folder of the file
        assert profiles["opera"]["profile_root"] == "/Users/alice/AppData/Roaming/Opera Software/Opera Stable"
        assert profiles["vivaldi"]["profile_root"] == "/Users/alice/AppData/Local/Vivaldi/User Data"
        assert counts["local_states"] == 5 and counts["master_keys"] == 2 and counts["users"] == 1

    def test_profile_with_two_sids(self, add, open_fs, output_dir, config):
        add(MASTER_KEY, 1)
        add(f"/Users/alice/AppData/Roaming/Microsoft/Protect/{SID_DOMAIN}/{GUID_2}", 1)
        add(LOCAL_STATE, 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        users = manifest["partitions"][0]["users"]
        assert sorted(user["sid"] for user in users) == sorted([SID, SID_DOMAIN])
        assert {user["username"] for user in users} == {"alice"}
        # The Local State file is listed once, for one of the two
        assert sum(len(user["chromium_profiles"]) for user in users) == 1
        assert counts["users"] == 2 and counts["local_states"] == 1
        assert files_below(output_dir) == sorted([
            "p1/local_state/alice/AppData/Local/Google/Chrome/User Data/Local State",
            f"p1/master_keys/alice/{SID}/{GUID}",
            f"p1/master_keys/alice/{SID_DOMAIN}/{GUID_2}",
        ])

    def test_two_users_keep_their_own_files(self, add, open_fs, output_dir, config):
        bob_key = f"/Users/bob/AppData/Roaming/Microsoft/Protect/{SID_DOMAIN}/{GUID}"
        bob_state = "/Users/bob/AppData/Local/Google/Chrome/User Data/Local State"
        for path in (MASTER_KEY, LOCAL_STATE, bob_key, bob_state):
            add(path, 1)

        manifest, _ = self.collect(open_fs, output_dir, config)

        users = {user["username"]: user for user in manifest["partitions"][0]["users"]}
        assert users["alice"]["sid"] == SID and users["bob"]["sid"] == SID_DOMAIN
        assert users["alice"]["master_keys"][0]["local_path"] == f"p1/master_keys/alice/{SID}/{GUID}"
        assert users["bob"]["master_keys"][0]["local_path"] == f"p1/master_keys/bob/{SID_DOMAIN}/{GUID}"
        assert users["alice"]["chromium_profiles"][0]["local_state_source_path"] == LOCAL_STATE
        assert users["bob"]["chromium_profiles"][0]["local_state_source_path"] == bob_state
        assert (output_dir / "p1/local_state/bob/AppData/Local/Google/Chrome/User Data/Local State").read_bytes() == (
            content_of(bob_state, 1)
        )

    def test_paths_in_another_case(self, add, open_fs, output_dir, config):
        add("/WINDOWS/system32/CONFIG/system", 1)
        add(f"/users/Alice/appdata/roaming/microsoft/protect/{SID}/{GUID.upper()}", 1)
        add(f"/users/Alice/appdata/roaming/microsoft/protect/{SID}/PREFERRED", 1)
        add("/USERS/Alice/APPDATA/Local/Google/Chrome/USER DATA/Local State", 1)

        manifest, _ = self.collect(open_fs, output_dir, config)

        [unit] = manifest["partitions"]
        assert unit["windows_root"] == "/WINDOWS"
        assert unit["hives"]["SYSTEM"]["local_path"] == "p1/hives/SYSTEM"
        assert unit["hives"]["SYSTEM"]["source_path"] == "/WINDOWS/system32/CONFIG/system"
        [alice] = unit["users"]
        assert alice["sid"] == SID and alice["username"] == "Alice"
        assert alice["master_keys"][0]["guid"] == GUID.upper()
        assert alice["preferred"]["local_path"] == f"p1/master_keys/Alice/{SID}/Preferred"
        # users/Alice and USERS/Alice are the same profile folder
        assert alice["profile_path"] == "/users/Alice"
        assert alice["chromium_profiles"][0]["profile_root"] == "/USERS/Alice/APPDATA/Local/Google/Chrome/USER DATA"

    def test_second_hive_of_a_kind_on_one_partition_is_not_used(self, add, open_fs, output_dir, config):
        # Two paths that differ only in case, on a case-sensitive filesystem
        add("/WINDOWS/System32/config/SYSTEM", 1, b"upper")
        add("/Windows/System32/config/SYSTEM", 1, b"mixed")

        manifest, _ = self.collect(open_fs, output_dir, config)

        assert manifest["status"] == "partial"
        assert manifest["notes"] == [
            "Second SYSTEM hive on partition 1 not used: /Windows/System32/config/SYSTEM"
        ]
        assert manifest["partitions"][0]["hives"]["SYSTEM"]["source_path"] == "/WINDOWS/System32/config/SYSTEM"
        assert (output_dir / "p1/hives/SYSTEM").read_bytes() == b"upper"
        assert [f["logical_path"] for f in manifest["files"]] == ["/WINDOWS/System32/config/SYSTEM"]

    def test_user_name_that_is_not_a_plain_folder_name(self, add, open_fs, output_dir, config):
        user = "a<b>c"
        key = f"/Users/{user}/AppData/Roaming/Microsoft/Protect/{SID}/{GUID}"
        state = f"/Users/{user}/AppData/Local/Google/Chrome/User Data/Local State"
        add(key, 1)
        add(state, 1)

        manifest, _ = self.collect(open_fs, output_dir, config)

        [found] = manifest["partitions"][0]["users"]
        # The name stays as it is in the manifest; the folder of the copy is made safe
        assert found["username"] == user and found["profile_path"] == f"/Users/{user}"
        # ... with a hash of the name, so that another user "a_b_c" gets another folder
        folder = f"a_b_c~{hashlib.sha256(user.encode()).hexdigest()[:8]}"
        assert found["master_keys"][0]["local_path"] == f"p1/master_keys/{folder}/{SID}/{GUID}"
        assert found["chromium_profiles"][0]["local_state_path"] == (
            f"p1/local_state/{folder}/AppData/Local/Google/Chrome/User Data/Local State"
        )
        assert files_below(output_dir) == [
            f"p1/local_state/{folder}/AppData/Local/Google/Chrome/User Data/Local State",
            f"p1/master_keys/{folder}/{SID}/{GUID}",
        ]

    def test_folder_paths_have_the_form_of_the_file_list_paths(self, add, open_fs, output_dir, config):
        """With the leading "/" of fls: every path of a user starts the same way."""
        for path in (SYSTEM, MASTER_KEY, PREFERRED, LOCAL_STATE):
            add(path, 1)

        manifest, _ = self.collect(open_fs, output_dir, config)

        [unit] = manifest["partitions"]
        [alice] = unit["users"]
        [profile] = alice["chromium_profiles"]
        assert unit["windows_root"] == "/Windows"
        assert unit["hives"]["SYSTEM"]["source_path"].startswith(unit["windows_root"] + "/")
        assert alice["profile_path"] == "/Users/alice"
        assert alice["master_keys"][0]["source_path"].startswith(alice["profile_path"] + "/")
        assert alice["preferred"]["source_path"].startswith(alice["profile_path"] + "/")
        assert profile["profile_root"].startswith(alice["profile_path"] + "/")
        assert profile["local_state_source_path"] == profile["profile_root"] + "/Local State"

    def test_file_list_without_leading_slashes(self, roots, evidence_db, evidence_id, open_fs, output_dir, config):
        """A file list with paths without a leading "/": the folder paths have none either."""
        for path in (SYSTEM, MASTER_KEY, PREFERRED, LOCAL_STATE):
            put(roots[1], path, content_of(path, 1))
            add_to_file_list(evidence_db, evidence_id, path.lstrip("/"), 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        [unit] = manifest["partitions"]
        [alice] = unit["users"]
        [profile] = alice["chromium_profiles"]
        assert unit["windows_root"] == "Windows"
        assert unit["hives"]["SYSTEM"]["source_path"] == SYSTEM.lstrip("/")
        assert alice["sid"] == SID and alice["profile_path"] == "Users/alice"
        assert alice["master_keys"][0]["source_path"] == MASTER_KEY.lstrip("/")
        assert profile["profile_root"] == CHROME_ROOT.lstrip("/")
        assert profile["local_state_source_path"] == LOCAL_STATE.lstrip("/")
        assert counts == {"partitions": 1, "users": 1, "master_keys": 1, "local_states": 1, "failed": 0}

    def test_user_whose_files_are_listed_in_both_forms_is_one_user(
        self, roots, evidence_db, evidence_id, open_fs, output_dir, config,
    ):
        """The master key is listed with a leading "/", the Local State file without one."""
        for path, listed_path in ((MASTER_KEY, MASTER_KEY), (LOCAL_STATE, LOCAL_STATE.lstrip("/"))):
            put(roots[1], path, content_of(path, 1))
            add_to_file_list(evidence_db, evidence_id, listed_path, 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        users = manifest["partitions"][0]["users"]
        assert [user["sid"] for user in users] == [SID]
        assert len(users[0]["master_keys"]) == 1 and len(users[0]["chromium_profiles"]) == 1
        assert counts["users"] == 1

    def test_directory_evidence_is_one_unit_with_partition_zero(self, tmp_path, evidence_db, evidence_id, output_dir, config):
        from core.evidence_fs import MountedFS

        root = tmp_path / "mounted"
        for path in COLLECTED[1]:
            put(root, path, content_of(path, 0))
            add_to_file_list(evidence_db, evidence_id, path, 0)

        manifest, counts = self.collect(MountedFS(root), output_dir, config)

        assert manifest["status"] == "ok"
        [unit] = manifest["partitions"]
        assert unit["partition_index"] == 0
        assert unit["hives"]["SYSTEM"]["local_path"] == "p0/hives/SYSTEM"
        assert unit["users"][0]["master_keys"][0]["local_path"] == f"p0/master_keys/alice/{SID}/{GUID}"
        assert counts["partitions"] == 1


# ---------------------------------------------------------------------------
# One partition: the same files as before
# ---------------------------------------------------------------------------

SID_BOB = "S-1-5-21-1111111111-2222222222-3333333333-1002"
PROTECT_BOB = f"/Users/bob/AppData/Roaming/Microsoft/Protect/{SID_BOB}"

# Local State file of each browser, with the user it belongs to
BROWSER_FILES = {
    "chrome": ("alice", "/Users/alice/AppData/Local/Google/Chrome/User Data/Local State"),
    "edge": ("alice", "/Users/alice/AppData/Local/Microsoft/Edge/User Data/Local State"),
    "brave": ("alice", "/Users/alice/AppData/Local/BraveSoftware/Brave-Browser/User Data/Local State"),
    # Opera keeps its profile under AppData/Roaming, without a "User Data" folder
    "opera": ("bob", "/Users/bob/AppData/Roaming/Opera Software/Opera Stable/Local State"),
    "vivaldi": ("bob", "/Users/bob/AppData/Local/Vivaldi/User Data/Local State"),
}

ONE_INSTALLATION = [
    SYSTEM, SAM, SECURITY,
    MASTER_KEY, f"{PROTECT}/{GUID_2}", PREFERRED,
    f"{PROTECT_BOB}/{GUID}", f"{PROTECT_BOB}/Preferred",
    *(path for _user, path in BROWSER_FILES.values()),
]

# Files that look like one of the kinds and are not at its place
NEAR_MISSES = [
    "/Windows.old/Windows/System32/config/SYSTEM",
    "/Windows.old/Windows/System32/config/SAM",
    "/WINNT/System32/config/SYSTEM",
    "/WINNT/System32/config/SECURITY",
    "/Windows/System32/config/RegBack/SYSTEM",
    "/Windows/System32/config/SOFTWARE",
    "/Windows/System32/config/SYSTEM.LOG1",
    # A Local State file inside a profile folder, and below another folder
    "/Users/alice/AppData/Local/Google/Chrome/User Data/Default/Local State",
    "/Users/bob/AppData/Local/Vivaldi/User Data/Default/Local State",
    "/Backup/Users/alice/AppData/Local/Google/Chrome/User Data/Local State",
    # Opera is under Roaming, the others under Local
    "/Users/bob/AppData/Local/Opera Software/Opera Stable/Local State",
    "/Users/alice/AppData/Roaming/Google/Chrome/User Data/Local State",
    # A master key one folder deeper, one folder higher, and below another folder
    f"{PROTECT}/Backup/{GUID_2}",
    f"/Users/alice/AppData/Roaming/Microsoft/Protect/{GUID_2}",
    f"/Windows.old{MASTER_KEY}",
    f"/Users/alice/AppData/Local/Microsoft/Protect/{SID}/{GUID_2}",
    f"/Windows/System32/Microsoft/Protect/S-1-5-18/User/{GUID_2}",
]


class TestSinglePartition:
    """An image with one partition: what was collected before #93 still is."""

    @pytest.fixture
    def run(self, add, registry_output, opened, open_fs, extractor, output_dir, config, collector):
        for path in [*ONE_INSTALLATION, *NEAR_MISSES]:
            add(path, 1)
        callbacks = mock_callbacks()
        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)
        return SimpleNamespace(
            ok=ok, manifest=read_manifest(output_dir), open_fs=open_fs, opened=opened,
            output_dir=output_dir, collector=collector,
        )

    def test_the_five_browsers_of_before_have_their_paths_of_before(self):
        """The patterns of the five browsers before #215, as literals."""
        from extractors.system.dpapi_decrypt._collector import chromium_local_state_patterns

        patterns = chromium_local_state_patterns()
        for browser, pattern in [
            ("chrome", "Users/*/AppData/Local/Google/Chrome/User Data/Local State"),
            ("edge", "Users/*/AppData/Local/Microsoft/Edge/User Data/Local State"),
            ("brave", "Users/*/AppData/Local/BraveSoftware/Brave-Browser/User Data/Local State"),
            ("opera", "Users/*/AppData/Roaming/Opera Software/Opera Stable/Local State"),
            ("vivaldi", "Users/*/AppData/Local/Vivaldi/User Data/Local State"),
        ]:
            assert [key for key, found in patterns if found == pattern] == [browser]
            assert [found for key, found in patterns if key == browser] == [pattern]
        assert sorted(BROWSER_FILES) == ["brave", "chrome", "edge", "opera", "vivaldi"]

    def test_run_ends_ok_with_one_partition_unit(self, run):
        assert run.ok is True
        assert run.manifest["status"] == "ok" and run.manifest["notes"] == []
        [unit] = run.manifest["partitions"]
        assert unit["partition_index"] == 1
        assert unit["windows_root"] == "/Windows"
        assert finish_status(run.collector) == "success"
        assert run.collector.report_discovered.call_args.kwargs == {"master_keys": 3}

    def test_the_three_hives(self, run):
        [unit] = run.manifest["partitions"]

        assert unit["hives"] == {
            name: {
                "local_path": f"p1/hives/{name}",
                "source_path": path,
                "hash": f"sha256:{sha256_of(path, 1)}",
                "transaction_state": NO_HIVE_STATE,
            }
            for name, path in HIVES.items()
        }

    def test_both_users_with_their_master_keys_and_preferred_file(self, run):
        [unit] = run.manifest["partitions"]
        users = {user["username"]: user for user in unit["users"]}

        assert sorted(users) == ["alice", "bob"]
        assert (users["alice"]["sid"], users["alice"]["profile_path"]) == (SID, "/Users/alice")
        assert (users["bob"]["sid"], users["bob"]["profile_path"]) == (SID_BOB, "/Users/bob")
        assert sorted(
            (key["guid"], key["source_path"], key["local_path"]) for key in users["alice"]["master_keys"]
        ) == sorted([
            (GUID, MASTER_KEY, f"p1/master_keys/alice/{SID}/{GUID}"),
            (GUID_2, f"{PROTECT}/{GUID_2}", f"p1/master_keys/alice/{SID}/{GUID_2}"),
        ])
        assert [(key["guid"], key["source_path"], key["local_path"]) for key in users["bob"]["master_keys"]] == [
            (GUID, f"{PROTECT_BOB}/{GUID}", f"p1/master_keys/bob/{SID_BOB}/{GUID}"),
        ]
        assert users["alice"]["preferred"] == {
            "local_path": f"p1/master_keys/alice/{SID}/Preferred", "source_path": PREFERRED,
        }
        assert users["bob"]["preferred"] == {
            "local_path": f"p1/master_keys/bob/{SID_BOB}/Preferred", "source_path": f"{PROTECT_BOB}/Preferred",
        }
        for user in users.values():
            for key in user["master_keys"]:
                assert key["hash"] == f"sha256:{sha256_of(key['source_path'], 1)}"
                assert (run.output_dir / key["local_path"]).read_bytes() == content_of(key["source_path"], 1)

    def test_each_local_state_is_attached_to_its_user_with_its_browser(self, run):
        [unit] = run.manifest["partitions"]

        attached = {
            profile["browser"]: (user["username"], profile["local_state_source_path"])
            for user in unit["users"] for profile in user["chromium_profiles"]
        }
        assert attached == BROWSER_FILES
        # Each file is attached once, and no user without a SID was made for one
        assert sum(len(user["chromium_profiles"]) for user in unit["users"]) == 5
        assert [user["sid"] for user in unit["users"] if user["sid"].startswith("UNKNOWN-")] == []
        for user in unit["users"]:
            for profile in user["chromium_profiles"]:
                browser, source = profile["browser"], profile["local_state_source_path"]
                # The copy is at the path below Users/ (#215)
                below_users = source.split("/Users/", 1)[1]
                assert below_users.startswith(user["username"] + "/"), browser
                assert profile["local_state_path"] == f"p1/local_state/{below_users}"
                assert profile["local_state_hash"] == f"sha256:{sha256_of(source, 1)}"
                assert (run.output_dir / profile["local_state_path"]).read_bytes() == content_of(source, 1)

    def test_profile_root_of_each_browser(self, run):
        [unit] = run.manifest["partitions"]
        roots_by_browser = {
            profile["browser"]: profile["profile_root"]
            for user in unit["users"] for profile in user["chromium_profiles"]
        }

        assert roots_by_browser == {
            "chrome": "/Users/alice/AppData/Local/Google/Chrome/User Data",
            "edge": "/Users/alice/AppData/Local/Microsoft/Edge/User Data",
            "brave": "/Users/alice/AppData/Local/BraveSoftware/Brave-Browser/User Data",
            "opera": "/Users/bob/AppData/Roaming/Opera Software/Opera Stable",
            "vivaldi": "/Users/bob/AppData/Local/Vivaldi/User Data",
        }

    def test_nothing_else_is_collected(self, run):
        listed = [f["logical_path"] for f in run.manifest["files"]]

        assert sorted(listed) == sorted(ONE_INSTALLATION)
        assert {f["copy_status"] for f in run.manifest["files"]} == {"ok"}
        assert {f["partition_index"] for f in run.manifest["files"]} == {1}
        for path in NEAR_MISSES:
            assert path not in listed, path
            assert path not in run.open_fs.read_paths, path
        assert sorted(run.open_fs.read_paths) == sorted(ONE_INSTALLATION)
        assert len(files_below(run.output_dir)) == len(ONE_INSTALLATION) + 1  # and the manifest

    def test_only_the_open_partition_is_used_and_nothing_is_searched(self, run, registry_output):
        assert run.opened == {}
        assert run.open_fs.scanned_patterns == [] and run.open_fs.walked_paths == []
        # The hives are those of the image, not those of the Registry Reader output
        assert (run.output_dir / "p1/hives/SYSTEM").read_bytes() == content_of(SYSTEM, 1)

    def test_counts(self, add, open_fs, output_dir, config):
        for path in [*ONE_INSTALLATION, *NEAR_MISSES]:
            add(path, 1)
        manifest = new_manifest("run-1", "1.0")

        counts = collect_dpapi_evidence(open_fs, output_dir, manifest, config, mock_callbacks())

        assert counts == {"partitions": 1, "users": 2, "master_keys": 3, "local_states": 5, "failed": 0}

    def test_extracted_files_has_one_row_per_file(self, run, evidence_db):
        rows = evidence_db.execute(
            "SELECT source_path, partition_index, status, sha256 FROM extracted_files WHERE extractor_name = ?",
            (NAME,),
        ).fetchall()

        assert sorted(tuple(row) for row in rows) == sorted(
            (path, 1, "ok", sha256_of(path, 1)) for path in ONE_INSTALLATION
        )


# ---------------------------------------------------------------------------
# How a run can end
# ---------------------------------------------------------------------------

class TestExtractionEndings:
    def test_file_that_cannot_be_copied(
        self, add, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        add(SYSTEM, 1)
        add(LOCAL_STATE, 1)
        add_to_file_list(evidence_db, evidence_id, MASTER_KEY, 1, inode="77")  # not on the partition

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        failed = [f for f in manifest["files"] if f["copy_status"] == "error"]
        assert [(f["logical_path"], f["partition_index"]) for f in failed] == [(MASTER_KEY, 1)]
        assert failed[0]["error_message"] and "local_filename" not in failed[0] and "sha256" not in failed[0]
        # A file that was not copied is in no partition unit
        [unit] = manifest["partitions"]
        assert [user["sid"] for user in unit["users"]] == ["UNKNOWN-alice"]
        assert unit["users"][0]["master_keys"] == []
        assert collector.report_failed.call_args.kwargs == {"files": 1}
        assert finish_status(collector) == "partial"
        rows = evidence_db.execute(
            "SELECT source_path, status FROM extracted_files WHERE extractor_name = ? ORDER BY source_path",
            (NAME,),
        ).fetchall()
        assert (MASTER_KEY, "error") in [tuple(row) for row in rows]

    def test_unreadable_partition_is_skipped(
        self, two_installations, monkeypatch, open_fs, extractor, output_dir, config, collector,
    ):
        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            raise RuntimeError(f"Cannot open filesystem of partition {partition_index}")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        assert [part["partition_index"] for part in manifest["partitions"]] == [1]
        assert sorted(s["logical_path"] for s in manifest["skipped_files"]) == sorted(COLLECTED[2])
        assert sorted(open_fs.read_paths) == sorted(COLLECTED[1])
        assert not (output_dir / "p2").exists()

    @pytest.mark.parametrize("cancelled, status", [(True, "cancelled"), (False, "ok")])
    def test_cancelled_run_is_recorded_and_not_reused(
        self, two_installations, opened, open_fs, extractor, output_dir, config, collector, cancelled, status,
    ):
        callbacks = mock_callbacks()
        if cancelled:
            callbacks.is_cancelled = cancel_after(3)  # partition 1, its first two files

        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == status
        assert has_reusable_output(extractor, output_dir) is not cancelled
        assert finish_status(collector) == ("cancelled" if cancelled else "success")
        if cancelled:
            assert "Extraction cancelled by user" in manifest["notes"]
            assert len(manifest["files"]) == 2
            assert opened == {}

    def test_no_dpapi_file_in_the_file_list(
        self, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        add_to_file_list(evidence_db, evidence_id, "/Data/readme.txt", 1)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "skipped"
        assert manifest["partitions"] == [] and manifest["files"] == []
        assert manifest["notes"] == ["No DPAPI files found in the file list"]
        assert open_fs.scanned_patterns == [] and open_fs.read_paths == []
        assert finish_status(collector) == "success"

    def test_cancel_while_the_file_list_was_searched_and_no_dpapi_file_found(
        self, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        """A cancel during the file list query that found nothing ends cancelled (#190)."""
        add_to_file_list(evidence_db, evidence_id, "/Data/readme.txt", 1)
        callbacks = mock_callbacks()
        callbacks.is_cancelled.return_value = True

        extractor.run_extraction(open_fs, output_dir, config, callbacks)

        manifest = read_manifest(output_dir)
        assert manifest["status"] == "cancelled"
        assert "Extraction cancelled by user" in manifest["notes"]
        assert manifest["files"] == []
        assert finish_status(collector) == "cancelled"

    def test_no_file_list_ends_with_error_and_uses_no_other_hives(
        self, roots, registry_output, open_fs, extractor, output_dir, config, collector,
    ):
        put(roots[1], SYSTEM, content_of(SYSTEM, 1))
        callbacks = mock_callbacks()

        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)

        assert ok is False
        assert read_manifest(output_dir)["status"] == "error"
        assert callbacks.on_error.call_args.args[0] == "File list required"
        assert open_fs.scanned_patterns == [] and open_fs.read_paths == []
        assert files_below(output_dir) == ["manifest.json"]
        assert has_reusable_output(extractor, output_dir) is False
        assert finish_status(collector) == "error"


# ---------------------------------------------------------------------------
# Manifests of both formats
# ---------------------------------------------------------------------------

class TestManifestPartitions:
    def test_manifest_with_partitions(self):
        units = [
            {"partition_index": 1, "windows_root": "Windows", "hives": {}, "users": []},
            {"partition_index": 2, "windows_root": None, "hives": {}, "users": []},
        ]

        assert manifest_partitions({"partitions": units}) == units

    def test_manifest_without_files_has_no_unit(self):
        assert manifest_partitions(new_manifest("run-1", "1.0")) == []

    def test_manifest_from_before_the_change_is_one_unit_without_a_number(self):
        hives = {"SYSTEM": {"local_path": "hives/SYSTEM", "hash": "sha256:aa"}}
        users = [{"sid": SID, "username": "alice", "profile_path": "Users/alice", "master_keys": []}]
        old = {"run_id": "r0", "windows_root": "Windows", "hives": hives, "users": users, "files": []}

        assert manifest_partitions(old) == [{"partition_index": None, "hives": hives, "users": users}]

    def test_old_manifest_without_hives_and_users(self):
        assert manifest_partitions({"run_id": "r0"}) == [{"partition_index": None, "hives": {}, "users": []}]


# ---------------------------------------------------------------------------
# The Local State file of every browser of the Chromium table (#215)
# ---------------------------------------------------------------------------

OPERA_GX_STATE = "/Users/alice/AppData/Roaming/Opera Software/Opera GX Stable/Local State"
CHROME_BETA_STATE = "/Users/alice/AppData/Local/Google/Chrome Beta/User Data/Local State"
YANDEX_STATE = "/Users/bob/AppData/Local/Yandex/YandexBrowser/User Data/Local State"
# Comet has two Windows roots
COMET_STATE = "/Users/bob/AppData/Local/Comet/User Data/Local State"
COMET_PERPLEXITY_STATE = "/Users/bob/AppData/Local/Perplexity/Comet/User Data/Local State"


def system_of_root(root: str) -> str:
    """The system of a profile root of the Chromium table, by the folder it starts with."""
    lower = root.strip("/").lower()
    for prefix, system in (
        ("users/*/appdata/", "windows"),
        ("users/*/library/", "macos"),
        ("home/*/", "linux"),
    ):
        if lower.startswith(prefix):
            return system
    raise AssertionError(f"profile root of no known system: {root}")


class TestLocalStateOfEveryBrowser:
    def collect(self, open_fs, output_dir, config):
        manifest = new_manifest("run-1", "1.0")
        counts = collect_dpapi_evidence(open_fs, output_dir, manifest, config, mock_callbacks())
        return manifest, counts

    def profiles_of(self, manifest) -> dict:
        """username -> chromium_profiles of the one partition unit."""
        [unit] = manifest["partitions"]
        return {user["username"]: user["chromium_profiles"] for user in unit["users"]}

    def test_opera_gx_chrome_beta_yandex_and_both_roots_of_comet(self, add, open_fs, output_dir, config):
        for path in (
            MASTER_KEY, f"{PROTECT_BOB}/{GUID}",
            OPERA_GX_STATE, CHROME_BETA_STATE, YANDEX_STATE, COMET_STATE, COMET_PERPLEXITY_STATE,
        ):
            add(path, 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        def profile(browser, source):
            root = source.rsplit("/", 1)[0]
            return {
                "browser": browser,
                "profile_root": root,
                "local_state_path": "p1/local_state/" + source.split("/Users/", 1)[1],
                "local_state_source_path": source,
                "local_state_hash": f"sha256:{sha256_of(source, 1)}",
            }

        assert manifest["status"] == "ok"
        assert self.profiles_of(manifest) == {
            "alice": [
                profile("chrome_beta", CHROME_BETA_STATE),
                profile("opera_gx", OPERA_GX_STATE),
            ],
            "bob": [
                profile("comet", COMET_STATE),
                profile("comet", COMET_PERPLEXITY_STATE),
                profile("yandex", YANDEX_STATE),
            ],
        }
        [unit] = manifest["partitions"]
        assert {user["username"]: user["sid"] for user in unit["users"]} == {"alice": SID, "bob": SID_BOB}
        for profiles in self.profiles_of(manifest).values():
            for found in profiles:
                copy = output_dir / found["local_state_path"]
                assert copy.read_bytes() == content_of(found["local_state_source_path"], 1)
        assert counts["local_states"] == 5

    def test_browser_and_user_that_gave_the_same_folder_name(self, add, open_fs, output_dir, config):
        """"chrome" with user "beta_x" and "chrome_beta" with user "x" were both
        copied to "chrome_beta_x": each has a copy of its own."""
        chrome_state = "/Users/beta_x/AppData/Local/Google/Chrome/User Data/Local State"
        chrome_beta_state = "/Users/x/AppData/Local/Google/Chrome Beta/User Data/Local State"
        add(chrome_state, 1)
        add(chrome_beta_state, 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        assert manifest["status"] == "ok" and manifest["notes"] == []
        profiles = self.profiles_of(manifest)
        assert [(p["browser"], p["local_state_path"]) for p in profiles["beta_x"]] == [
            ("chrome", "p1/local_state/beta_x/AppData/Local/Google/Chrome/User Data/Local State"),
        ]
        assert [(p["browser"], p["local_state_path"]) for p in profiles["x"]] == [
            ("chrome_beta", "p1/local_state/x/AppData/Local/Google/Chrome Beta/User Data/Local State"),
        ]
        assert (output_dir / profiles["beta_x"][0]["local_state_path"]).read_bytes() == content_of(chrome_state, 1)
        assert (output_dir / profiles["x"][0]["local_state_path"]).read_bytes() == content_of(chrome_beta_state, 1)
        assert {f["copy_status"] for f in manifest["files"]} == {"ok"}
        assert counts["local_states"] == 2 and counts["failed"] == 0

    def test_every_windows_root_of_the_table_has_its_local_state_path(self):
        """A key of the table with a Windows root and no Local State path fails
        here, also a key added to the table later."""
        from extractors.browser.chromium._patterns import CHROMIUM_BROWSERS
        from extractors.system.dpapi_decrypt._collector import chromium_local_state_patterns

        patterns = chromium_local_state_patterns()
        without_windows_root = []
        for browser, info in CHROMIUM_BROWSERS.items():
            windows_roots = {
                root.strip("/") for root in info["profile_roots"] if system_of_root(root) == "windows"
            }
            if not windows_roots:
                without_windows_root.append(browser)
            assert sorted(pattern for key, pattern in patterns if key == browser) == sorted(
                f"{root}/Local State" for root in windows_roots
            ), browser
        # The one key of the table without a Windows root (#13)
        assert without_windows_root == ["vivaldi_snapshot"]
        assert {key for key, _pattern in patterns} == set(CHROMIUM_BROWSERS) - {"vivaldi_snapshot"}
        # One browser per pattern
        assert len({pattern.lower() for _key, pattern in patterns}) == len(patterns)

    def test_local_state_of_every_windows_root_is_collected_for_its_browser(
        self, add, open_fs, output_dir, config,
    ):
        from extractors.browser.chromium._patterns import CHROMIUM_BROWSERS

        expected = {}
        for browser, info in CHROMIUM_BROWSERS.items():
            for root in info["profile_roots"]:
                if system_of_root(root) == "windows":
                    path = "/" + root.strip("/").replace("*", "alice") + "/Local State"
                    expected[path] = browser
        add(MASTER_KEY, 1)
        for path in expected:
            add(path, 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        [profiles] = self.profiles_of(manifest).values()
        assert {p["local_state_source_path"]: p["browser"] for p in profiles} == expected
        assert len(profiles) == len(expected) == counts["local_states"]
        assert len({p["local_state_path"] for p in profiles}) == len(profiles)

    def test_local_state_of_a_macos_or_linux_root_is_not_collected(self, add, open_fs, output_dir, config):
        add(MASTER_KEY, 1)
        add("/Users/alice/Library/Application Support/Google/Chrome/Local State", 1)
        add("/home/alice/.config/google-chrome/Local State", 1)
        add("/Users/alice/Library/Application Support/Vivaldi Snapshot/Local State", 1)

        manifest, counts = self.collect(open_fs, output_dir, config)

        assert self.profiles_of(manifest) == {"alice": []}
        assert counts["local_states"] == 0
