"""DPAPI Decrypt, decryption: every partition is one unit (issue #93).

A master key can only be unlocked with the hives of its own Windows
installation, and a Chromium key only decrypts values of its own profile. The
pipeline therefore works per partition: the secrets of the hives of a
partition unlock only the master keys of that partition, these unwrap only
its Local State keys, and a Chromium key is only tried on rows of its
partition. Inside a partition the keys of other users stay a fallback.

The ``core.dpapi`` functions for hives, master keys and Local State files are
replaced by stand-ins whose result depends on the bytes they are given, so a
test can tell which hive, master key and key reached which call. The values
themselves are real AES-GCM ``v10`` blobs, decrypted by the real
``decrypt_v10_blob``.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import core.dpapi
from core.dpapi import (
    BootKeyError,
    ChromiumKeyError,
    ChromiumKeyResult,
    DPAPISystemKeys,
    MasterKeyError,
    MasterKeyResult,
    NTLMHashResult,
)
from core.statistics_collector import StatisticsCollector
from extractors.system.dpapi_decrypt import _pipeline
from extractors.system.dpapi_decrypt._pipeline import (
    ChromiumKey,
    _keys_for_partition,
    _partition_number,
    run_dpapi_pipeline,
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

SID_ALICE = "S-1-5-21-1111111111-2222222222-3333333333-1001"
SID_BOB = "S-1-5-21-1111111111-2222222222-3333333333-1002"
GUID_A = "aaaaaaaa-0000-4000-8000-000000000001"
GUID_B = "bbbbbbbb-0000-4000-8000-000000000002"
GUID_C = "cccccccc-0000-4000-8000-000000000003"

LOCAL_STATE_PATHS = {
    "chrome": "/Users/{user}/AppData/Local/Google/Chrome/User Data/Local State",
    "edge": "/Users/{user}/AppData/Local/Microsoft/Edge/User Data/Local State",
}
ROW_SOURCES = {
    "credentials": "Users/{user}/AppData/Local/Google/Chrome/User Data/Default/Login Data",
    "cookies": "Users/{user}/AppData/Local/Google/Chrome/User Data/Default/Network/Cookies",
    "credit_cards": "Users/{user}/AppData/Local/Google/Chrome/User Data/Default/Web Data",
}
DECRYPTED_COLUMN = {
    "credentials": "password_value_decrypted",
    "cookies": "decrypted_value",
    "credit_cards": "card_number_decrypted",
}
TABLES = list(ROW_SOURCES)


# ---------------------------------------------------------------------------
# Test material: what the stand-ins read
# ---------------------------------------------------------------------------

def system_hive(tag: str) -> bytes:
    return f"SYSTEM-hive:{tag}".encode()


def sam_hive(tag: str, accounts: dict) -> bytes:
    """``accounts``: SID -> user name."""
    return json.dumps({"tag": tag, "accounts": accounts}).encode()


def security_hive(tag: str) -> bytes:
    return f"SECURITY-hive:{tag}".encode()


def boot_key_of(tag: str) -> bytes:
    return b"bootkey[" + system_hive(tag) + b"]"


def ntlm_of(tag: str, sid: str) -> bytes:
    """NTLM hash of an account: depends on the SAM and SYSTEM hives of ``tag``."""
    return b"ntlm[" + tag.encode() + b"|" + boot_key_of(tag) + b"|" + sid.encode() + b"]"


def machine_key_of(tag: str) -> bytes:
    return b"machine[" + security_hive(tag) + b"|" + boot_key_of(tag) + b"]"


def master_key_file(tag: str, guid: str, lock: bytes, secret: str) -> bytes:
    """A master key file: ``lock`` is the secret that unlocks it, ``secret`` what it holds."""
    return json.dumps({"tag": tag, "guid": guid, "lock": lock.decode(), "secret": secret}).encode()


def local_state_file(tag: str, guid: str, needs: str, aes_key: bytes) -> bytes:
    """A Local State file: its key is wrapped with master key ``guid`` holding ``needs``."""
    return json.dumps(
        {"tag": tag, "master_key_guid": guid, "needs": needs, "aes_key": aes_key.hex()}
    ).encode()


def aes(label: str) -> bytes:
    """A 32-byte AES key."""
    return hashlib.sha256(label.encode()).digest()


def v10(aes_key: bytes, plaintext: str) -> bytes:
    """A Chromium v10 value: AES-256-GCM with a fixed nonce."""
    nonce = b"\x00" * 12
    return b"v10" + nonce + AESGCM(aes_key).encrypt(nonce, plaintext.encode(), None)


@dataclass
class FakeMasterKeyFile:
    tag: str
    guid: str
    lock: bytes
    secret: bytes


class FakeDpapi:
    """Stand-ins for the ``core.dpapi`` functions of phases 1 to 4; every call is recorded."""

    def __init__(self) -> None:
        self.boot_key_calls: list[bytes] = []
        self.ntlm_calls: list[tuple[str, bytes]] = []          # (tag of the SAM hive, boot key)
        self.system_key_calls: list[tuple[bytes, bytes]] = []  # (SECURITY hive, boot key)
        self.unlock_calls: list[tuple[str, str, str, bytes]] = []  # (method, tag, GUID, secret tried)
        self.unwrap_calls: list[dict] = []
        self.v10_calls: list[tuple[bytes, bytes]] = []         # (value, AES key tried)

    def install(self, monkeypatch) -> None:
        for name in (
            "extract_boot_key", "extract_ntlm_hashes", "extract_dpapi_system_keys",
            "parse_master_key_file", "decrypt_master_key_with_ntlm",
            "decrypt_master_key_with_password", "decrypt_master_key_with_key",
            "extract_chromium_key", "unwrap_chromium_key", "decrypt_v10_blob",
        ):
            monkeypatch.setattr(_pipeline, name, getattr(self, name))

    # Phase 1 and 2: hives
    def extract_boot_key(self, system_bytes: bytes) -> bytes:
        self.boot_key_calls.append(system_bytes)
        if not system_bytes.startswith(b"SYSTEM-hive:"):
            raise BootKeyError("not a SYSTEM hive")
        return b"bootkey[" + system_bytes + b"]"

    def extract_ntlm_hashes(self, sam_bytes: bytes, boot_key: bytes) -> dict:
        sam = json.loads(sam_bytes)
        self.ntlm_calls.append((sam["tag"], boot_key))
        return {
            sid: NTLMHashResult(
                rid=int(sid.rsplit("-", 1)[-1]),
                username=username,
                sid=sid,
                ntlm_hash=b"ntlm[" + sam["tag"].encode() + b"|" + boot_key + b"|" + sid.encode() + b"]",
                lm_hash=None,
            )
            for sid, username in sam["accounts"].items()
        }

    def extract_dpapi_system_keys(self, security_bytes: bytes, boot_key: bytes) -> DPAPISystemKeys:
        self.system_key_calls.append((security_bytes, boot_key))
        return DPAPISystemKeys(
            machine_key=b"machine[" + security_bytes + b"|" + boot_key + b"]",
            user_key=b"user[" + security_bytes + b"|" + boot_key + b"]",
        )

    # Phase 3: master keys
    def parse_master_key_file(self, data: bytes) -> FakeMasterKeyFile:
        parsed = json.loads(data)
        return FakeMasterKeyFile(
            tag=parsed["tag"], guid=parsed["guid"],
            lock=parsed["lock"].encode(), secret=parsed["secret"].encode(),
        )

    def _unlock(self, method: str, mk_file: FakeMasterKeyFile, secret: bytes) -> MasterKeyResult:
        self.unlock_calls.append((method, mk_file.tag, mk_file.guid, secret))
        if mk_file.lock != secret:
            raise MasterKeyError("wrong secret")
        return MasterKeyResult(guid=mk_file.guid, decrypted_key=mk_file.secret, method=method, verified=True)

    def decrypt_master_key_with_ntlm(self, mk_file, ntlm_hash: bytes, sid: str) -> MasterKeyResult:
        return self._unlock("ntlm_hash", mk_file, ntlm_hash)

    def decrypt_master_key_with_password(self, mk_file, password: str, sid: str) -> MasterKeyResult:
        return self._unlock("password", mk_file, b"password:" + password.encode())

    def decrypt_master_key_with_key(self, mk_file, key: bytes) -> MasterKeyResult:
        return self._unlock("key", mk_file, key)

    # Phase 4: Local State
    def extract_chromium_key(self, local_state_bytes: bytes) -> bytes:
        return local_state_bytes

    def unwrap_chromium_key(self, dpapi_blob: bytes, master_keys: dict, local_state_path: str = ""):
        state = json.loads(dpapi_blob)
        self.unwrap_calls.append({
            "tag": state["tag"],
            "master_keys": dict(master_keys),
            "local_state_path": local_state_path,
        })
        master_key = master_keys.get(state["master_key_guid"])
        if master_key is None:
            raise ChromiumKeyError(f"Master key {state['master_key_guid']} not found in provided key set")
        if master_key != state["needs"].encode():
            raise ChromiumKeyError("DPAPI blob decryption failed")
        return ChromiumKeyResult(
            aes_key=bytes.fromhex(state["aes_key"]),
            master_key_guid=state["master_key_guid"],
            local_state_path=local_state_path,
        )

    # Phase 5: the real AES-GCM decryption, recorded
    def decrypt_v10_blob(self, encrypted_blob: bytes, aes_key: bytes):
        self.v10_calls.append((bytes(encrypted_blob), aes_key))
        return core.dpapi.decrypt_v10_blob(encrypted_blob, aes_key)

    def keys_tried_on(self, value: bytes) -> list[bytes]:
        return [key for blob, key in self.v10_calls if blob == value]


class Workspace:
    """Output folder of a collection run: the copies and the manifest.

    The manifest is written as the collector writes it: folder paths in the
    form of the file list paths (with a leading "/"), hashes as
    ``sha256:<hex>``. With ``old_format`` it is the manifest from before #93.
    """

    def __init__(self, output_dir: Path, old_format: bool = False) -> None:
        self.dir = output_dir
        self.old_format = old_format
        self.units: dict = {}
        output_dir.mkdir(parents=True, exist_ok=True)

    def _unit(self, partition) -> dict:
        return self.units.setdefault(
            partition, {"partition_index": partition, "windows_root": None, "hives": {}, "users": []},
        )

    def _prefix(self, partition) -> str:
        return "" if self.old_format else f"p{partition}/"

    def _write(self, rel_path: str, content: bytes) -> str:
        """Write a copy; returns its SHA-256 (hex)."""
        target = self.dir / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        return hashlib.sha256(content).hexdigest()

    def _root(self) -> str:
        """Start of a folder path: the old manifest wrote them without a leading "/"."""
        return "" if self.old_format else "/"

    def hives(self, partition, tag: str, accounts: dict, names=("SYSTEM", "SAM", "SECURITY")) -> None:
        unit = self._unit(partition)
        unit["windows_root"] = f"{self._root()}Windows"
        contents = {
            "SYSTEM": system_hive(tag), "SAM": sam_hive(tag, accounts), "SECURITY": security_hive(tag),
        }
        for name in names:
            local_path = f"{self._prefix(partition)}hives/{name}"
            info = {"local_path": local_path, "hash": f"sha256:{self._write(local_path, contents[name])}"}
            if not self.old_format:
                info["source_path"] = f"/Windows/System32/config/{name}"
            unit["hives"][name] = info

    def _user(self, partition, username: str, sid: str) -> dict:
        unit = self._unit(partition)
        for user in unit["users"]:
            if user["sid"] == sid and user["username"] == username:
                return user
        user = {
            "sid": sid, "username": username, "profile_path": f"{self._root()}Users/{username}",
            "master_keys": [], "preferred": None, "chromium_profiles": [],
        }
        unit["users"].append(user)
        return user

    def master_key(self, partition, tag: str, username: str, sid: str, guid: str, lock: bytes, secret: str) -> str:
        """Add a master key file; returns its SHA-256 (the manifest has ``sha256:<hex>``)."""
        if self.old_format:
            local_path = f"master_keys/{sid}/{guid}"
        else:
            local_path = f"p{partition}/master_keys/{username}/{sid}/{guid}"
        digest = self._write(local_path, master_key_file(tag, guid, lock, secret))
        info = {"guid": guid, "local_path": local_path, "hash": f"sha256:{digest}"}
        if not self.old_format:
            info["source_path"] = f"/Users/{username}/AppData/Roaming/Microsoft/Protect/{sid}/{guid}"
        self._user(partition, username, sid)["master_keys"].append(info)
        return digest

    def local_state(
        self, partition, tag: str, username: str, sid: str, guid: str, needs: str, aes_key: bytes,
        browser: str = "chrome",
    ) -> str:
        """Add a Local State file; returns its SHA-256 (the manifest has ``sha256:<hex>``)."""
        local_path = f"{self._prefix(partition)}local_state/{browser}_{username}/Local State"
        source_path = LOCAL_STATE_PATHS[browser].format(user=username)
        digest = self._write(local_path, local_state_file(tag, guid, needs, aes_key))
        profile = {
            "browser": browser,
            "profile_root": self._root() + source_path.rsplit("/", 1)[0].lstrip("/"),
            "local_state_path": local_path,
            "local_state_hash": f"sha256:{digest}",
        }
        if not self.old_format:
            profile["local_state_source_path"] = source_path
        self._user(partition, username, sid)["chromium_profiles"].append(profile)
        return digest

    def chrome_user(self, partition, tag: str, username: str, sid: str, guid: str, aes_key: bytes) -> None:
        """A user whose master key is unlocked by the NTLM hash of ``tag``'s hives."""
        secret = f"masterkey-{tag}-{username}"
        self.master_key(partition, tag, username, sid, guid, ntlm_of(tag, sid), secret)
        self.local_state(partition, tag, username, sid, guid, secret, aes_key)

    def second_browser(self, partition, tag: str, username: str, sid: str, guid: str, aes_key: bytes,
                       browser: str = "edge") -> None:
        """Another browser of a user of ``chrome_user``, wrapped with the same master key."""
        self.local_state(partition, tag, username, sid, guid, f"masterkey-{tag}-{username}", aes_key, browser)

    def write_manifest(self) -> None:
        if self.old_format:
            [unit] = self.units.values()
            manifest = {
                "run_id": "20261101_120000_abcdef12",
                "timestamp": "2026-11-01T12:00:00+00:00",
                "extractor": "system_dpapi_decrypt",
                "version": "0.50.0",
                "windows_root": "Windows",
                "hives": unit["hives"],
                "users": unit["users"],
                "files": [],
            }
        else:
            manifest = {
                "run_id": "run-1",
                "extractor": "system_dpapi_decrypt",
                "status": "ok",
                "notes": [],
                "partitions": [self.units[index] for index in sorted(self.units)],
                "files": [],
            }
        (self.dir / "manifest.json").write_text(json.dumps(manifest))


# ---------------------------------------------------------------------------
# Rows of the browser extractors
# ---------------------------------------------------------------------------

def add_row(conn, evidence_id: int, table: str, value: bytes, partition, user: str = "alice",
            browser: str = "chrome", source_path: str | None = None) -> int:
    """Add an encrypted value as the browser extractors store it; returns the row id."""
    if source_path is None:
        source_path = ROW_SOURCES[table].format(user=user)
    if table == "credentials":
        cursor = conn.execute(
            "INSERT INTO credentials (evidence_id, browser, origin_url, password_value_encrypted, "
            "run_id, source_path, partition_index) VALUES (?, ?, 'https://example.com', ?, 'r0', ?, ?)",
            (evidence_id, browser, value, source_path, partition),
        )
    elif table == "cookies":
        cursor = conn.execute(
            "INSERT INTO cookies (evidence_id, browser, name, domain, encrypted_value, run_id, "
            "source_path, partition_index) VALUES (?, ?, 'sid', 'example.com', ?, 'r0', ?, ?)",
            (evidence_id, browser, value, source_path, partition),
        )
    else:
        cursor = conn.execute(
            "INSERT INTO credit_cards (evidence_id, browser, card_number_encrypted, run_id, "
            "source_path, partition_index) VALUES (?, ?, ?, 'r0', ?, ?)",
            (evidence_id, browser, value, source_path, partition),
        )
    conn.commit()
    return int(cursor.lastrowid)


def row_state(conn, table: str, row_id: int) -> tuple:
    """(decrypt_status, decrypted value) of a row."""
    return tuple(conn.execute(
        f"SELECT decrypt_status, {DECRYPTED_COLUMN[table]} FROM {table} WHERE id = ?", (row_id,)
    ).fetchone())


def audit_of(conn, table: str, row_id: int) -> tuple:
    """(status, chromium_app_key_id) of the one decrypt_audit row of a value."""
    rows = conn.execute(
        "SELECT status, chromium_app_key_id FROM decrypt_audit WHERE target_table = ? AND target_id = ?",
        (table, row_id),
    ).fetchall()
    assert len(rows) == 1, rows
    return tuple(rows[0])


def app_key_id(conn, partition, sid: str, browser: str = "chrome") -> int:
    """Id of the chromium_app_keys row of a user's Local State file."""
    rows = conn.execute(
        "SELECT id FROM chromium_app_keys WHERE sid = ? AND browser = ? AND partition_index IS ?",
        (sid, browser, partition),
    ).fetchall()
    assert len(rows) == 1, rows
    return rows[0][0]


@pytest.fixture
def evidence_id(case_context):
    return case_context.evidence_id


@pytest.fixture
def fake(monkeypatch):
    dpapi = FakeDpapi()
    dpapi.install(monkeypatch)
    return dpapi


@pytest.fixture
def output_dir(tmp_path):
    return tmp_path / "case" / "evidences" / "EVID" / "dpapi_decrypt"


@pytest.fixture
def workspace(output_dir):
    return Workspace(output_dir)


@pytest.fixture
def run(output_dir, evidence_db, evidence_id):
    """Run the pipeline; returns its summary. ``run.callbacks`` are those of the last run."""

    def run_pipeline(**config):
        run_pipeline.callbacks = mock_callbacks()
        return run_dpapi_pipeline(
            output_dir, evidence_db, evidence_id, {"run_id": "run-1", **config}, run_pipeline.callbacks,
        )

    return run_pipeline


def warnings_of(callbacks) -> list[str]:
    """The warning lines of the run log."""
    return [
        call.args[0] for call in callbacks.on_log.call_args_list
        if len(call.args) > 1 and call.args[1] == "warning"
    ]


@pytest.fixture
def two_installations(workspace):
    """Partitions 1 and 2: each its own hives, user alice (same SID) and Chrome key."""
    workspace.hives(1, "p1", {SID_ALICE: "alice"})
    workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
    workspace.hives(2, "p2", {SID_ALICE: "alice"})
    workspace.chrome_user(2, "p2", "alice", SID_ALICE, GUID_B, aes("chrome-p2"))
    workspace.write_manifest()
    return workspace


# ---------------------------------------------------------------------------
# Phases 1 to 3: the hives of a partition unlock only its master keys
# ---------------------------------------------------------------------------

class TestMasterKeysPerPartition:
    def test_each_master_key_is_unlocked_with_the_hives_of_its_partition(
        self, two_installations, fake, run, evidence_db,
    ):
        summary = run()

        assert summary["partitions"] == 2
        assert summary["master_keys_found"] == 2 and summary["master_keys_unlocked"] == 2
        rows = evidence_db.execute(
            "SELECT partition_index, guid, status, unlock_method FROM dpapi_master_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in rows] == [
            (1, GUID_A, "unlocked", "ntlm_hash"),
            (2, GUID_B, "unlocked", "ntlm_hash"),
        ]

    def test_boot_key_of_a_partition_is_only_used_with_its_own_sam_and_security(
        self, two_installations, fake, run,
    ):
        run()

        assert fake.boot_key_calls == [system_hive("p1"), system_hive("p2")]
        assert fake.ntlm_calls == [("p1", boot_key_of("p1")), ("p2", boot_key_of("p2"))]
        assert fake.system_key_calls == [
            (security_hive("p1"), boot_key_of("p1")),
            (security_hive("p2"), boot_key_of("p2")),
        ]

    def test_no_secret_of_one_partition_is_tried_on_a_master_key_of_another(
        self, two_installations, fake, run,
    ):
        run()

        assert fake.unlock_calls, "no master key was tried"
        for method, tag, guid, secret in fake.unlock_calls:
            other = "p2" if tag == "p1" else "p1"
            assert other.encode() not in secret, (method, tag, guid, secret)
        assert ("ntlm_hash", "p1", GUID_A, ntlm_of("p1", SID_ALICE)) in fake.unlock_calls
        assert ("ntlm_hash", "p2", GUID_B, ntlm_of("p2", SID_ALICE)) in fake.unlock_calls

    def test_master_key_that_only_the_other_partition_could_unlock_stays_locked(
        self, workspace, fake, run, evidence_db,
    ):
        """Partition 2 has no hives; its master key has the lock of partition 1's account."""
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
        # The same user and SID on partition 2 (a copied installation), no hives there
        workspace.master_key(2, "p2", "alice", SID_ALICE, GUID_B, ntlm_of("p1", SID_ALICE), "masterkey-p2")
        workspace.local_state(2, "p2", "alice", SID_ALICE, GUID_B, "masterkey-p2", aes("chrome-p2"))
        workspace.write_manifest()

        summary = run()

        rows = evidence_db.execute(
            "SELECT partition_index, guid, status FROM dpapi_master_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in rows] == [(1, GUID_A, "unlocked"), (2, GUID_B, "locked")]
        assert summary["master_keys_unlocked"] == 1
        # The NTLM hash of partition 1 was never tried on it
        assert [call for call in fake.unlock_calls if call[1] == "p2" and b"p1" in call[3]] == []
        assert fake.ntlm_calls == [("p1", boot_key_of("p1"))]
        # ... so the Chromium key of partition 2 is not unwrapped
        keys = evidence_db.execute(
            "SELECT partition_index, status FROM chromium_app_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in keys] == [(1, "decrypted"), (2, "failed")]
        assert summary["chromium_keys"] == 1

    def test_sam_of_a_partition_without_system_hive_is_not_read_with_another_boot_key(
        self, workspace, fake, run, evidence_db,
    ):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
        workspace.hives(2, "p2", {SID_ALICE: "alice"}, names=("SAM", "SECURITY"))
        workspace.chrome_user(2, "p2", "alice", SID_ALICE, GUID_B, aes("chrome-p2"))
        workspace.write_manifest()

        run()

        assert fake.boot_key_calls == [system_hive("p1")]
        assert fake.ntlm_calls == [("p1", boot_key_of("p1"))]
        assert fake.system_key_calls == [(security_hive("p1"), boot_key_of("p1"))]
        statuses = evidence_db.execute(
            "SELECT partition_index, status FROM dpapi_master_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in statuses] == [(1, "unlocked"), (2, "locked")]

    def test_dpapi_system_key_of_a_partition_unlocks_only_its_master_keys(
        self, workspace, fake, run, evidence_db,
    ):
        workspace.hives(1, "p1", {})
        workspace.master_key(1, "p1", "alice", SID_ALICE, GUID_A, machine_key_of("p1"), "masterkey-p1")
        workspace.hives(2, "p2", {})
        # Has the lock of partition 1's machine key
        workspace.master_key(2, "p2", "alice", SID_ALICE, GUID_B, machine_key_of("p1"), "masterkey-p2")
        workspace.write_manifest()

        run()

        rows = evidence_db.execute(
            "SELECT partition_index, status, unlock_method FROM dpapi_master_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in rows] == [
            (1, "unlocked", "dpapi_system_machine"), (2, "locked", None),
        ]
        assert ("key", "p2", GUID_B, machine_key_of("p1")) not in fake.unlock_calls
        assert ("key", "p2", GUID_B, machine_key_of("p2")) in fake.unlock_calls

    def test_account_of_the_same_name_on_another_partition_gives_no_hash(
        self, workspace, fake, run, evidence_db,
    ):
        """Partition 2 has hives without the account: the user gets no NTLM hash from partition 1."""
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
        workspace.hives(2, "p2", {})
        workspace.chrome_user(2, "p2", "alice", SID_ALICE, GUID_B, aes("chrome-p2"))
        workspace.write_manifest()

        run()

        users = evidence_db.execute(
            "SELECT partition_index, ntlm_hash_available, master_keys_unlocked FROM windows_users "
            "ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in users] == [(1, 1, 1), (2, 0, 0)]
        assert [call for call in fake.unlock_calls if call[0] == "ntlm_hash" and call[1] == "p2"] == []

    def test_examiner_password_is_tried_on_every_partition(self, workspace, fake, run, evidence_db):
        for partition, guid in ((1, GUID_A), (2, GUID_B)):
            workspace.hives(partition, f"p{partition}", {})
            workspace.master_key(
                partition, f"p{partition}", "alice", SID_ALICE, guid, b"password:hunter2", f"mk-{partition}",
            )
        workspace.write_manifest()

        run(user_password="hunter2")

        rows = evidence_db.execute(
            "SELECT partition_index, status, unlock_method FROM dpapi_master_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in rows] == [(1, "unlocked", "password"), (2, "unlocked", "password")]


# ---------------------------------------------------------------------------
# Phase 4: a Local State key is unwrapped with the master keys of its partition
# ---------------------------------------------------------------------------

class TestUnwrapPerPartition:
    def test_unwrap_receives_only_the_master_keys_of_the_partition(self, two_installations, fake, run):
        run()

        by_tag = {call["tag"]: call for call in fake.unwrap_calls}
        assert sorted(by_tag) == ["p1", "p2"]
        assert by_tag["p1"]["master_keys"] == {GUID_A: b"masterkey-p1-alice"}
        assert by_tag["p2"]["master_keys"] == {GUID_B: b"masterkey-p2-alice"}

    def test_master_keys_of_all_users_of_the_partition_are_passed(self, workspace, fake, run):
        workspace.hives(1, "p1", {SID_ALICE: "alice", SID_BOB: "bob"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("alice"))
        workspace.chrome_user(1, "p1", "bob", SID_BOB, GUID_B, aes("bob"))
        workspace.hives(2, "p2", {SID_ALICE: "alice"})
        workspace.chrome_user(2, "p2", "alice", SID_ALICE, GUID_C, aes("p2"))
        workspace.write_manifest()

        run()

        for call in fake.unwrap_calls:
            expected = {GUID_A, GUID_B} if call["tag"] == "p1" else {GUID_C}
            assert set(call["master_keys"]) == expected, call

    def test_local_state_wrapped_with_a_master_key_of_another_partition_is_not_unwrapped(
        self, workspace, fake, run, evidence_db,
    ):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
        workspace.hives(2, "p2", {SID_ALICE: "alice"})
        workspace.master_key(2, "p2", "alice", SID_ALICE, GUID_B, ntlm_of("p2", SID_ALICE), "masterkey-p2")
        # Wrapped with the master key of partition 1 (a copied profile)
        workspace.local_state(2, "p2", "alice", SID_ALICE, GUID_A, "masterkey-p1-alice", aes("copied"))
        workspace.write_manifest()

        summary = run()

        rows = evidence_db.execute(
            "SELECT partition_index, status, master_key_guid, error_message FROM chromium_app_keys "
            "ORDER BY partition_index"
        ).fetchall()
        assert tuple(rows[0])[:3] == (1, "decrypted", GUID_A)
        assert tuple(rows[1])[:2] == (2, "failed")
        assert GUID_A in rows[1][3]
        assert summary["chromium_keys"] == 1
        assert [call["master_keys"] for call in fake.unwrap_calls if call["tag"] == "p2"] == [
            {GUID_B: b"masterkey-p2"}
        ]

    def test_same_master_key_guid_on_two_partitions(self, workspace, fake, run, evidence_db):
        """A cloned installation: the same GUID, a different key behind it on each partition."""
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
        workspace.hives(2, "p2", {SID_ALICE: "alice"})
        workspace.chrome_user(2, "p2", "alice", SID_ALICE, GUID_A, aes("chrome-p2"))
        workspace.write_manifest()

        summary = run()

        assert summary["chromium_keys"] == 2
        assert {call["tag"]: call["master_keys"] for call in fake.unwrap_calls} == {
            "p1": {GUID_A: b"masterkey-p1-alice"},
            "p2": {GUID_A: b"masterkey-p2-alice"},
        }

    def test_unwrap_is_given_the_evidence_path_of_the_local_state_file(self, two_installations, fake, run):
        run()

        assert {call["local_state_path"] for call in fake.unwrap_calls} == {
            "/Users/alice/AppData/Local/Google/Chrome/User Data/Local State"
        }


# ---------------------------------------------------------------------------
# Phase 5: a key is only tried on rows of its partition
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("table", TABLES)
class TestValuesPerPartition:
    def test_each_row_is_decrypted_with_the_key_of_its_partition(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        first = add_row(evidence_db, evidence_id, table, v10(aes("chrome-p1"), "secret of p1"), 1)
        second = add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), "secret of p2"), 2)

        summary = run()

        assert row_state(evidence_db, table, first) == ("decrypted", "secret of p1")
        assert row_state(evidence_db, table, second) == ("decrypted", "secret of p2")
        assert audit_of(evidence_db, table, first) == ("decrypted", app_key_id(evidence_db, 1, SID_ALICE))
        assert audit_of(evidence_db, table, second) == ("decrypted", app_key_id(evidence_db, 2, SID_ALICE))
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (2, 0, 0)
        assert summary["other_user_key"] == 0

    def test_row_of_a_partition_without_keys_ends_no_key(
        self, table, workspace, fake, run, evidence_db, evidence_id,
    ):
        """Keys on partition 1 only. The value of partition 2 could be decrypted with that key."""
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("chrome-p1"))
        workspace.write_manifest()
        first = add_row(evidence_db, evidence_id, table, v10(aes("chrome-p1"), "secret of p1"), 1)
        foreign_value = v10(aes("chrome-p1"), "value on partition 2")
        second = add_row(evidence_db, evidence_id, table, foreign_value, 2)

        summary = run()

        assert row_state(evidence_db, table, first) == ("decrypted", "secret of p1")
        assert row_state(evidence_db, table, second) == ("no_key", None)
        assert audit_of(evidence_db, table, second) == ("no_key", None)
        assert fake.keys_tried_on(foreign_value) == []
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (1, 0, 1)

    def test_row_is_never_tried_with_a_key_of_another_partition(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        """Both partitions have a key. The value of partition 2 is encrypted with partition 1's."""
        foreign_value = v10(aes("chrome-p1"), "value on partition 2")
        row = add_row(evidence_db, evidence_id, table, foreign_value, 2)

        summary = run()

        assert fake.keys_tried_on(foreign_value) == [aes("chrome-p2")]
        assert row_state(evidence_db, table, row) == ("failed", None)
        assert audit_of(evidence_db, table, row) == ("failed", None)
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (0, 1, 0)
        assert summary["other_user_key"] == 0

    def test_other_user_of_another_partition_is_no_fallback(
        self, table, workspace, fake, run, evidence_db, evidence_id,
    ):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("alice-p1"))
        workspace.hives(2, "p2", {SID_BOB: "bob"})
        workspace.chrome_user(2, "p2", "bob", SID_BOB, GUID_B, aes("bob-p2"))
        workspace.write_manifest()
        value = v10(aes("bob-p2"), "encrypted with bob's key")
        row = add_row(evidence_db, evidence_id, table, value, 1, user="alice")

        summary = run()

        assert fake.keys_tried_on(value) == [aes("alice-p1")]
        assert row_state(evidence_db, table, row) == ("failed", None)
        assert summary["other_user_key"] == 0


# ---------------------------------------------------------------------------
# Inside a partition: the key of another user is a fallback
# ---------------------------------------------------------------------------

@pytest.fixture
def two_users(workspace):
    """Partition 1: alice and bob, each with a Chrome key. Partition 2: another installation."""
    workspace.hives(1, "p1", {SID_ALICE: "alice", SID_BOB: "bob"})
    workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("alice"))
    workspace.chrome_user(1, "p1", "bob", SID_BOB, GUID_B, aes("bob"))
    workspace.hives(2, "p2", {SID_ALICE: "alice"})
    workspace.chrome_user(2, "p2", "alice", SID_ALICE, GUID_C, aes("p2"))
    workspace.write_manifest()
    return workspace


@pytest.mark.parametrize("table", TABLES)
class TestFallbackInsideAPartition:
    def test_value_encrypted_with_another_users_key_is_decrypted(
        self, table, two_users, fake, run, evidence_db, evidence_id,
    ):
        value = v10(aes("bob"), "encrypted with bob's key")
        row = add_row(evidence_db, evidence_id, table, value, 1, user="alice")

        summary = run()

        assert row_state(evidence_db, table, row) == ("decrypted", "encrypted with bob's key")
        # alice's key first, then bob's; the key of partition 2 is never tried
        assert fake.keys_tried_on(value) == [aes("alice"), aes("bob")]
        assert summary["decrypted"] == 1 and summary["failed"] == 0

    def test_audit_names_the_key_that_decrypted_the_value(
        self, table, two_users, fake, run, evidence_db, evidence_id,
    ):
        own = add_row(evidence_db, evidence_id, table, v10(aes("alice"), "alice's own"), 1, user="alice")
        other = add_row(evidence_db, evidence_id, table, v10(aes("bob"), "bob's key"), 1, user="alice")

        run()

        alice_key = app_key_id(evidence_db, 1, SID_ALICE)
        bob_key = app_key_id(evidence_db, 1, SID_BOB)
        assert alice_key != bob_key
        assert audit_of(evidence_db, table, own) == ("decrypted", alice_key)
        assert audit_of(evidence_db, table, other) == ("decrypted", bob_key)

    def test_other_user_key_counts_the_values_that_needed_the_fallback(
        self, table, two_users, fake, run, evidence_db, evidence_id,
    ):
        add_row(evidence_db, evidence_id, table, v10(aes("alice"), "own 1"), 1, user="alice")
        add_row(evidence_db, evidence_id, table, v10(aes("bob"), "other 1"), 1, user="alice")
        add_row(evidence_db, evidence_id, table, v10(aes("bob"), "own 2"), 1, user="bob")
        add_row(evidence_db, evidence_id, table, v10(aes("alice"), "other 2"), 1, user="bob")
        add_row(evidence_db, evidence_id, table, v10(aes("p2"), "partition 2"), 2, user="alice")

        summary = run()

        assert summary["decrypted"] == 5
        assert summary["other_user_key"] == 2

    def test_value_that_no_key_of_the_partition_decrypts(
        self, table, two_users, fake, run, evidence_db, evidence_id,
    ):
        value = v10(aes("p2"), "encrypted with the key of partition 2")
        row = add_row(evidence_db, evidence_id, table, value, 1, user="alice")

        summary = run()

        assert fake.keys_tried_on(value) == [aes("alice"), aes("bob")]
        assert row_state(evidence_db, table, row) == ("failed", None)
        assert audit_of(evidence_db, table, row) == ("failed", None)
        assert summary["other_user_key"] == 0


class TestKeyOfAnotherUserAsFirstChoice:
    """The user of the row has no key of its own; another user of the partition has one."""

    @pytest.fixture
    def only_bob_has_a_key(self, workspace):
        workspace.hives(1, "p1", {SID_ALICE: "alice", SID_BOB: "bob"})
        workspace.chrome_user(1, "p1", "bob", SID_BOB, GUID_B, aes("bob"))
        workspace.write_manifest()

    def test_value_is_decrypted_and_the_audit_names_the_key(
        self, only_bob_has_a_key, fake, run, evidence_db, evidence_id,
    ):
        row = add_row(evidence_db, evidence_id, "credentials", v10(aes("bob"), "bob's key"), 1, user="alice")

        run()

        assert row_state(evidence_db, "credentials", row) == ("decrypted", "bob's key")
        assert audit_of(evidence_db, "credentials", row) == (
            "decrypted", app_key_id(evidence_db, 1, SID_BOB)
        )

    def test_value_counts_as_decrypted_with_the_key_of_another_user(
        self, only_bob_has_a_key, fake, run, evidence_db, evidence_id,
    ):
        """``other_user_key``: "values decrypted with the key of another user of the same partition"."""
        add_row(evidence_db, evidence_id, "credentials", v10(aes("bob"), "bob's key"), 1, user="alice")

        summary = run()

        assert summary["decrypted"] == 1
        assert summary["other_user_key"] == 1


class TestOtherUserKeyCount:
    """``other_user_key`` counts a value when the user of the key that decrypted it is not
    the user in the row's source path (``Users/<name>/...``)."""

    @pytest.mark.parametrize("table", TABLES)
    def test_key_of_another_browser_of_the_same_user_is_not_counted(
        self, table, workspace, fake, run, evidence_db, evidence_id,
    ):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("alice chrome"))
        workspace.second_browser(1, "p1", "alice", SID_ALICE, GUID_A, aes("alice edge"), browser="edge")
        workspace.write_manifest()
        value = v10(aes("alice edge"), "encrypted with the Edge key")
        row = add_row(evidence_db, evidence_id, table, value, 1, user="alice", browser="chrome")

        summary = run()

        assert fake.keys_tried_on(value) == [aes("alice chrome"), aes("alice edge")]
        assert row_state(evidence_db, table, row) == ("decrypted", "encrypted with the Edge key")
        assert audit_of(evidence_db, table, row) == (
            "decrypted", app_key_id(evidence_db, 1, SID_ALICE, browser="edge"),
        )
        assert summary["other_user_key"] == 0

    @pytest.mark.parametrize("table", TABLES)
    @pytest.mark.parametrize("source_path", [
        "ProgramData/SharedBrowser/User Data/Default/Login Data",
        "Login Data",
        "",
    ])
    def test_value_whose_source_path_names_no_user_is_not_counted(
        self, table, source_path, two_users, fake, run, evidence_db, evidence_id,
    ):
        value = v10(aes("bob"), "bob's key")
        row = add_row(evidence_db, evidence_id, table, value, 1, source_path=source_path)

        summary = run()

        assert row_state(evidence_db, table, row) == ("decrypted", "bob's key")
        assert audit_of(evidence_db, table, row) == ("decrypted", app_key_id(evidence_db, 1, SID_BOB))
        assert summary["other_user_key"] == 0

    @pytest.mark.parametrize("source_path", [
        "USERS/ALICE/AppData/Local/Google/Chrome/User Data/Default/Login Data",
        "/users/Alice/AppData/Local/Google/Chrome/User Data/Default/Login Data",
        "C:\\Users\\alice\\AppData\\Local\\Google\\Chrome\\User Data\\Default\\Login Data",
    ])
    def test_user_names_are_compared_without_case(
        self, source_path, two_users, fake, run, evidence_db, evidence_id,
    ):
        own = add_row(
            evidence_db, evidence_id, "credentials", v10(aes("alice"), "own"), 1, source_path=source_path,
        )
        other = add_row(
            evidence_db, evidence_id, "credentials", v10(aes("bob"), "other"), 1, source_path=source_path,
        )

        summary = run()

        assert row_state(evidence_db, "credentials", own) == ("decrypted", "own")
        assert row_state(evidence_db, "credentials", other) == ("decrypted", "other")
        assert audit_of(evidence_db, "credentials", own) == ("decrypted", app_key_id(evidence_db, 1, SID_ALICE))
        assert audit_of(evidence_db, "credentials", other) == ("decrypted", app_key_id(evidence_db, 1, SID_BOB))
        assert summary["other_user_key"] == 1

    def test_value_that_is_not_decrypted_is_not_counted(self, two_users, fake, run, evidence_db, evidence_id):
        add_row(evidence_db, evidence_id, "cookies", v10(aes("unknown key"), "x"), 1, user="alice")
        add_row(evidence_db, evidence_id, "cookies", v10(aes("alice"), "y"), 2, user="carol")

        summary = run()

        assert (summary["decrypted"], summary["failed"]) == (0, 2)
        assert summary["other_user_key"] == 0

    def test_run_log_has_one_warning_with_the_count(self, two_users, fake, run, evidence_db, evidence_id):
        for number in range(2):
            add_row(evidence_db, evidence_id, "cookies", v10(aes("bob"), f"cookie {number}"), 1, user="alice")

        summary = run()

        assert summary["other_user_key"] == 2
        lines = [line for line in warnings_of(run.callbacks) if "another user" in line]
        assert len(lines) == 1 and lines[0].startswith("2 value(s) were decrypted with the key of another")

    def test_no_warning_without_such_values(self, two_users, fake, run, evidence_db, evidence_id):
        add_row(evidence_db, evidence_id, "cookies", v10(aes("alice"), "cookie"), 1, user="alice")

        summary = run()

        assert summary["other_user_key"] == 0
        assert warnings_of(run.callbacks) == []

    def test_row_without_a_partition_decrypted_with_the_key_of_another_user(
        self, workspace, fake, run, evidence_db, evidence_id,
    ):
        """Both counts apply: the row has no partition, and the key is bob's."""
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.chrome_user(1, "p1", "alice", SID_ALICE, GUID_A, aes("alice-p1"))
        workspace.hives(2, "p2", {SID_BOB: "bob"})
        workspace.chrome_user(2, "p2", "bob", SID_BOB, GUID_B, aes("bob-p2"))
        workspace.write_manifest()
        row = add_row(evidence_db, evidence_id, "cookies", v10(aes("bob-p2"), "cookie"), None, user="alice")

        summary = run()

        assert row_state(evidence_db, "cookies", row) == ("decrypted", "cookie")
        assert audit_of(evidence_db, "cookies", row) == ("decrypted", app_key_id(evidence_db, 2, SID_BOB))
        assert summary["rows_without_partition"] == 1
        assert summary["other_user_key"] == 1


# ---------------------------------------------------------------------------
# The partition in the DPAPI tables
# ---------------------------------------------------------------------------

class TestPartitionInTheTables:
    def test_windows_users(self, two_users, fake, run, evidence_db):
        run()

        rows = evidence_db.execute(
            "SELECT partition_index, username, sid, rid, profile_path, ntlm_hash_available, "
            "master_keys_found, master_keys_unlocked, run_id FROM windows_users "
            "ORDER BY partition_index, username"
        ).fetchall()
        assert [tuple(row) for row in rows] == [
            (1, "alice", SID_ALICE, 1001, "/Users/alice", 1, 1, 1, "run-1"),
            (1, "bob", SID_BOB, 1002, "/Users/bob", 1, 1, 1, "run-1"),
            (2, "alice", SID_ALICE, 1001, "/Users/alice", 1, 1, 1, "run-1"),
        ]

    def test_dpapi_master_keys(self, workspace, fake, run, evidence_db):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        hash_1 = workspace.master_key(1, "p1", "alice", SID_ALICE, GUID_A, ntlm_of("p1", SID_ALICE), "mk1")
        workspace.hives(2, "p2", {SID_BOB: "bob"})
        hash_2 = workspace.master_key(2, "p2", "bob", SID_BOB, GUID_B, ntlm_of("p2", SID_BOB), "mk2")
        workspace.write_manifest()

        run()

        rows = evidence_db.execute(
            "SELECT partition_index, username, sid, guid, source_path, file_hash_sha256, status "
            "FROM dpapi_master_keys ORDER BY partition_index"
        ).fetchall()
        protect = "/Users/{user}/AppData/Roaming/Microsoft/Protect/{sid}/{guid}"
        assert [tuple(row) for row in rows] == [
            (1, "alice", SID_ALICE, GUID_A,
             protect.format(user="alice", sid=SID_ALICE, guid=GUID_A), hash_1, "unlocked"),
            (2, "bob", SID_BOB, GUID_B,
             protect.format(user="bob", sid=SID_BOB, guid=GUID_B), hash_2, "unlocked"),
        ]
        assert hash_1 != hash_2
        # Plain hex, the hash of the copy; the manifest has it as sha256:<hex>
        copy = workspace.dir / f"p1/master_keys/alice/{SID_ALICE}/{GUID_A}"
        assert hash_1 == hashlib.sha256(copy.read_bytes()).hexdigest()
        manifest = json.loads((workspace.dir / "manifest.json").read_text())
        assert manifest["partitions"][0]["users"][0]["master_keys"][0]["hash"] == f"sha256:{hash_1}"

    def test_chromium_app_keys(self, workspace, fake, run, evidence_db):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.master_key(1, "p1", "alice", SID_ALICE, GUID_A, ntlm_of("p1", SID_ALICE), "mk1")
        hash_1 = workspace.local_state(1, "p1", "alice", SID_ALICE, GUID_A, "mk1", aes("chrome-p1"))
        workspace.hives(2, "p2", {SID_ALICE: "alice"})
        workspace.master_key(2, "p2", "alice", SID_ALICE, GUID_B, ntlm_of("p2", SID_ALICE), "mk2")
        hash_2 = workspace.local_state(
            2, "p2", "alice", SID_ALICE, GUID_B, "mk2", aes("edge-p2"), browser="edge",
        )
        workspace.write_manifest()

        run()

        rows = evidence_db.execute(
            "SELECT partition_index, browser, sid, local_state_path, local_state_hash_sha256, "
            "profile_root, master_key_guid, status FROM chromium_app_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in rows] == [
            (1, "chrome", SID_ALICE, "/Users/alice/AppData/Local/Google/Chrome/User Data/Local State",
             hash_1, "/Users/alice/AppData/Local/Google/Chrome/User Data", GUID_A, "decrypted"),
            (2, "edge", SID_ALICE, "/Users/alice/AppData/Local/Microsoft/Edge/User Data/Local State",
             hash_2, "/Users/alice/AppData/Local/Microsoft/Edge/User Data", GUID_B, "decrypted"),
        ]
        # Plain hex, the hash of the file that was read; the manifest has it as sha256:<hex>
        copy = workspace.dir / "p1/local_state/chrome_alice/Local State"
        assert hash_1 == hashlib.sha256(copy.read_bytes()).hexdigest()
        manifest = json.loads((workspace.dir / "manifest.json").read_text())
        profile = manifest["partitions"][0]["users"][0]["chromium_profiles"][0]
        assert profile["local_state_hash"] == f"sha256:{hash_1}"
        # The path is the one in the evidence, not the one of the copy
        assert not [row for row in rows if row[3].startswith("p")]

    def test_summary_counts_the_partitions(self, two_users, fake, run):
        summary = run()

        assert summary == {
            "partitions": 2,
            "users": 3,
            "master_keys_found": 3,
            "master_keys_unlocked": 3,
            "chromium_keys": 3,
            "decrypted": 0,
            "failed": 0,
            "no_key": 0,
            "other_user_key": 0,
            "rows_without_partition": 0,
            "cancelled": 0,
        }

    def test_cancelled_run_says_so_in_its_summary(self, two_users, fake, output_dir, evidence_db, evidence_id):
        callbacks = mock_callbacks()
        callbacks.is_cancelled.return_value = True
        row = add_row(evidence_db, evidence_id, "cookies", v10(aes("alice"), "cookie"), 1)

        summary = run_dpapi_pipeline(output_dir, evidence_db, evidence_id, {"run_id": "run-1"}, callbacks)

        assert summary["cancelled"] == 1
        assert summary["partitions"] == 0 and summary["decrypted"] == 0
        assert fake.v10_calls == []
        assert row_state(evidence_db, "cookies", row) == (None, None)
        assert [line for line in warnings_of(callbacks) if "cancelled" in line]

    def test_second_ingestion_replaces_the_rows_of_the_first(
        self, two_users, fake, output_dir, evidence_db, evidence_id,
    ):
        """The ingestion frame deletes the rows of the earlier ingestion (#155);
        the pipeline itself deletes nothing."""
        from extractors.system.dpapi_decrypt import SystemDpapiDecryptExtractor

        row = add_row(evidence_db, evidence_id, "cookies", v10(aes("p2"), "cookie"), 2)

        for _ in range(2):
            result = SystemDpapiDecryptExtractor().run_ingestion(
                output_dir, evidence_db, evidence_id, {"evidence_label": "EVID"}, mock_callbacks(),
            )
            assert result.status == "success", result

        counts = {
            table: evidence_db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("windows_users", "dpapi_master_keys", "chromium_app_keys", "decrypt_audit")
        }
        assert counts == {
            "windows_users": 3, "dpapi_master_keys": 3, "chromium_app_keys": 3, "decrypt_audit": 1,
        }
        assert audit_of(evidence_db, "cookies", row) == ("decrypted", app_key_id(evidence_db, 2, SID_ALICE))


class TestManifestWithoutFiles:
    def test_run_that_collected_nothing(self, workspace, fake, run, evidence_db, evidence_id):
        """A run that found no DPAPI file has no partition unit."""
        workspace.write_manifest()
        row = add_row(evidence_db, evidence_id, "cookies", v10(aes("any"), "cookie"), 1)

        summary = run()

        assert summary["partitions"] == 0 and summary["users"] == 0 and summary["chromium_keys"] == 0
        assert summary["rows_without_partition"] == 0
        assert fake.boot_key_calls == [] and fake.v10_calls == []
        # Without any key the values are left as they are
        assert row_state(evidence_db, "cookies", row) == (None, None)
        for table in ("windows_users", "dpapi_master_keys", "chromium_app_keys", "decrypt_audit"):
            assert evidence_db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0

    def test_partition_with_hives_only(self, workspace, fake, run, evidence_db):
        workspace.hives(1, "p1", {SID_ALICE: "alice"})
        workspace.hives(2, "p2", {SID_ALICE: "alice"})
        workspace.write_manifest()

        summary = run()

        assert summary["partitions"] == 2 and summary["users"] == 0
        assert fake.boot_key_calls == [system_hive("p1"), system_hive("p2")]
        assert fake.unlock_calls == [] and fake.unwrap_calls == []


# ---------------------------------------------------------------------------
# A manifest written before the files were collected per partition
# ---------------------------------------------------------------------------

@pytest.fixture
def old_manifest(output_dir):
    """Top-level ``hives`` and ``users``, no ``partitions``, no source paths."""
    workspace = Workspace(output_dir, old_format=True)
    workspace.hives(None, "old", {SID_ALICE: "alice"})
    workspace.chrome_user(None, "old", "alice", SID_ALICE, GUID_A, aes("old"))
    workspace.write_manifest()
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert "partitions" not in manifest and "SYSTEM" in manifest["hives"]
    return workspace


class TestOldManifest:
    def test_manifest_is_still_processed(self, old_manifest, fake, run):
        summary = run()

        assert summary["partitions"] == 1
        assert summary["users"] == 1
        assert summary["master_keys_unlocked"] == 1
        assert summary["chromium_keys"] == 1

    def test_rows_have_no_partition(self, old_manifest, fake, run, evidence_db):
        run()

        for table in ("windows_users", "dpapi_master_keys", "chromium_app_keys"):
            rows = evidence_db.execute(f"SELECT partition_index FROM {table}").fetchall()
            assert [row[0] for row in rows] == [None], table

    def test_paths_of_an_old_manifest(self, old_manifest, fake, run, evidence_db):
        run()

        master_key = evidence_db.execute(
            "SELECT username, source_path, status FROM dpapi_master_keys"
        ).fetchone()
        assert tuple(master_key) == (
            "alice",
            f"Users/alice/AppData/Roaming/Microsoft/Protect/{SID_ALICE}/{GUID_A}",
            "unlocked",
        )
        # The old manifest has only the path of the copy of a Local State file
        app_key = evidence_db.execute("SELECT local_state_path, status FROM chromium_app_keys").fetchone()
        assert tuple(app_key) == ("local_state/chrome_alice/Local State", "decrypted")

    def test_hashes_of_an_old_manifest_are_stored_as_plain_hex(self, old_manifest, fake, run, evidence_db):
        """The old manifest has ``sha256:<hex>`` too."""
        run()

        master_key = old_manifest.dir / f"master_keys/{SID_ALICE}/{GUID_A}"
        local_state = old_manifest.dir / "local_state/chrome_alice/Local State"
        assert evidence_db.execute("SELECT file_hash_sha256 FROM dpapi_master_keys").fetchone()[0] == (
            hashlib.sha256(master_key.read_bytes()).hexdigest()
        )
        assert evidence_db.execute("SELECT local_state_hash_sha256 FROM chromium_app_keys").fetchone()[0] == (
            hashlib.sha256(local_state.read_bytes()).hexdigest()
        )

    @pytest.mark.parametrize("table", TABLES)
    @pytest.mark.parametrize("partition", [None, 0, -1, 1, 2, 5])
    def test_its_keys_decrypt_rows_of_any_partition(
        self, table, partition, old_manifest, fake, run, evidence_db, evidence_id,
    ):
        row = add_row(evidence_db, evidence_id, table, v10(aes("old"), "old secret"), partition)

        summary = run()

        assert row_state(evidence_db, table, row) == ("decrypted", "old secret")
        assert audit_of(evidence_db, table, row) == ("decrypted", app_key_id(evidence_db, None, SID_ALICE))
        assert (summary["decrypted"], summary["no_key"]) == (1, 0)


# ---------------------------------------------------------------------------
# Rows without a recorded partition, rows without a partition number
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("table", TABLES)
class TestRowsWithoutARecordedPartition:
    """A row with ``partition_index`` NULL was ingested by a version that did not record
    the partition (Chromium cookies before #93). Which partition it belongs to is not
    known, so it is tried with the keys of all partitions, as before #93, and counted."""

    @pytest.mark.parametrize("key_partition", [0, 1, 2])
    def test_row_is_decrypted_with_the_key_of_whatever_partition(
        self, table, key_partition, workspace, fake, run, evidence_db, evidence_id,
    ):
        workspace.hives(key_partition, "px", {SID_ALICE: "alice"})
        workspace.chrome_user(key_partition, "px", "alice", SID_ALICE, GUID_A, aes("the key"))
        workspace.write_manifest()
        row = add_row(evidence_db, evidence_id, table, v10(aes("the key"), "secret"), None)

        summary = run()

        assert row_state(evidence_db, table, row) == ("decrypted", "secret")
        assert audit_of(evidence_db, table, row) == (
            "decrypted", app_key_id(evidence_db, key_partition, SID_ALICE),
        )
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (1, 0, 0)
        assert summary["rows_without_partition"] == 1

    def test_keys_of_all_partitions_are_tried_and_the_audit_names_the_one_that_fits(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        value = v10(aes("chrome-p2"), "secret of p2")
        row = add_row(evidence_db, evidence_id, table, value, None)

        summary = run()

        assert fake.keys_tried_on(value) == [aes("chrome-p1"), aes("chrome-p2")]
        assert row_state(evidence_db, table, row) == ("decrypted", "secret of p2")
        assert audit_of(evidence_db, table, row) == ("decrypted", app_key_id(evidence_db, 2, SID_ALICE))
        assert summary["rows_without_partition"] == 1
        # The key is the same user's, of the other partition
        assert summary["other_user_key"] == 0

    def test_row_that_no_key_decrypts_is_counted_too(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        value = v10(aes("a key that was not collected"), "secret")
        row = add_row(evidence_db, evidence_id, table, value, None)

        summary = run()

        assert fake.keys_tried_on(value) == [aes("chrome-p1"), aes("chrome-p2")]
        assert row_state(evidence_db, table, row) == ("failed", None)
        assert audit_of(evidence_db, table, row) == ("failed", None)
        assert (summary["decrypted"], summary["failed"]) == (0, 1)
        assert summary["rows_without_partition"] == 1

    def test_only_rows_without_a_partition_are_counted(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        add_row(evidence_db, evidence_id, table, v10(aes("chrome-p1"), "numbered 1"), 1)
        add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), "numbered 2"), 2)
        add_row(evidence_db, evidence_id, table, v10(aes("chrome-p1"), "null 1"), None)
        add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), "null 2"), None)
        add_row(evidence_db, evidence_id, table, v10(aes("chrome-p1"), "zero"), 0)

        summary = run()

        assert summary["rows_without_partition"] == 2
        # The row of "partition 0" has no key: there is no key of partition 0
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (4, 0, 1)

    @pytest.mark.parametrize("row_partition", [0, -1, 1, 2])
    def test_row_with_a_partition_is_never_counted(
        self, table, row_partition, two_installations, fake, run, evidence_db, evidence_id,
    ):
        add_row(evidence_db, evidence_id, table, v10(aes("chrome-p1"), "secret"), row_partition)

        summary = run()

        assert summary["rows_without_partition"] == 0
        assert not [line for line in warnings_of(run.callbacks) if "without a partition" in line]

    def test_numbered_row_is_still_not_tried_with_the_key_of_another_partition(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        """The rule for NULL rows does not loosen the rule for rows with a partition."""
        null_value = v10(aes("chrome-p1"), "row without a partition")
        numbered_value = v10(aes("chrome-p1"), "row of partition 2")
        null_row = add_row(evidence_db, evidence_id, table, null_value, None)
        numbered_row = add_row(evidence_db, evidence_id, table, numbered_value, 2)

        run()

        assert row_state(evidence_db, table, null_row) == ("decrypted", "row without a partition")
        assert row_state(evidence_db, table, numbered_row) == ("failed", None)
        assert fake.keys_tried_on(numbered_value) == [aes("chrome-p2")]

    def test_run_log_has_one_warning_for_all_of_them(
        self, table, two_installations, fake, run, evidence_db, evidence_id,
    ):
        for number in range(3):
            add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), f"secret {number}"), None)

        summary = run()

        assert summary["rows_without_partition"] == 3
        lines = [line for line in warnings_of(run.callbacks) if "without a partition" in line]
        assert len(lines) == 1
        assert lines[0].startswith("3 value(s) are in rows without a partition")
        assert "keys of all partitions" in lines[0]

    def test_key_of_an_old_manifest_and_a_row_without_a_partition(
        self, table, old_manifest, fake, run, evidence_db, evidence_id,
    ):
        row = add_row(evidence_db, evidence_id, table, v10(aes("old"), "old secret"), None)

        summary = run()

        assert row_state(evidence_db, table, row) == ("decrypted", "old secret")
        assert summary["rows_without_partition"] == 1


class TestRowsWithoutAPartitionAcrossTheTables:
    def test_count_is_the_sum_over_the_three_tables(self, two_installations, fake, run, evidence_db, evidence_id):
        for table in TABLES:
            add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), f"{table} null"), None)
            add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), f"{table} numbered"), 2)

        summary = run()

        assert summary["rows_without_partition"] == 3
        assert summary["decrypted"] == 6
        assert len([line for line in warnings_of(run.callbacks) if "without a partition" in line]) == 1

    def test_tables_that_are_not_decrypted_are_not_counted(
        self, two_installations, fake, run, evidence_db, evidence_id,
    ):
        for table in TABLES:
            add_row(evidence_db, evidence_id, table, v10(aes("chrome-p2"), f"{table} null"), None)

        summary = run(decrypt_cookies=False, decrypt_cards=False)

        assert summary["rows_without_partition"] == 1
        assert summary["decrypted"] == 1

    def test_summary_is_written_to_the_process_log(self, two_installations, fake, run, evidence_db, evidence_id):
        add_row(evidence_db, evidence_id, "cookies", v10(aes("chrome-p2"), "cookie"), None)

        run()

        # The summary of the run is the metadata of its process_log row
        metadata = evidence_db.execute(
            "SELECT warnings_json FROM process_log WHERE task = 'system_dpapi_decrypt'"
        ).fetchone()[0]
        assert json.loads(metadata)["rows_without_partition"] == 1


@pytest.mark.parametrize("table", TABLES)
class TestRowsWithoutAPartitionNumber:
    """0 and -1: the partition is recorded, as one filesystem without a partition table
    or directory evidence. Such rows match the keys of partition 0 only."""

    def key_on(self, workspace, partition) -> None:
        workspace.hives(partition, "px", {SID_ALICE: "alice"})
        workspace.chrome_user(partition, "px", "alice", SID_ALICE, GUID_A, aes("the key"))
        workspace.write_manifest()

    @pytest.mark.parametrize("row_partition", [0, -1])
    def test_they_match_keys_of_partition_zero(
        self, table, row_partition, workspace, fake, run, evidence_db, evidence_id,
    ):
        self.key_on(workspace, 0)
        row = add_row(evidence_db, evidence_id, table, v10(aes("the key"), "secret"), row_partition)

        summary = run()

        assert row_state(evidence_db, table, row) == ("decrypted", "secret")
        assert audit_of(evidence_db, table, row) == ("decrypted", app_key_id(evidence_db, 0, SID_ALICE))
        assert summary["no_key"] == 0
        assert summary["rows_without_partition"] == 0

    @pytest.mark.parametrize("row_partition", [0, -1])
    @pytest.mark.parametrize("key_partition", [1, 2])
    def test_they_do_not_match_keys_of_a_numbered_partition(
        self, table, row_partition, key_partition, workspace, fake, run, evidence_db, evidence_id,
    ):
        self.key_on(workspace, key_partition)
        value = v10(aes("the key"), "secret")
        row = add_row(evidence_db, evidence_id, table, value, row_partition)

        summary = run()

        assert row_state(evidence_db, table, row) == ("no_key", None)
        assert audit_of(evidence_db, table, row) == ("no_key", None)
        assert fake.keys_tried_on(value) == []
        assert (summary["decrypted"], summary["no_key"]) == (0, 1)
        assert summary["rows_without_partition"] == 0

    @pytest.mark.parametrize("row_partition", [1, 3])
    def test_numbered_row_does_not_match_keys_of_partition_zero(
        self, table, row_partition, workspace, fake, run, evidence_db, evidence_id,
    ):
        self.key_on(workspace, 0)
        value = v10(aes("the key"), "secret")
        row = add_row(evidence_db, evidence_id, table, value, row_partition)

        run()

        assert row_state(evidence_db, table, row) == ("no_key", None)
        assert fake.keys_tried_on(value) == []

    def test_keys_of_a_manifest_unit_without_a_number(
        self, table, workspace, fake, run, evidence_db, evidence_id,
    ):
        """A unit recorded as -1 is partition 0 for the comparison, like its rows."""
        self.key_on(workspace, -1)
        zero = add_row(evidence_db, evidence_id, table, v10(aes("the key"), "zero"), 0)
        minus_one = add_row(evidence_db, evidence_id, table, v10(aes("the key"), "minus one"), -1)
        numbered = add_row(evidence_db, evidence_id, table, v10(aes("the key"), "numbered"), 1)

        run()

        assert row_state(evidence_db, table, zero) == ("decrypted", "zero")
        assert row_state(evidence_db, table, minus_one) == ("decrypted", "minus one")
        assert row_state(evidence_db, table, numbered) == ("no_key", None)


class TestKeysForPartition:
    KEYS = [
        ChromiumKey(partition_index=0, browser="chrome", sid="s", username="zero", aes_key=aes("0")),
        ChromiumKey(partition_index=1, browser="chrome", sid="s", username="one", aes_key=aes("1")),
        ChromiumKey(partition_index=2, browser="chrome", sid="s", username="two", aes_key=aes("2")),
    ]
    OLD = ChromiumKey(partition_index=None, browser="chrome", sid="s", username="old", aes_key=aes("old"))

    @pytest.mark.parametrize("row_partition, users", [
        (0, ["zero"]), (-1, ["zero"]), ("", ["zero"]), ("x", ["zero"]),
        (1, ["one"]), ("1", ["one"]), (2, ["two"]), (3, []),
    ])
    def test_keys_of_the_same_partition(self, row_partition, users):
        assert [key.username for key in _keys_for_partition(self.KEYS, row_partition)] == users

    def test_row_without_a_partition_gets_the_keys_of_all_partitions(self):
        assert _keys_for_partition(self.KEYS, None) == self.KEYS
        assert _keys_for_partition([*self.KEYS, self.OLD], None) == [*self.KEYS, self.OLD]
        assert _keys_for_partition([], None) == []

    def test_returned_list_is_a_new_list(self):
        keys = list(self.KEYS)

        found = _keys_for_partition(keys, None)
        found.clear()

        assert keys == self.KEYS

    @pytest.mark.parametrize("row_partition", [0, -1, 1, 2, 3])
    def test_key_without_a_partition_is_used_for_every_row(self, row_partition):
        found = _keys_for_partition([*self.KEYS, self.OLD], row_partition)

        assert self.OLD in found
        assert len(found) == (1 if row_partition == 3 else 2)

    def test_row_without_a_partition_is_counted_in_the_summary(self):
        summary = {"rows_without_partition": 0}

        _keys_for_partition(self.KEYS, None, summary)
        _keys_for_partition(self.KEYS, None, summary)

        assert summary == {"rows_without_partition": 2}

    @pytest.mark.parametrize("row_partition", [0, -1, 1, 2, 3, "", "x"])
    def test_row_with_a_partition_is_not_counted(self, row_partition):
        summary = {"rows_without_partition": 0}

        _keys_for_partition([*self.KEYS, self.OLD], row_partition, summary)

        assert summary == {"rows_without_partition": 0}

    def test_summary_is_optional(self):
        assert _keys_for_partition(self.KEYS, None) == self.KEYS
        summary: dict = {}
        _keys_for_partition(self.KEYS, None, summary)
        assert summary == {"rows_without_partition": 1}

    @pytest.mark.parametrize("value, number", [
        (None, 0), (0, 0), (-1, 0), (-5, 0), (1, 1), (7, 7), ("3", 3), ("", 0), ("abc", 0),
    ])
    def test_partition_number(self, value, number):
        assert _partition_number(value) == number


# ---------------------------------------------------------------------------
# Collection and decryption together
# ---------------------------------------------------------------------------

class TestCollectionThenDecryption:
    """The manifest the collector writes is the one the pipeline reads."""

    PROTECT = f"Users/alice/AppData/Roaming/Microsoft/Protect/{SID_ALICE}"
    LOCAL_STATE = "Users/alice/AppData/Local/Google/Chrome/User Data/Local State"
    GUIDS = {1: GUID_A, 2: GUID_B}

    @pytest.fixture
    def collector(self, monkeypatch):
        recorder = Mock()
        monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
        return recorder

    @pytest.fixture
    def image(self, tmp_path, monkeypatch, fake, collector, extractor_registry, case_context,
              evidence_db, evidence_id, output_dir):
        """Two Windows installations; ``image.collect_and_decrypt()`` runs both phases."""
        roots = make_partition_roots(tmp_path)
        opened = patch_open_ewf_partition(monkeypatch, roots)
        config = {
            "evidence_id": evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": evidence_db,
        }
        extractor = extractor_registry.get("system_dpapi_decrypt")

        def list_files(leading_slash: bool = True) -> None:
            for partition in (1, 2):
                tag = f"p{partition}"
                secret = f"masterkey-{tag}"
                files = {
                    "Windows/System32/config/SYSTEM": system_hive(tag),
                    "Windows/System32/config/SAM": sam_hive(tag, {SID_ALICE: "alice"}),
                    "Windows/System32/config/SECURITY": security_hive(tag),
                    f"{self.PROTECT}/{self.GUIDS[partition]}": master_key_file(
                        tag, self.GUIDS[partition], ntlm_of(tag, SID_ALICE), secret,
                    ),
                    f"{self.PROTECT}/Preferred": b"preferred " + tag.encode(),
                    self.LOCAL_STATE: local_state_file(
                        tag, self.GUIDS[partition], secret, aes(f"chrome-{tag}"),
                    ),
                }
                for path, content in files.items():
                    write_file(roots[partition], path, content)
                    listed_path = f"/{path}" if leading_slash else path
                    add_to_file_list(evidence_db, evidence_id, listed_path, partition)

        def collect_and_decrypt():
            assert extractor.run_extraction(
                PartitionFS(roots[1], 1, EWF_PATHS), output_dir, config, mock_callbacks(),
            ) is True
            callbacks = mock_callbacks()
            ok = extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, callbacks)
            assert ok.status == "success"
            callbacks.on_error.assert_not_called()
            return json.loads((output_dir / "ingestion_dpapi.json").read_text())

        return SimpleNamespace(
            roots=roots, opened=opened, list_files=list_files, collect_and_decrypt=collect_and_decrypt,
            output_dir=output_dir,
        )

    def test_two_installations_from_the_evidence_to_the_decrypted_rows(
        self, image, fake, evidence_db, evidence_id,
    ):
        image.list_files()
        rows = {
            (table, partition): add_row(
                evidence_db, evidence_id, table, v10(aes(f"chrome-p{partition}"), f"{table} of p{partition}"),
                partition,
            )
            for table in TABLES for partition in (1, 2)
        }
        foreign_value = v10(aes("chrome-p1"), "encrypted with the key of partition 1")
        foreign = add_row(evidence_db, evidence_id, "cookies", foreign_value, 2)

        summary = image.collect_and_decrypt()

        assert set(image.opened) == {2}
        for (table, partition), row_id in rows.items():
            assert row_state(evidence_db, table, row_id) == ("decrypted", f"{table} of p{partition}")
            assert audit_of(evidence_db, table, row_id) == (
                "decrypted", app_key_id(evidence_db, partition, SID_ALICE),
            )
        assert row_state(evidence_db, "cookies", foreign) == ("failed", None)
        assert fake.keys_tried_on(foreign_value) == [aes("chrome-p2")]

        app_keys = evidence_db.execute(
            "SELECT partition_index, local_state_path FROM chromium_app_keys ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in app_keys] == [(1, f"/{self.LOCAL_STATE}"), (2, f"/{self.LOCAL_STATE}")]
        master_keys = evidence_db.execute(
            "SELECT partition_index, guid, username, source_path, status FROM dpapi_master_keys "
            "ORDER BY partition_index"
        ).fetchall()
        assert [tuple(row) for row in master_keys] == [
            (1, GUID_A, "alice", f"/{self.PROTECT}/{GUID_A}", "unlocked"),
            (2, GUID_B, "alice", f"/{self.PROTECT}/{GUID_B}", "unlocked"),
        ]
        assert summary["partitions"] == 2
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (6, 1, 0)
        assert summary["other_user_key"] == 0
        assert summary["rows_without_partition"] == 0

    def test_hashes_in_the_database_equal_those_of_extracted_files(self, image, evidence_db):
        """Plain hex in all three tables, so the rows of one file can be joined on the hash."""
        image.list_files()

        image.collect_and_decrypt()

        master_keys = evidence_db.execute(
            "SELECT k.partition_index, k.source_path, k.file_hash_sha256, f.sha256 "
            "FROM dpapi_master_keys k LEFT JOIN extracted_files f "
            "ON f.extractor_name = 'system_dpapi_decrypt' AND f.partition_index = k.partition_index "
            "AND f.source_path = k.source_path ORDER BY k.partition_index"
        ).fetchall()
        app_keys = evidence_db.execute(
            "SELECT k.partition_index, k.local_state_path, k.local_state_hash_sha256, f.sha256 "
            "FROM chromium_app_keys k LEFT JOIN extracted_files f "
            "ON f.extractor_name = 'system_dpapi_decrypt' AND f.partition_index = k.partition_index "
            "AND f.source_path = k.local_state_path ORDER BY k.partition_index"
        ).fetchall()

        assert [row[0] for row in master_keys] == [1, 2] and [row[0] for row in app_keys] == [1, 2]
        for partition, source_path, stored, audit_hash in [*master_keys, *app_keys]:
            content = (image.roots[partition] / source_path.lstrip("/")).read_bytes()
            assert stored == hashlib.sha256(content).hexdigest()
            assert stored == audit_hash
            assert not stored.startswith("sha256:")
        # The same file on the two partitions has two hashes
        assert master_keys[0][2] != master_keys[1][2] and app_keys[0][2] != app_keys[1][2]
        # Rows can be joined on the hash alone
        joined = evidence_db.execute(
            "SELECT COUNT(*) FROM chromium_app_keys k JOIN extracted_files f "
            "ON f.sha256 = k.local_state_hash_sha256"
        ).fetchone()[0]
        assert joined == 2

    def test_manifest_keeps_the_hashes_with_their_prefix(self, image, evidence_db):
        image.list_files()

        image.collect_and_decrypt()

        manifest = json.loads((image.output_dir / "manifest.json").read_text())
        stored = evidence_db.execute(
            "SELECT file_hash_sha256 FROM dpapi_master_keys WHERE partition_index = 1"
        ).fetchone()[0]
        [alice] = manifest["partitions"][0]["users"]
        assert alice["master_keys"][0]["hash"] == f"sha256:{stored}"
        assert alice["chromium_profiles"][0]["local_state_hash"].startswith("sha256:")
        assert manifest["partitions"][0]["hives"]["SYSTEM"]["hash"].startswith("sha256:")

    @pytest.mark.parametrize("leading_slash", [True, False], ids=["with-slash", "without-slash"])
    def test_paths_of_one_user_agree_in_form(self, leading_slash, image, evidence_db):
        """windows_users.profile_path, chromium_app_keys.profile_root, dpapi_master_keys.source_path
        and chromium_app_keys.local_state_path are written like the file list paths."""
        image.list_files(leading_slash=leading_slash)

        image.collect_and_decrypt()

        root = "/" if leading_slash else ""
        for partition in (1, 2):
            profile_path = evidence_db.execute(
                "SELECT profile_path FROM windows_users WHERE partition_index = ?", (partition,)
            ).fetchone()[0]
            source_path = evidence_db.execute(
                "SELECT source_path FROM dpapi_master_keys WHERE partition_index = ?", (partition,)
            ).fetchone()[0]
            profile_root, local_state_path = evidence_db.execute(
                "SELECT profile_root, local_state_path FROM chromium_app_keys WHERE partition_index = ?",
                (partition,),
            ).fetchone()

            assert profile_path == f"{root}Users/alice"
            assert source_path == f"{root}{self.PROTECT}/{self.GUIDS[partition]}"
            assert profile_root == f"{root}Users/alice/AppData/Local/Google/Chrome/User Data"
            assert local_state_path == f"{root}{self.LOCAL_STATE}"
            # Each path is below the folder of the user
            assert source_path.startswith(profile_path + "/")
            assert profile_root.startswith(profile_path + "/")
            assert local_state_path == profile_root + "/Local State"
            forms = {path.startswith("/") for path in (profile_path, source_path, profile_root, local_state_path)}
            assert forms == {leading_slash}


# ---------------------------------------------------------------------------
# The rows the browser extractors write
# ---------------------------------------------------------------------------

CHROME_PROFILE = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"


def cookies_database(path: Path, value: bytes) -> bytes:
    """A Chromium Cookies database with one encrypted cookie."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE cookies (host_key TEXT NOT NULL, name TEXT NOT NULL, value TEXT, path TEXT NOT NULL, "
        "creation_utc INTEGER NOT NULL, expires_utc INTEGER NOT NULL, last_access_utc INTEGER NOT NULL, "
        "is_secure INTEGER NOT NULL, is_httponly INTEGER NOT NULL, samesite INTEGER NOT NULL DEFAULT -1, "
        "is_persistent INTEGER NOT NULL DEFAULT 1, has_expires INTEGER NOT NULL DEFAULT 1, "
        "priority INTEGER NOT NULL DEFAULT 1, encrypted_value BLOB)"
    )
    conn.execute(
        "INSERT INTO cookies VALUES ('.example.com', 'session', '', '/', 13300000000000000, "
        "13350000000000000, 13320000000000000, 1, 1, 1, 1, 1, 1, ?)",
        (value,),
    )
    conn.commit()
    conn.close()
    return path.read_bytes()


def login_database(path: Path, value: bytes) -> bytes:
    """A Chromium Login Data database with one saved password."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE logins (origin_url TEXT NOT NULL, action_url TEXT, username_element TEXT, "
        "username_value TEXT, password_element TEXT, password_value BLOB, signon_realm TEXT NOT NULL, "
        "date_created INTEGER DEFAULT 0, date_last_used INTEGER DEFAULT 0, "
        "date_password_modified INTEGER DEFAULT 0, times_used INTEGER DEFAULT 0, "
        "blacklisted_by_user INTEGER DEFAULT 0)"
    )
    conn.execute(
        "INSERT INTO logins (origin_url, action_url, username_element, username_value, password_element, "
        "password_value, signon_realm, date_created) VALUES ('https://example.com/login', "
        "'https://example.com/auth', 'user', 'alice', 'pass', ?, 'https://example.com/', 13300000000000000)",
        (value,),
    )
    conn.commit()
    conn.close()
    return path.read_bytes()


def web_database(path: Path, value: bytes) -> bytes:
    """A Chromium Web Data database with one saved credit card."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE credit_cards (guid VARCHAR PRIMARY KEY, name_on_card VARCHAR, "
        "expiration_month INTEGER, expiration_year INTEGER, card_number_encrypted BLOB, "
        "date_modified INTEGER NOT NULL DEFAULT 0, origin VARCHAR DEFAULT '', "
        "use_count INTEGER NOT NULL DEFAULT 0, use_date INTEGER NOT NULL DEFAULT 0, "
        "billing_address_id VARCHAR, nickname VARCHAR)"
    )
    conn.execute(
        "INSERT INTO credit_cards (guid, name_on_card, expiration_month, expiration_year, "
        "card_number_encrypted, date_modified) VALUES ('card-1', 'Alice Example', 12, 2030, ?, 1700000000)",
        (value,),
    )
    conn.commit()
    conn.close()
    return path.read_bytes()


class TestRowsOfTheBrowserExtractors:
    """From the image to the decrypted value, with the extractors that write the rows.

    Windows is on partition 2 of the image, as on most disks (partition 1 is
    a boot or recovery partition). The Chromium extractors copy and ingest
    the cookie, password and credit card databases; DPAPI Decrypt collects
    the keys of partition 2 and decrypts their values.
    """

    PLAINTEXT = {
        "cookies": "cookie value",
        "credentials": "saved password",
        "credit_cards": "4111111111111111",
    }

    @pytest.fixture
    def collector(self, monkeypatch):
        recorder = Mock()
        monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
        return recorder

    @pytest.fixture
    def decrypted_image(
        self, tmp_path, monkeypatch, fake, collector, extractor_registry, case_context,
        evidence_db, evidence_id,
    ):
        roots = make_partition_roots(tmp_path)
        patch_open_ewf_partition(monkeypatch, roots)
        key = aes("chrome of partition 2")
        scratch = tmp_path / "scratch"
        scratch.mkdir()
        files = {
            "Windows/System32/config/SYSTEM": system_hive("p2"),
            "Windows/System32/config/SAM": sam_hive("p2", {SID_ALICE: "alice"}),
            "Windows/System32/config/SECURITY": security_hive("p2"),
            f"Users/alice/AppData/Roaming/Microsoft/Protect/{SID_ALICE}/{GUID_A}": master_key_file(
                "p2", GUID_A, ntlm_of("p2", SID_ALICE), "masterkey-p2",
            ),
            "Users/alice/AppData/Local/Google/Chrome/User Data/Local State": local_state_file(
                "p2", GUID_A, "masterkey-p2", key,
            ),
            f"{CHROME_PROFILE}/Network/Cookies": cookies_database(
                scratch / "Cookies", v10(key, self.PLAINTEXT["cookies"]),
            ),
            f"{CHROME_PROFILE}/Login Data": login_database(
                scratch / "Login Data", v10(key, self.PLAINTEXT["credentials"]),
            ),
            f"{CHROME_PROFILE}/Web Data": web_database(
                scratch / "Web Data", v10(key, self.PLAINTEXT["credit_cards"]),
            ),
        }
        for path, content in files.items():
            write_file(roots[2], path, content)
            add_to_file_list(evidence_db, evidence_id, f"/{path}", 2)
        # The partition the application opens: the Windows partition
        open_fs = PartitionFS(roots[2], 2, EWF_PATHS)
        config = {
            "evidence_id": evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": evidence_db,
        }

        for name in ("chromium_cookies", "chromium_autofill", "system_dpapi_decrypt"):
            extractor = extractor_registry.get(name)
            output_dir = tmp_path / "case" / "evidences" / "EVID" / name
            assert extractor.run_extraction(open_fs, output_dir, config, mock_callbacks()) is True, name
            # The Chromium extractors return their counts, DPAPI Decrypt returns True
            ingested = extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, mock_callbacks())
            assert ingested not in (False, None), name
        return evidence_db

    @pytest.mark.parametrize("table", TABLES)
    def test_row_has_the_partition_its_database_was_read_from(self, table, decrypted_image):
        rows = decrypted_image.execute(f"SELECT partition_index FROM {table}").fetchall()

        assert [row[0] for row in rows] == [2]

    @pytest.mark.parametrize("table", TABLES)
    def test_value_is_decrypted_with_the_key_of_its_partition(self, table, decrypted_image):
        rows = decrypted_image.execute(
            f"SELECT decrypt_status, {DECRYPTED_COLUMN[table]} FROM {table}"
        ).fetchall()

        assert [tuple(row) for row in rows] == [("decrypted", self.PLAINTEXT[table])]

    def test_keys_are_those_of_partition_two(self, decrypted_image):
        keys = decrypted_image.execute(
            "SELECT partition_index, browser, status FROM chromium_app_keys"
        ).fetchall()

        assert [tuple(row) for row in keys] == [(2, "chrome", "decrypted")]

    def test_no_row_is_without_a_partition(self, decrypted_image, tmp_path):
        summary = json.loads(
            (tmp_path / "case/evidences/EVID/system_dpapi_decrypt/ingestion_dpapi.json").read_text()
        )

        assert summary["rows_without_partition"] == 0
        assert (summary["decrypted"], summary["failed"], summary["no_key"]) == (3, 0, 0)
        assert summary["other_user_key"] == 0


# ---------------------------------------------------------------------------
# The key of each browser of the Chromium table (#215)
# ---------------------------------------------------------------------------

# Profile folders of the image below: (user, browser) -> folder of the
# databases. Opera GX in the older layout, the others in Default/.
BROWSER_PROFILES = {
    ("alice", "chrome"): "Users/alice/AppData/Local/Google/Chrome/User Data/Default",
    ("alice", "chrome_beta"): "Users/alice/AppData/Local/Google/Chrome Beta/User Data/Default",
    ("alice", "opera"): "Users/alice/AppData/Roaming/Opera Software/Opera Stable/Default",
    ("alice", "opera_gx"): "Users/alice/AppData/Roaming/Opera Software/Opera GX Stable",
    ("bob", "chrome_beta"): "Users/bob/AppData/Local/Google/Chrome Beta/User Data/Default",
    ("bob", "yandex"): "Users/bob/AppData/Local/Yandex/YandexBrowser/User Data/Default",
}
LOCAL_STATE_OF_PROFILE = {
    ("alice", "chrome"): "Users/alice/AppData/Local/Google/Chrome/User Data/Local State",
    ("alice", "chrome_beta"): "Users/alice/AppData/Local/Google/Chrome Beta/User Data/Local State",
    ("alice", "opera"): "Users/alice/AppData/Roaming/Opera Software/Opera Stable/Local State",
    ("alice", "opera_gx"): "Users/alice/AppData/Roaming/Opera Software/Opera GX Stable/Local State",
    ("bob", "chrome_beta"): "Users/bob/AppData/Local/Google/Chrome Beta/User Data/Local State",
    ("bob", "yandex"): "Users/bob/AppData/Local/Yandex/YandexBrowser/User Data/Local State",
}
SID_OF_USER = {"alice": SID_ALICE, "bob": SID_BOB}


class TestEachBrowserItsOwnKey:
    """From the image to the decrypted value, for browsers of one family
    (Chrome and Chrome Beta, Opera and Opera GX) and two users of one browser
    (Chrome Beta): every user and browser has a key of its own. The rows of a
    browser are decrypted with the key of that browser and user at the first
    try, and ``chromium_app_key_id`` names it."""

    @pytest.fixture
    def collector(self, monkeypatch):
        recorder = Mock()
        monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
        return recorder

    @staticmethod
    def plaintext(user: str, browser: str, table: str) -> str:
        return f"{table} of {browser} of {user}"

    @staticmethod
    def key_of(user: str, browser: str) -> bytes:
        return aes(f"{browser} of {user}")

    @pytest.fixture
    def image(self, tmp_path, monkeypatch, fake, collector, extractor_registry, case_context, evidence_db, evidence_id):
        roots = make_partition_roots(tmp_path, count=1)
        scratch = tmp_path / "scratch"
        scratch.mkdir()
        files = {
            "Windows/System32/config/SYSTEM": system_hive("p1"),
            "Windows/System32/config/SAM": sam_hive("p1", {SID_ALICE: "alice", SID_BOB: "bob"}),
            "Windows/System32/config/SECURITY": security_hive("p1"),
        }
        for user, guid in (("alice", GUID_A), ("bob", GUID_B)):
            sid = SID_OF_USER[user]
            files[f"Users/{user}/AppData/Roaming/Microsoft/Protect/{sid}/{guid}"] = master_key_file(
                "p1", guid, ntlm_of("p1", sid), f"masterkey-{user}",
            )
        for (user, browser), profile in BROWSER_PROFILES.items():
            guid = GUID_A if user == "alice" else GUID_B
            key = self.key_of(user, browser)
            files[LOCAL_STATE_OF_PROFILE[(user, browser)]] = local_state_file(
                "p1", guid, f"masterkey-{user}", key,
            )
            folder = scratch / f"{user}-{browser}"
            folder.mkdir()
            files[f"{profile}/Network/Cookies"] = cookies_database(
                folder / "Cookies", v10(key, self.plaintext(user, browser, "cookies")),
            )
            files[f"{profile}/Login Data"] = login_database(
                folder / "Login Data", v10(key, self.plaintext(user, browser, "credentials")),
            )
            files[f"{profile}/Web Data"] = web_database(
                folder / "Web Data", v10(key, self.plaintext(user, browser, "credit_cards")),
            )
        for path, content in files.items():
            write_file(roots[1], path, content)
            add_to_file_list(evidence_db, evidence_id, f"/{path}", 1)
        open_fs = PartitionFS(roots[1], 1, EWF_PATHS)
        config = {
            "evidence_id": evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": evidence_db,
        }
        for name in ("chromium_cookies", "chromium_autofill", "system_dpapi_decrypt"):
            extractor = extractor_registry.get(name)
            output_dir = tmp_path / "case" / "evidences" / "EVID" / name
            assert extractor.run_extraction(open_fs, output_dir, config, mock_callbacks()) is True, name
            ingested = extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, mock_callbacks())
            assert ingested not in (False, None), name
        return evidence_db

    def test_one_key_per_user_and_browser(self, image):
        keys = image.execute("SELECT sid, browser, status FROM chromium_app_keys").fetchall()

        assert sorted(tuple(row) for row in keys) == sorted(
            (SID_OF_USER[user], browser, "decrypted") for user, browser in BROWSER_PROFILES
        )

    @pytest.mark.parametrize("table", TABLES)
    def test_rows_have_the_browser_key_of_the_table(self, table, image):
        """The Chromium extractors store the key of ``CHROMIUM_BROWSERS`` as
        the browser, the name the key of DPAPI Decrypt has."""
        rows = image.execute(f"SELECT browser, source_path FROM {table}").fetchall()

        assert sorted((row[0], row[1].split("/")[2]) for row in rows) == sorted(
            (browser, user) for user, browser in BROWSER_PROFILES
        )

    @pytest.mark.parametrize("table", TABLES)
    def test_each_row_is_decrypted_with_the_key_of_its_browser_and_user(self, table, image, fake):
        rows = image.execute(
            f"SELECT id, browser, source_path, decrypt_status, {DECRYPTED_COLUMN[table]} FROM {table}"
        ).fetchall()

        assert len(rows) == len(BROWSER_PROFILES)
        for row_id, browser, source_path, status, decrypted in rows:
            user = source_path.split("/")[2]
            assert (status, decrypted) == ("decrypted", self.plaintext(user, browser, table))
            assert audit_of(image, table, row_id) == (
                "decrypted", app_key_id(image, 1, SID_OF_USER[user], browser),
            )
            # The first key tried is the key of the row's browser and user
            value = v10(self.key_of(user, browser), self.plaintext(user, browser, table))
            assert fake.keys_tried_on(value) == [self.key_of(user, browser)]


def windows_row_paths(browser: str, user: str) -> list[str]:
    """Paths of a password database below every Windows root of ``browser``
    (both layouts for a browser with ``older_flat_layout``)."""
    from extractors.browser.chromium._patterns import CHROMIUM_BROWSERS
    from extractors.system.dpapi_decrypt._collector import is_windows_profile_root

    info = CHROMIUM_BROWSERS[browser]
    paths = []
    for root in dict.fromkeys(root.strip("/") for root in info["profile_roots"]):
        if is_windows_profile_root(root):
            base = root.replace("*", user)
            paths.append(f"{base}/Default/Login Data")
            if info.get("older_flat_layout"):
                paths.append(f"{base}/Login Data")
    return paths


class TestKeyMatchOfEveryBrowser:
    """``_find_aes_key`` with a key of every browser of the table (#215)."""

    @staticmethod
    def keys_of(browsers, users=("alice", "bob")) -> list:
        return [
            ChromiumKey(1, browser, SID_OF_USER[user], user, aes(f"{browser} of {user}"), index)
            for index, (browser, user) in enumerate((b, u) for b in browsers for u in users)
        ]

    def test_rows_of_every_windows_root_get_the_key_of_their_browser_and_user(self):
        from extractors.browser.chromium._parsers import detect_browser_from_path
        from extractors.browser.chromium._patterns import CHROMIUM_BROWSERS

        keys = self.keys_of(CHROMIUM_BROWSERS)
        checked = set()
        for browser in CHROMIUM_BROWSERS:
            for user in ("alice", "bob"):
                for path in windows_row_paths(browser, user):
                    # The name the Chromium extractors store for the row
                    stored = detect_browser_from_path(path)
                    assert stored == browser, path
                    key = _pipeline._find_aes_key(stored, path, keys)
                    assert (key.browser, key.username) == (browser, user), path
                    checked.add(browser)
        assert checked == set(CHROMIUM_BROWSERS) - {"vivaldi_snapshot"}

    def test_no_row_gets_the_key_of_another_browser_as_first_choice(self):
        """Without a key of its own browser, a row gets no key: not that of
        another browser of its family by a normalised name."""
        from extractors.browser.chromium._patterns import CHROMIUM_BROWSERS

        for browser in CHROMIUM_BROWSERS:
            others = self.keys_of([other for other in CHROMIUM_BROWSERS if other != browser])
            for user in ("alice", "bob"):
                for path in windows_row_paths(browser, user) or [f"Users/{user}/x"]:
                    assert _pipeline._find_aes_key(browser, path, others) is None, (browser, path)

    def test_names_that_are_no_key_of_the_table_match_as_before(self):
        from extractors.browser.chromium._patterns import CHROMIUM_BROWSERS

        keys = self.keys_of(CHROMIUM_BROWSERS)
        path = "Users/alice/AppData/Local/Some App/User Data/Default/Login Data"
        # Rows of an embedded Chromium root, and of Firefox
        assert _pipeline._find_aes_key("chromium_embedded", path, keys) is None
        assert _pipeline._find_aes_key("firefox", path, keys) is None
        # The aliases of the names of the five browsers of before
        for name, browser in (
            ("Google Chrome", "chrome"), ("Microsoft Edge", "edge"), ("Brave Browser", "brave"),
            ("Opera Stable", "opera"), ("Vivaldi", "vivaldi"),
        ):
            key = _pipeline._find_aes_key(name, path, keys)
            assert (key.browser, key.username) == (browser, "alice"), name
