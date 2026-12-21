"""
DPAPI decryption pipeline — decrypt master keys, Chromium keys, and browser blobs.

Orchestrates the full decryption pipeline:
1. Extract boot key from SYSTEM hive
2. Extract NTLM hashes from SAM hive
3. Decrypt DPAPI master keys using NTLM hashes and/or passwords
4. Unwrap Chromium AES application keys
5. Decrypt v10-encrypted credential, cookie, and credit card blobs
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from core.logging import get_logger
from core.database.helpers.dpapi import (
    insert_windows_user,
    insert_dpapi_master_key,
    update_dpapi_master_key_status,
    update_windows_user_key_counts,
    insert_chromium_app_key,
    update_chromium_app_key_status,
    insert_decrypt_audit,
    update_credential_decrypted,
    update_cookie_decrypted,
    update_credit_card_decrypted,
    batch_update_credentials_decrypted,
    batch_update_cookies_decrypted,
    reset_decrypt_status_by_evidence,
)
from core.database.helpers.process_log import insert_process_log
from core.dpapi import (
    extract_boot_key,
    extract_ntlm_hashes,
    extract_dpapi_system_keys,
    decrypt_master_key_with_ntlm,
    decrypt_master_key_with_password,
    decrypt_master_key_with_key,
    extract_chromium_key,
    unwrap_chromium_key,
    decrypt_v10_blob,
    parse_master_key_file,
    parse_preferred_file,
    BootKeyError,
    SAMError,
    LSAError,
    MasterKeyError,
    ChromiumKeyError,
    IntegrityError,
)
from ...callbacks import ExtractorCallbacks
from ..._shared.extracted_paths import resolve_stored_path
from ..._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ..._shared.transaction_state import REGISTRY_HIVE, report_read_state
from ._collector import manifest_partitions

LOGGER = get_logger("extractors.system.dpapi_decrypt._pipeline")


@dataclass
class ChromiumKey:
    """
    An unwrapped Chromium AES key and where it comes from.

    ``partition_index`` is the partition its Local State file was read from;
    None for a manifest written before the partition was recorded (#93).
    ``db_id`` is its ``chromium_app_keys`` row.
    """
    partition_index: Optional[int]
    browser: str
    sid: str
    username: str
    aes_key: bytes
    db_id: Optional[int] = None


def _log_text(value: Any) -> str:
    """A user name or error text from the evidence, for one log line."""
    return log_safe(value, EVIDENCE_TEXT_LIMIT)


def _bare_sha256(value: Any) -> Optional[str]:
    """
    SHA-256 as plain hex for a database column, or None if the manifest has
    no hash. The manifest writes hashes as ``sha256:<hex>``;
    ``extracted_files.sha256`` holds plain hex, and the columns are compared
    with it.
    """
    if not value:
        return None
    text = str(value)
    return text[len("sha256:"):] if text.startswith("sha256:") else text


def _partition_label(partition_index: Optional[int]) -> str:
    """Text for log lines: which partition a step works on."""
    if partition_index is None:
        return "evidence (partition not recorded)"
    return f"partition {partition_index}"


class _WriteErrors:
    """Rows of one step that could not be written, reported once for the step.

    A reported error makes the ingestion end ``partial`` (or ``error`` when
    nothing was written), not ``success``.
    """

    def __init__(self, what: str) -> None:
        self.what = what
        self.count = 0
        self.first: Optional[Exception] = None

    def add(self, error: Exception) -> None:
        self.count += 1
        if self.first is None:
            self.first = error
        LOGGER.warning("Could not write %s: %s", self.what, _log_text(error))

    def report(self, callbacks: ExtractorCallbacks) -> None:
        if self.count:
            callbacks.on_error(
                f"Could not write {self.count} {self.what}", _log_text(self.first)
            )


def run_dpapi_pipeline(
    output_dir: Path,
    evidence_conn,
    evidence_id: int,
    config: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    extractor_name: str = "system_dpapi_decrypt",
) -> Dict[str, int]:
    """Execute the full DPAPI decryption pipeline.

    Every partition of the manifest is one unit (#93): the boot key, the NTLM
    hashes and the DPAPI_SYSTEM keys of its hives unlock only the master keys
    of its users, these unwrap only its Local State keys, and a Chromium key
    decrypts only rows of its partition.

    Returns:
        Summary dict with counts: partitions, users, master_keys_found,
        master_keys_unlocked, chromium_keys, decrypted, failed, no_key,
        other_user_key (values decrypted with the key of another user than
        the one in their source path), rows_without_partition (values whose
        row has no partition, tried with the keys of all partitions),
        cancelled (1 if the run was cancelled before it was complete; the
        ingestion frame then rolls back everything the run wrote).
    """
    run_id = config.get("run_id", "")
    started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    summary: Dict[str, int] = {
        "partitions": 0,
        "users": 0,
        "master_keys_found": 0,
        "master_keys_unlocked": 0,
        "chromium_keys": 0,
        "decrypted": 0,
        "failed": 0,
        "no_key": 0,
        "other_user_key": 0,
        "rows_without_partition": 0,
        "cancelled": 0,
    }

    manifest_path = output_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    partitions = manifest_partitions(manifest)

    # ------------------------------------------------------------------
    # Clear the decrypted values of the browser rows
    # ------------------------------------------------------------------
    # The pipeline re-derives everything from the output on each run. The
    # ingestion frame has deleted the rows of the earlier runs in the
    # pipeline's own tables (users, master keys, Chromium keys, audit); the
    # decrypted values it wrote into the rows of the browser extractors are
    # cleared here and written again below.
    reset_decrypt_status_by_evidence(evidence_conn, evidence_id)
    evidence_conn.commit()

    chromium_keys: List[ChromiumKey] = []

    for partition in partitions:
        if callbacks.is_cancelled():
            break
        summary["partitions"] += 1
        chromium_keys.extend(
            _process_partition(
                partition, output_dir, evidence_conn, evidence_id, config, callbacks, summary,
                extractor_name=extractor_name,
            )
        )

    callbacks.on_log(
        f"Master keys: {summary['master_keys_unlocked']}/{summary['master_keys_found']} unlocked",
        "info",
    )

    if callbacks.is_cancelled():
        return _finish_cancelled(
            evidence_conn, evidence_id, run_id, config, started_at, summary, callbacks
        )

    if not chromium_keys:
        callbacks.on_log("No Chromium AES keys available — skipping blob decryption", "warning")
        _write_process_log(
            evidence_conn, evidence_id, run_id, config, started_at, summary
        )
        return summary

    # ------------------------------------------------------------------
    # Phase 5: Decrypt browser blobs
    # ------------------------------------------------------------------
    callbacks.on_step("Phase 5: Decrypting browser secrets")

    if config.get("decrypt_passwords", True):
        _decrypt_credentials(
            evidence_conn, evidence_id, run_id, chromium_keys, callbacks, summary,
        )

    if config.get("decrypt_cookies", True):
        _decrypt_cookies(
            evidence_conn, evidence_id, run_id, chromium_keys, callbacks, summary,
        )

    if config.get("decrypt_cards", True):
        _decrypt_credit_cards(
            evidence_conn, evidence_id, run_id, chromium_keys, callbacks, summary,
        )

    if callbacks.is_cancelled():
        return _finish_cancelled(
            evidence_conn, evidence_id, run_id, config, started_at, summary, callbacks
        )

    callbacks.on_log(
        f"Decryption complete: {summary['decrypted']} decrypted, "
        f"{summary['failed']} failed, {summary['no_key']} no key",
        "info",
    )
    if summary["other_user_key"]:
        callbacks.on_log(
            f"{summary['other_user_key']} value(s) were decrypted with the key of another "
            "user of the same partition; decrypt_audit records the key of each value",
            "warning",
        )
    if summary["rows_without_partition"]:
        callbacks.on_log(
            f"{summary['rows_without_partition']} value(s) are in rows without a partition "
            "(ingested by an earlier version) and were tried with the keys of all partitions; "
            "decrypt_audit records the key of each value. Ingest the browser extractor again "
            "to record the partition.",
            "warning",
        )

    _write_process_log(
        evidence_conn, evidence_id, run_id, config, started_at, summary
    )
    return summary


def _finish_cancelled(
    evidence_conn,
    evidence_id: int,
    run_id: str,
    config: Dict[str, Any],
    started_at: str,
    summary: Dict[str, int],
    callbacks: ExtractorCallbacks,
) -> Dict[str, int]:
    """
    End a cancelled pipeline run: mark it in the summary and in the
    process_log entry, so it is not taken for a complete run.

    The ingestion frame rolls back what the run wrote; the results of the
    earlier ingestion stay.
    """
    summary["cancelled"] = 1
    callbacks.on_log("DPAPI decryption cancelled before it was complete", "warning")
    _write_process_log(evidence_conn, evidence_id, run_id, config, started_at, summary)
    return summary


def _process_partition(
    partition: Dict[str, Any],
    output_dir: Path,
    evidence_conn,
    evidence_id: int,
    config: Dict[str, Any],
    callbacks: ExtractorCallbacks,
    summary: Dict[str, int],
    extractor_name: str,
) -> List[ChromiumKey]:
    """
    Phases 1 to 4 for one partition: derive the secrets of its hives, unlock
    the master keys of its users and unwrap their Chromium keys.

    Nothing of another partition is used here. Returns the unwrapped Chromium
    keys of the partition.
    """
    run_id = config.get("run_id", "")
    auto_sam = config.get("auto_sam", True)
    user_password = config.get("user_password")
    partition_index = partition.get("partition_index")
    label = _partition_label(partition_index)
    hives = partition.get("hives") or {}
    users = partition.get("users") or []

    def report_state(hive_name: str, hive_info: Dict[str, Any], hive_path: Path) -> None:
        """A hive in a dirty state: its keys are read from the primary file
        only, and the log and the Audit tab say so (#176). Called where a
        hive is read: SAM and SECURITY are not read without a boot key."""
        report_read_state(
            hive_path, REGISTRY_HIVE,
            source_path=hive_info.get("source_path") or hive_name,
            partition_index=partition_index,
            callbacks=callbacks, evidence_conn=evidence_conn,
            evidence_id=evidence_id, run_id=run_id,
            extractor_name=extractor_name, artifact_type="registry_hive",
        )

    # ------------------------------------------------------------------
    # Phase 1: Extract boot key
    # ------------------------------------------------------------------
    callbacks.on_step(f"Phase 1: Extracting boot key from SYSTEM hive ({label})")
    boot_key: Optional[bytes] = None

    system_info = hives.get("SYSTEM")
    if system_info:
        system_path = resolve_stored_path(system_info["local_path"], output_dir)
        if system_path.exists():
            report_state("SYSTEM", system_info, system_path)
            try:
                system_bytes = system_path.read_bytes()
                boot_key = extract_boot_key(system_bytes)
                callbacks.on_log(f"Boot key extracted successfully ({label})", "info")
            except BootKeyError as e:
                callbacks.on_log(f"Boot key extraction failed ({label}): {e}", "warning")
                LOGGER.warning("Boot key extraction failed (%s): %s", label, e)
        else:
            callbacks.on_log(f"SYSTEM hive file missing from output ({label})", "warning")
    else:
        callbacks.on_log(
            f"SYSTEM hive not collected — cannot extract boot key ({label})", "warning"
        )

    # ------------------------------------------------------------------
    # Phase 2: Extract NTLM hashes from SAM
    # ------------------------------------------------------------------
    callbacks.on_step(f"Phase 2: Extracting NTLM hashes from SAM hive ({label})")
    ntlm_results: Dict[str, Any] = {}  # SID → NTLMHashResult

    sam_info = hives.get("SAM")
    if sam_info and boot_key:
        sam_path = resolve_stored_path(sam_info["local_path"], output_dir)
        if sam_path.exists():
            report_state("SAM", sam_info, sam_path)
            try:
                sam_bytes = sam_path.read_bytes()
                ntlm_results = extract_ntlm_hashes(sam_bytes, boot_key)
                callbacks.on_log(
                    f"Extracted NTLM hashes for {len(ntlm_results)} user(s) ({label})", "info"
                )
            except SAMError as e:
                callbacks.on_log(f"SAM hash extraction failed ({label}): {e}", "warning")
                LOGGER.warning("SAM hash extraction failed (%s): %s", label, e)
        else:
            callbacks.on_log(f"SAM hive file missing from output ({label})", "warning")
    elif not boot_key:
        callbacks.on_log(
            f"Skipping SAM extraction — no boot key available ({label})", "warning"
        )
    else:
        callbacks.on_log(f"SAM hive not collected ({label})", "warning")

    # ------------------------------------------------------------------
    # Phase 2b: Extract DPAPI_SYSTEM keys from SECURITY hive
    # ------------------------------------------------------------------
    callbacks.on_step(f"Phase 2b: Extracting DPAPI_SYSTEM keys from SECURITY hive ({label})")
    dpapi_system_keys = None  # DPAPISystemKeys or None

    security_info = hives.get("SECURITY")
    if security_info and boot_key:
        security_path = resolve_stored_path(security_info["local_path"], output_dir)
        if security_path.exists():
            report_state("SECURITY", security_info, security_path)
            try:
                security_bytes = security_path.read_bytes()
                dpapi_system_keys = extract_dpapi_system_keys(security_bytes, boot_key)
                callbacks.on_log(f"DPAPI_SYSTEM keys extracted successfully ({label})", "info")
            except LSAError as e:
                callbacks.on_log(f"DPAPI_SYSTEM extraction failed ({label}): {e}", "warning")
                LOGGER.warning("DPAPI_SYSTEM extraction failed (%s): %s", label, e)
        else:
            callbacks.on_log(f"SECURITY hive file missing from output ({label})", "warning")
    elif not boot_key:
        callbacks.on_log(
            f"Skipping SECURITY extraction — no boot key available ({label})", "warning"
        )
    else:
        callbacks.on_log(f"SECURITY hive not collected ({label})", "warning")

    # ------------------------------------------------------------------
    # Phase 3: Insert users and decrypt master keys
    # ------------------------------------------------------------------
    callbacks.on_step(f"Phase 3: Decrypting DPAPI master keys ({label})")

    # Mapping: GUID → decrypted 64-byte master key (all users of this partition)
    decrypted_master_keys: Dict[str, bytes] = {}

    for user_info in users:
        if callbacks.is_cancelled():
            break

        sid = user_info["sid"]
        username = user_info["username"]
        profile_path = user_info.get("profile_path", "")
        mk_list = user_info.get("master_keys", [])

        summary["users"] += 1
        summary["master_keys_found"] += len(mk_list)

        # Find matching NTLM hash
        ntlm_hash_bytes: Optional[bytes] = None
        rid = 0

        # Try to match user by SID
        ntlm_result = ntlm_results.get(sid)
        if ntlm_result is None:
            # Try matching by username
            for ntlm_sid, ntlm_r in ntlm_results.items():
                if ntlm_r.username.lower() == username.lower():
                    ntlm_result = ntlm_r
                    break

        if ntlm_result and ntlm_result.ntlm_hash:
            ntlm_hash_bytes = ntlm_result.ntlm_hash
            rid = ntlm_result.rid

        if rid == 0 and sid.startswith("S-") and not sid.startswith("UNKNOWN-"):
            # Extract RID from last component of SID
            try:
                rid = int(sid.rsplit("-", 1)[-1])
            except (ValueError, IndexError):
                pass

        # Insert windows_user record
        user_kwargs: Dict[str, Any] = {
            "profile_path": profile_path,
            "run_id": run_id,
            "partition_index": partition_index,
            "master_keys_found": len(mk_list),
            "master_keys_unlocked": 0,
        }
        if ntlm_hash_bytes:
            user_kwargs["ntlm_hash_available"] = 1

        try:
            user_db_id = insert_windows_user(
                evidence_conn, evidence_id, sid=sid, rid=rid, username=username,
                **user_kwargs,
            )
        except Exception as e:
            callbacks.on_error(
                f"Failed to insert user {_log_text(username)} ({label})", _log_text(e)
            )
            LOGGER.warning("Failed to insert user %s: %s", _log_text(username), _log_text(e))
            continue

        # Decrypt each master key
        user_unlocked = 0
        for mk_info in mk_list:
            if callbacks.is_cancelled():
                break

            guid = mk_info["guid"]
            mk_local_path = resolve_stored_path(mk_info["local_path"], output_dir)

            if not mk_local_path.exists():
                callbacks.on_log(f"Master key file missing: {mk_local_path}", "warning")
                continue

            mk_bytes = mk_local_path.read_bytes()

            # Insert master key record (initially locked). A manifest written
            # before #93 has no source path of the file: it is rebuilt from
            # the profile path.
            source_path = (
                mk_info.get("source_path")
                or f"{profile_path}/AppData/Roaming/Microsoft/Protect/{sid}/{guid}"
            )
            try:
                mk_db_id = insert_dpapi_master_key(
                    evidence_conn, evidence_id,
                    sid=sid, guid=guid, source_path=source_path,
                    username=username,
                    run_id=run_id, status="locked",
                    partition_index=partition_index,
                    file_hash_sha256=_bare_sha256(mk_info.get("hash")),
                )
            except Exception as e:
                callbacks.on_error(f"Failed to insert master key {guid} ({label})", _log_text(e))
                continue

            # Parse the master key file
            try:
                mk_file = parse_master_key_file(mk_bytes)
            except Exception as e:
                callbacks.on_log(f"Failed to parse master key {guid}: {e}", "warning")
                try:
                    update_dpapi_master_key_status(
                        evidence_conn, mk_db_id, "error",
                        error_message=str(e),
                    )
                except Exception as write_error:
                    callbacks.on_error(
                        f"Failed to record the status of master key {guid} ({label})",
                        _log_text(write_error),
                    )
                continue

            # Try decryption: password first, then NTLM
            decrypted = False

            # Try examiner-provided password
            if user_password and not decrypted:
                try:
                    result = decrypt_master_key_with_password(mk_file, user_password, sid)
                    decrypted_master_keys[guid] = result.decrypted_key
                    update_dpapi_master_key_status(
                        evidence_conn, mk_db_id, "unlocked",
                        unlock_method="password",
                    )
                    decrypted = True
                    user_unlocked += 1
                    callbacks.on_log(f"Master key {guid} unlocked with password", "info")
                except MasterKeyError:
                    pass

            # Try NTLM hash (auto-SAM)
            if auto_sam and ntlm_hash_bytes and not decrypted:
                try:
                    result = decrypt_master_key_with_ntlm(mk_file, ntlm_hash_bytes, sid)
                    decrypted_master_keys[guid] = result.decrypted_key
                    update_dpapi_master_key_status(
                        evidence_conn, mk_db_id, "unlocked",
                        unlock_method=result.method,
                    )
                    decrypted = True
                    user_unlocked += 1
                    callbacks.on_log(
                        f"Master key {guid} unlocked with {result.method}", "info"
                    )
                except MasterKeyError:
                    pass

            # Fallback: try empty password for accounts with blank passwords
            # Uses password path (SHA1-based) which differs from NTLM path:
            # SHA1("") ≠ MD4(""), producing different DPAPI derived keys.
            if auto_sam and not decrypted:
                try:
                    result = decrypt_master_key_with_password(mk_file, "", sid)
                    decrypted_master_keys[guid] = result.decrypted_key
                    update_dpapi_master_key_status(
                        evidence_conn, mk_db_id, "unlocked",
                        unlock_method="empty_password",
                    )
                    decrypted = True
                    user_unlocked += 1
                    callbacks.on_log(
                        f"Master key {guid} unlocked with empty password", "info"
                    )
                except MasterKeyError:
                    pass

            # Try DPAPI_SYSTEM keys (machine_key and user_key)
            if dpapi_system_keys and not decrypted:
                for key_name, syskey in [
                    ("dpapi_system_user", dpapi_system_keys.user_key),
                    ("dpapi_system_machine", dpapi_system_keys.machine_key),
                ]:
                    try:
                        result = decrypt_master_key_with_key(mk_file, syskey)
                        decrypted_master_keys[guid] = result.decrypted_key
                        update_dpapi_master_key_status(
                            evidence_conn, mk_db_id, "unlocked",
                            unlock_method=key_name,
                        )
                        decrypted = True
                        user_unlocked += 1
                        callbacks.on_log(
                            f"Master key {guid} unlocked with {key_name}", "info"
                        )
                        break
                    except MasterKeyError:
                        pass

            if not decrypted:
                update_dpapi_master_key_status(
                    evidence_conn, mk_db_id, "locked",
                    error_message="No valid credentials available",
                )
                callbacks.on_log(f"Master key {guid} remains locked", "warning")

        summary["master_keys_unlocked"] += user_unlocked

        # Update user record with unlock counts
        try:
            update_windows_user_key_counts(
                evidence_conn, user_db_id, len(mk_list), user_unlocked
            )
        except Exception as e:
            callbacks.on_error(
                f"Failed to record the key counts of user {_log_text(username)} ({label})",
                _log_text(e),
            )

    # ------------------------------------------------------------------
    # Phase 4: Unwrap Chromium application keys
    # ------------------------------------------------------------------
    callbacks.on_step(f"Phase 4: Unwrapping Chromium application keys ({label})")

    chromium_keys: List[ChromiumKey] = []

    for user_info in users:
        if callbacks.is_cancelled():
            break

        sid = user_info["sid"]
        username = user_info["username"]

        for cp_info in user_info.get("chromium_profiles", []):
            browser = cp_info["browser"]
            ls_local_path = resolve_stored_path(cp_info["local_state_path"], output_dir)
            # Path of the Local State file in the evidence. A manifest
            # written before #93 has only the path of the copy.
            ls_source_path = (
                cp_info.get("local_state_source_path") or cp_info.get("local_state_path", "")
            )

            if not ls_local_path.exists():
                callbacks.on_log(
                    f"Local State missing for {browser}/{_log_text(username)}", "warning"
                )
                continue

            ls_bytes = ls_local_path.read_bytes()

            # Insert chromium_app_key record
            try:
                ck_db_id = insert_chromium_app_key(
                    evidence_conn, evidence_id,
                    sid=sid, browser=browser,
                    profile_root=cp_info.get("profile_root", ""),
                    local_state_path=ls_source_path,
                    local_state_hash_sha256=_bare_sha256(cp_info.get("local_state_hash")),
                    run_id=run_id, status="pending",
                    partition_index=partition_index,
                )
            except Exception as e:
                callbacks.on_error(
                    f"Failed to insert chromium_app_key for {browser}/{_log_text(username)} ({label})",
                    _log_text(e),
                )
                continue

            try:
                dpapi_blob = extract_chromium_key(ls_bytes)
                # Only the master keys of this partition
                aes_result = unwrap_chromium_key(
                    dpapi_blob, decrypted_master_keys,
                    local_state_path=ls_source_path,
                )
                chromium_keys.append(ChromiumKey(
                    partition_index=partition_index,
                    browser=browser,
                    sid=sid,
                    username=username,
                    aes_key=aes_result.aes_key,
                    db_id=ck_db_id,
                ))
                update_chromium_app_key_status(
                    evidence_conn, ck_db_id, "decrypted",
                    master_key_guid=aes_result.master_key_guid,
                )
                summary["chromium_keys"] += 1
                callbacks.on_log(
                    f"Unwrapped {browser} AES key for {_log_text(username)} "
                    f"(master key: {aes_result.master_key_guid}, {label})",
                    "info",
                )
            except ChromiumKeyError as e:
                update_chromium_app_key_status(
                    evidence_conn, ck_db_id, "failed",
                    error_message=str(e),
                )
                callbacks.on_log(
                    f"Failed to unwrap {browser} key for {_log_text(username)} ({label}): "
                    f"{_log_text(e)}",
                    "warning",
                )

    return chromium_keys


def _partition_number(partition_index: Any) -> int:
    """
    Partition number for comparing a key with a row. A partition recorded
    without a number (0, -1: one filesystem without a partition table, or
    directory evidence of an older case) counts as 0.
    """
    try:
        number = int(partition_index)
    except (TypeError, ValueError):
        return 0
    return number if number > 0 else 0


def _keys_for_partition(
    chromium_keys: List[ChromiumKey],
    partition_index: Any,
    summary: Optional[Dict[str, int]] = None,
) -> List[ChromiumKey]:
    """
    The Chromium keys that may be used for a row of ``partition_index``:
    those of the same partition (#93).

    Where the partition is not recorded on one side, the two cannot be told
    apart and the key is tried as before #93:

    - a row with ``partition_index`` NULL (ingested by a version that did not
      record it, such as Chromium cookies before #93) gets the keys of all
      partitions, and is counted in ``summary["rows_without_partition"]``;
    - a key of a manifest written before the partition was recorded
      (``partition_index`` None) is used for every row.

    AES-GCM verifies the key, so a key that does not belong to a value gives
    an error and never a wrong plaintext; ``decrypt_audit`` names the key
    that decrypted each value.
    """
    if partition_index is None:
        if summary is not None:
            summary["rows_without_partition"] = summary.get("rows_without_partition", 0) + 1
        return list(chromium_keys)
    row_partition = _partition_number(partition_index)
    return [
        key for key in chromium_keys
        if key.partition_index is None or _partition_number(key.partition_index) == row_partition
    ]


def _normalize_browser(browser: str) -> str:
    """Normalize browser name for matching."""
    _BROWSER_ALIASES = {
        "chrome": "chrome",
        "google chrome": "chrome",
        "edge": "edge",
        "microsoft edge": "edge",
        "brave": "brave",
        "brave browser": "brave",
        "opera": "opera",
        "opera stable": "opera",
        "vivaldi": "vivaldi",
    }
    return _BROWSER_ALIASES.get(browser.lower(), browser.lower())


def _extract_username_from_path(source_path: str) -> Optional[str]:
    """Extract Windows username from a source path like C:\\Users\\<name>\\..."""
    if not source_path:
        return None
    # Normalise separators
    normalized = source_path.replace("\\", "/")
    parts = normalized.split("/")
    for i, part in enumerate(parts):
        if part.lower() == "users" and i + 1 < len(parts):
            return parts[i + 1]
    return None


def _find_aes_key(
    browser: str,
    source_path: str,
    candidates: List[ChromiumKey],
) -> Optional[ChromiumKey]:
    """Find the matching key for a browser credential among the keys of its
    partition (``_keys_for_partition``).

    Matching strategy (most specific → least specific):
    1. Match browser + user via the username extracted from source_path
    2. Match browser only (any user)
    3. Match normalized browser alias (any user)
    """
    norm_browser = _normalize_browser(browser)
    path_username = _extract_username_from_path(source_path)

    # Strategy 1: match browser and user via the username from source_path
    if path_username:
        path_user_lower = path_username.lower()
        user_keys = [key for key in candidates if key.username.lower() == path_user_lower]
        # Try exact browser first, then normalized
        for key in user_keys:
            if key.browser == browser:
                return key
        for key in user_keys:
            if key.browser == norm_browser:
                return key

    # Strategy 2: match by browser name (any user)
    for key in candidates:
        if key.browser == browser:
            return key

    # Strategy 3: match by normalized browser alias
    for key in candidates:
        if _normalize_browser(key.browser) == norm_browser:
            return key

    return None


def _try_decrypt_with_fallback(
    encrypted_blob: bytes,
    primary_key: ChromiumKey,
    candidates: List[ChromiumKey],
) -> Tuple[Any, ChromiumKey]:
    """Attempt v10 decryption with the primary key, falling back to the other
    keys of the same partition.

    Handles forensic cases where credentials were encrypted by a different
    Windows user's Chromium instance (e.g., profile copying, shared installs).
    Keys of other partitions are never tried (#93). AES-GCM verifies the key,
    so a key that does not belong to the value gives an error, not a wrong
    plaintext.

    Returns:
        The decryption result and the key that decrypted the value, for
        ``decrypt_audit.chromium_app_key_id``.

    Raises the original error if no key succeeds.
    """
    try:
        return decrypt_v10_blob(encrypted_blob, primary_key.aes_key), primary_key
    except IntegrityError:
        # Primary key failed GCM tag verification — try other available keys
        tried = {primary_key.aes_key}
        for other_key in candidates:
            if other_key.aes_key in tried:
                continue
            tried.add(other_key.aes_key)
            try:
                return decrypt_v10_blob(encrypted_blob, other_key.aes_key), other_key
            except (ChromiumKeyError, IntegrityError):
                continue
        # All keys failed — re-raise as IntegrityError
        raise


def _decrypted_with(
    used_key: ChromiumKey,
    source_path: str,
    summary: Dict[str, int],
) -> Optional[int]:
    """
    ``chromium_app_keys`` row of the key that decrypted a value, and count a
    value that was decrypted with the key of another user than the one in
    its source path (``Users/<name>/...``). A value whose source path names
    no user is not counted.
    """
    path_username = _extract_username_from_path(source_path)
    if path_username and used_key.username.lower() != path_username.lower():
        summary["other_user_key"] = summary.get("other_user_key", 0) + 1
    return used_key.db_id


def _decrypt_credentials(
    evidence_conn,
    evidence_id: int,
    run_id: str,
    chromium_keys: List[ChromiumKey],
    callbacks: ExtractorCallbacks,
    summary: Dict[str, int],
) -> None:
    """Decrypt credential password blobs."""
    callbacks.on_log("Decrypting saved passwords...", "info")

    rows = evidence_conn.execute(
        """SELECT id, password_value_encrypted, browser, source_path, partition_index
           FROM credentials
           WHERE evidence_id = ? AND password_value_encrypted IS NOT NULL""",
        (evidence_id,),
    ).fetchall()

    if not rows:
        callbacks.on_log("No encrypted credentials found", "info")
        return

    callbacks.on_log(f"Found {len(rows)} encrypted credential(s)", "info")
    cred_updates: List[Dict[str, Any]] = []
    audit_batch: List[Dict[str, Any]] = []

    for row in rows:
        if callbacks.is_cancelled():
            break

        cred_id, encrypted_blob, browser, source_path, partition_index = row

        if not encrypted_blob or len(encrypted_blob) < 4:
            continue

        # Only keys of the partition the row was read from (#93)
        candidates = _keys_for_partition(chromium_keys, partition_index, summary)
        aes_key = _find_aes_key(browser or "", source_path or "", candidates)
        if aes_key is None:
            summary["no_key"] += 1
            audit_batch.append({
                "target_table": "credentials",
                "target_id": cred_id,
                "status": "no_key",
                "run_id": run_id,
            })
            continue

        try:
            result, used_key = _try_decrypt_with_fallback(encrypted_blob, aes_key, candidates)
            key_id = _decrypted_with(used_key, source_path or "", summary)
            try:
                decrypted_text = result.plaintext.decode("utf-8")
            except UnicodeDecodeError:
                # Non-UTF-8 plaintext likely indicates wrong key or corrupted data
                summary["failed"] += 1
                audit_batch.append({
                    "target_table": "credentials",
                    "target_id": cred_id,
                    "status": "invalid_plaintext",
                    "run_id": run_id,
                    "error_code": "invalid_utf8",
                    "chromium_app_key_id": key_id,
                })
                continue
            cred_updates.append({
                "id": cred_id,
                "decrypted_value": decrypted_text,
                "status": "decrypted",
            })
            summary["decrypted"] += 1
            audit_batch.append({
                "target_table": "credentials",
                "target_id": cred_id,
                "status": "decrypted",
                "run_id": run_id,
                "chromium_app_key_id": key_id,
            })
        except (ChromiumKeyError, IntegrityError) as e:
            summary["failed"] += 1
            audit_batch.append({
                "target_table": "credentials",
                "target_id": cred_id,
                "status": "failed",
                "run_id": run_id,
                "error_code": str(e),
            })
        except Exception as e:
            summary["failed"] += 1
            audit_batch.append({
                "target_table": "credentials",
                "target_id": cred_id,
                "status": "failed",
                "run_id": run_id,
                "error_code": str(e),
            })

    value_errors = _WriteErrors("decrypted credential value(s)")
    status_errors = _WriteErrors("credential decrypt status(es)")
    audit_errors = _WriteErrors("credential decrypt audit row(s)")

    # Batch updates
    if cred_updates:
        try:
            batch_update_credentials_decrypted(evidence_conn, cred_updates)
        except Exception as e:
            callbacks.on_log(f"Batch credential update failed: {e}", "error")
            # Fall back to individual updates
            for upd in cred_updates:
                try:
                    update_credential_decrypted(
                        evidence_conn, upd["id"], upd["decrypted_value"], upd["status"]
                    )
                except Exception as write_error:
                    value_errors.add(write_error)

    # Update decrypt_status for failed/no_key credentials
    for audit in audit_batch:
        if audit["status"] in ("failed", "no_key", "invalid_plaintext"):
            try:
                update_credential_decrypted(
                    evidence_conn, audit["target_id"], None, audit["status"]
                )
            except Exception as write_error:
                status_errors.add(write_error)

    # Insert audit records
    for audit in audit_batch:
        try:
            insert_decrypt_audit(
                evidence_conn, evidence_id,
                target_table=audit["target_table"],
                target_id=audit["target_id"],
                status=audit["status"],
                run_id=audit.get("run_id", run_id),
                error_code=audit.get("error_code"),
                chromium_app_key_id=audit.get("chromium_app_key_id"),
            )
        except Exception as write_error:
            audit_errors.add(write_error)

    for errors in (value_errors, status_errors, audit_errors):
        errors.report(callbacks)

    callbacks.on_log(
        f"Credentials: {sum(1 for u in cred_updates)} decrypted "
        f"of {len(rows)} total",
        "info",
    )


def _decrypt_cookies(
    evidence_conn,
    evidence_id: int,
    run_id: str,
    chromium_keys: List[ChromiumKey],
    callbacks: ExtractorCallbacks,
    summary: Dict[str, int],
) -> None:
    """Decrypt cookie encrypted_value blobs."""
    callbacks.on_log("Decrypting cookies...", "info")

    rows = evidence_conn.execute(
        """SELECT id, encrypted_value, browser, source_path, partition_index
           FROM cookies
           WHERE evidence_id = ? AND encrypted_value IS NOT NULL""",
        (evidence_id,),
    ).fetchall()

    if not rows:
        callbacks.on_log("No encrypted cookies found", "info")
        return

    callbacks.on_log(f"Found {len(rows)} encrypted cookie(s)", "info")
    cookie_updates: List[Dict[str, Any]] = []
    audit_batch: List[Dict[str, Any]] = []

    for row in rows:
        if callbacks.is_cancelled():
            break

        cookie_id, encrypted_blob, browser, source_path, partition_index = row

        if not encrypted_blob or len(encrypted_blob) < 4:
            continue

        # Only keys of the partition the row was read from (#93)
        candidates = _keys_for_partition(chromium_keys, partition_index, summary)
        aes_key = _find_aes_key(browser or "", source_path or "", candidates)
        if aes_key is None:
            summary["no_key"] += 1
            audit_batch.append({
                "target_table": "cookies",
                "target_id": cookie_id,
                "status": "no_key",
                "run_id": run_id,
            })
            continue

        try:
            result, used_key = _try_decrypt_with_fallback(encrypted_blob, aes_key, candidates)
            key_id = _decrypted_with(used_key, source_path or "", summary)
            try:
                decrypted_text = result.plaintext.decode("utf-8")
            except UnicodeDecodeError:
                summary["failed"] += 1
                audit_batch.append({
                    "target_table": "cookies",
                    "target_id": cookie_id,
                    "status": "invalid_plaintext",
                    "run_id": run_id,
                    "error_code": "invalid_utf8",
                    "chromium_app_key_id": key_id,
                })
                continue
            cookie_updates.append({
                "id": cookie_id,
                "decrypted_value": decrypted_text,
                "status": "decrypted",
            })
            summary["decrypted"] += 1
            audit_batch.append({
                "target_table": "cookies",
                "target_id": cookie_id,
                "status": "decrypted",
                "run_id": run_id,
                "chromium_app_key_id": key_id,
            })
        except (ChromiumKeyError, IntegrityError) as e:
            summary["failed"] += 1
            audit_batch.append({
                "target_table": "cookies",
                "target_id": cookie_id,
                "status": "failed",
                "run_id": run_id,
                "error_code": str(e),
            })
        except Exception as e:
            summary["failed"] += 1
            audit_batch.append({
                "target_table": "cookies",
                "target_id": cookie_id,
                "status": "failed",
                "run_id": run_id,
                "error_code": str(e),
            })

    value_errors = _WriteErrors("decrypted cookie value(s)")
    status_errors = _WriteErrors("cookie decrypt status(es)")
    audit_errors = _WriteErrors("cookie decrypt audit row(s)")

    if cookie_updates:
        try:
            batch_update_cookies_decrypted(evidence_conn, cookie_updates)
        except Exception as e:
            callbacks.on_log(f"Batch cookie update failed: {e}", "error")
            for upd in cookie_updates:
                try:
                    update_cookie_decrypted(
                        evidence_conn, upd["id"], upd["decrypted_value"], upd["status"]
                    )
                except Exception as write_error:
                    value_errors.add(write_error)

    # Update decrypt_status for failed/no_key cookies
    for audit in audit_batch:
        if audit["status"] in ("failed", "no_key", "invalid_plaintext"):
            try:
                update_cookie_decrypted(
                    evidence_conn, audit["target_id"], None, audit["status"]
                )
            except Exception as write_error:
                status_errors.add(write_error)

    # Insert audit records
    for audit in audit_batch:
        try:
            insert_decrypt_audit(
                evidence_conn, evidence_id,
                target_table=audit["target_table"],
                target_id=audit["target_id"],
                status=audit["status"],
                run_id=audit.get("run_id", run_id),
                error_code=audit.get("error_code"),
                chromium_app_key_id=audit.get("chromium_app_key_id"),
            )
        except Exception as write_error:
            audit_errors.add(write_error)

    for errors in (value_errors, status_errors, audit_errors):
        errors.report(callbacks)

    callbacks.on_log(
        f"Cookies: {len(cookie_updates)} decrypted of {len(rows)} total",
        "info",
    )


def _decrypt_credit_cards(
    evidence_conn,
    evidence_id: int,
    run_id: str,
    chromium_keys: List[ChromiumKey],
    callbacks: ExtractorCallbacks,
    summary: Dict[str, int],
) -> None:
    """Decrypt credit card number blobs."""
    callbacks.on_log("Decrypting credit cards...", "info")

    rows = evidence_conn.execute(
        """SELECT id, card_number_encrypted, browser, source_path, partition_index
           FROM credit_cards
           WHERE evidence_id = ? AND card_number_encrypted IS NOT NULL""",
        (evidence_id,),
    ).fetchall()

    if not rows:
        callbacks.on_log("No encrypted credit cards found", "info")
        return

    callbacks.on_log(f"Found {len(rows)} encrypted credit card(s)", "info")
    write_errors = _WriteErrors("credit card decrypt result(s)")

    for row in rows:
        if callbacks.is_cancelled():
            break

        card_id, encrypted_blob, browser, source_path, partition_index = row

        if not encrypted_blob or len(encrypted_blob) < 4:
            continue

        # Only keys of the partition the row was read from (#93)
        candidates = _keys_for_partition(chromium_keys, partition_index, summary)
        aes_key = _find_aes_key(browser or "", source_path or "", candidates)
        if aes_key is None:
            summary["no_key"] += 1
            update_credit_card_decrypted(
                evidence_conn, card_id, None, "no_key"
            )
            try:
                insert_decrypt_audit(
                    evidence_conn, evidence_id,
                    target_table="credit_cards",
                    target_id=card_id,
                    status="no_key",
                    run_id=run_id,
                )
            except Exception as write_error:
                write_errors.add(write_error)
            continue

        try:
            result, used_key = _try_decrypt_with_fallback(encrypted_blob, aes_key, candidates)
            key_id = _decrypted_with(used_key, source_path or "", summary)
            try:
                decrypted_text = result.plaintext.decode("utf-8")
            except UnicodeDecodeError:
                summary["failed"] += 1
                update_credit_card_decrypted(
                    evidence_conn, card_id, None, "invalid_plaintext"
                )
                try:
                    insert_decrypt_audit(
                        evidence_conn, evidence_id,
                        target_table="credit_cards",
                        target_id=card_id,
                        status="invalid_plaintext",
                        run_id=run_id,
                        error_code="invalid_utf8",
                        chromium_app_key_id=key_id,
                    )
                except Exception as write_error:
                    write_errors.add(write_error)
                continue
            update_credit_card_decrypted(
                evidence_conn, card_id, decrypted_text, "decrypted"
            )
            summary["decrypted"] += 1

            insert_decrypt_audit(
                evidence_conn, evidence_id,
                target_table="credit_cards",
                target_id=card_id,
                status="decrypted",
                run_id=run_id,
                chromium_app_key_id=key_id,
            )
        except (ChromiumKeyError, IntegrityError) as e:
            summary["failed"] += 1
            update_credit_card_decrypted(
                evidence_conn, card_id, None, "failed"
            )
            try:
                insert_decrypt_audit(
                    evidence_conn, evidence_id,
                    target_table="credit_cards",
                    target_id=card_id,
                    status="failed",
                    run_id=run_id,
                    error_code=str(e),
                )
            except Exception as write_error:
                write_errors.add(write_error)
        except Exception as e:
            summary["failed"] += 1
            if isinstance(e, sqlite3.Error):
                write_errors.add(e)
            update_credit_card_decrypted(
                evidence_conn, card_id, None, "failed"
            )

    write_errors.report(callbacks)
    callbacks.on_log(f"Credit cards: processed {len(rows)} total", "info")


def _write_process_log(
    evidence_conn,
    evidence_id: int,
    run_id: str,
    config: Dict[str, Any],
    started_at: str,
    summary: Dict[str, int],
) -> None:
    """Write a process_log entry for the pipeline run."""
    finished_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    # Summarize config without secrets
    safe_config = {
        "auto_sam": config.get("auto_sam", True),
        "decrypt_passwords": config.get("decrypt_passwords", True),
        "decrypt_cookies": config.get("decrypt_cookies", True),
        "decrypt_cards": config.get("decrypt_cards", True),
        "has_user_password": bool(config.get("user_password")),
    }

    try:
        insert_process_log(
            evidence_conn,
            evidence_id,
            tool_name="system_dpapi_decrypt",
            command_line=f"DPAPI decryption pipeline (config: {json.dumps(safe_config)})",
            started_at=started_at,
            finished_at=finished_at,
            exit_code=(
                0 if summary.get("failed", 0) == 0 and not summary.get("cancelled") else 1
            ),
            run_id=run_id,
            # The pipeline runs in the ingestion: a row of its own beside
            # the row of the ingestion step, with the count of an ingestion (#168)
            extractor_name="system_dpapi_decrypt:pipeline",
            records_ingested=summary.get("decrypted", 0),
            metadata=json.dumps(summary),
        )
    except Exception as e:
        LOGGER.warning("Failed to write process_log entry: %s", e)
