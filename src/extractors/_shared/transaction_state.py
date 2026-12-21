"""
Was a copied registry hive or ESE database left in a clean state? (#176)

Windows writes a change of a registry hive to the transaction logs beside
the hive first (``.LOG1``/``.LOG2``; ``.LOG`` on older systems) and to the
hive itself later; since Windows 8.1 the hive can be about an hour behind.
An ESE database (``WebCacheV01.dat``, the ``container.dat`` of Edge Legacy)
has its log files (``*.log``) the same way. On an image of a machine that
was not shut down the last changes are therefore only in the logs.

The logs are not applied: ``regipy`` reads the primary file of a hive only,
``pyesedb`` has no recovery, and the logs of a hive are not copied (#245).
What a reader gets from such a file is what the file itself holds: a key,
value or record that was changed last can be missing or have its earlier
content, and one that was deleted last is still there and is read as if it
existed. This module says so: it reads the header of the copy in the case
folder and gives its state, and the extractors report a dirty file where
they copy it and where they read it.

**Registry hive** (base block, the first 512 bytes): dirty when the primary
and the secondary sequence number differ, or when the XOR-32 checksum of
the base block is wrong. Windows takes exactly these two as "requires
recovery".

**ESE database** (file header): dirty when the database state is anything
but clean shutdown (3): dirty shutdown (2) is what a database in use has;
just created (1), being converted (4) and force detach (5) are not a state
a reader can rely on either.

A file that cannot be read, has no such header or is not the primary file
of a hive has the state ``unknown`` and gets no warning here; where the
reader cannot open it, the reader reports that.

Formats: https://github.com/msuhanov/regf (registry file format
specification, "Base block" and "Dirty state of a hive") and the libesedb
documentation of the ESE database file header ("Database state").

Usage, extraction (after the copy)::

    record_copy_state(
        entry, dest_path, REGISTRY_HIVE,
        source_path=source_path, partition_index=partition_index,
        manifest_data=manifest_data, callbacks=callbacks,
    )

Usage, ingestion (before the copy is read, and only for a copy that is
read; outside a ``file_unit``)::

    report_read_state(
        hive_path, REGISTRY_HIVE,
        source_path=source_path, partition_index=partition_index,
        callbacks=callbacks, evidence_conn=evidence_conn,
        evidence_id=evidence_id, run_id=run_id,
        extractor_name=self.metadata.name, artifact_type="typed_urls",
    )

Neither changes the status of a run: the file was read in full.
"""
from __future__ import annotations

import struct
from dataclasses import dataclass, field
from pathlib import Path, PureWindowsPath
from typing import Any, Dict, Optional, Union

from core.logging import get_logger
from .extraction_warnings import (
    CATEGORY_DATABASE,
    CATEGORY_REGISTRY,
    SEVERITY_WARNING,
    WARNING_TYPE_TRANSACTION_LOG_NOT_APPLIED,
    ExtractionWarningCollector,
)
from .log_text import EVIDENCE_TEXT_LIMIT, log_safe

__all__ = [
    "CLEAN",
    "DIRTY",
    "UNKNOWN",
    "REGISTRY_HIVE",
    "ESE_DATABASE",
    "MANIFEST_KEY",
    "TransactionState",
    "hive_state",
    "ese_state",
    "state_of",
    "warning_text",
    "record_copy_state",
    "report_read_state",
]

LOGGER = get_logger("extractors._shared.transaction_state")

# States
CLEAN = "clean"
DIRTY = "dirty"
UNKNOWN = "unknown"

# Kinds of file
REGISTRY_HIVE = "registry_hive"
ESE_DATABASE = "ese_database"

# Key of the state in the manifest entry of a copied file
MANIFEST_KEY = "transaction_state"

# Registry base block: the part the checksum covers, and the checksum
_HIVE_HEADER_SIZE = 512
_HIVE_SIGNATURE = b"regf"
_HIVE_CHECKSUM_OFFSET = 508
# File type of a primary file (1, 2 and 6 are transaction logs)
_HIVE_PRIMARY_FILE = 0

# ESE file header: signature at offset 4, database state at offset 52
_ESE_HEADER_SIZE = 56
_ESE_SIGNATURE = b"\xef\xcd\xab\x89"
_ESE_STATE_OFFSET = 52
_ESE_CLEAN_SHUTDOWN = 3
_ESE_STATE_NAMES = {
    1: "just created",
    2: "dirty shutdown",
    3: "clean shutdown",
    4: "being converted",
    5: "force detach",
}


@dataclass(frozen=True)
class TransactionState:
    """
    The state of one copied file.

    Attributes:
        kind: ``REGISTRY_HIVE`` or ``ESE_DATABASE``
        state: ``CLEAN``, ``DIRTY`` or ``UNKNOWN``
        details: What the header says. A hive: ``primary_sequence``,
            ``secondary_sequence``, ``checksum_valid``. A database:
            ``database_state`` (the number) and ``database_state_name``.
            ``UNKNOWN``: ``reason``.
    """

    kind: str
    state: str
    details: Dict[str, Any] = field(default_factory=dict)

    @property
    def dirty(self) -> bool:
        return self.state == DIRTY

    def record(self) -> Dict[str, Any]:
        """The state as the manifest entry of the file keeps it."""
        return {"state": self.state, **self.details}

    def reason(self) -> str:
        """Why the file is dirty, in the words of a log line."""
        if self.kind == REGISTRY_HIVE:
            parts = []
            primary = self.details.get("primary_sequence")
            secondary = self.details.get("secondary_sequence")
            if primary != secondary:
                parts.append(f"sequence numbers {primary} and {secondary}")
            if self.details.get("checksum_valid") is False:
                parts.append("header checksum wrong")
            return ", ".join(parts)
        return (
            f"database state: {self.details.get('database_state_name')} "
            f"({self.details.get('database_state')})"
        )


def _header(path: Union[str, Path], size: int) -> Optional[bytes]:
    """The first ``size`` bytes of the copy, or None when it cannot be read."""
    try:
        with open(path, "rb") as handle:
            return handle.read(size)
    except OSError:
        return None


def hive_state(path: Union[str, Path]) -> TransactionState:
    """
    State of the copy of a registry hive, from its base block.

    Args:
        path: The copy in the case folder

    Returns:
        ``DIRTY`` when the two sequence numbers differ or the checksum of
        the base block is wrong, ``CLEAN`` when neither is the case,
        ``UNKNOWN`` for a file that cannot be read or is not the primary
        file of a hive.
    """
    header = _header(path, _HIVE_HEADER_SIZE)
    if header is None:
        return TransactionState(REGISTRY_HIVE, UNKNOWN, {"reason": "the file could not be read"})
    if len(header) < _HIVE_HEADER_SIZE:
        return TransactionState(REGISTRY_HIVE, UNKNOWN, {"reason": "shorter than a hive header"})
    if header[:4] != _HIVE_SIGNATURE:
        return TransactionState(REGISTRY_HIVE, UNKNOWN, {"reason": "no regf signature"})
    primary, secondary = struct.unpack_from("<II", header, 4)
    file_type = struct.unpack_from("<I", header, 28)[0]
    if file_type != _HIVE_PRIMARY_FILE:
        return TransactionState(
            REGISTRY_HIVE, UNKNOWN,
            {"reason": f"not the primary file of a hive (file type {file_type})"},
        )
    stored = struct.unpack_from("<I", header, _HIVE_CHECKSUM_OFFSET)[0]
    checksum_valid = stored == _hive_checksum(header)
    dirty = primary != secondary or not checksum_valid
    return TransactionState(
        REGISTRY_HIVE,
        DIRTY if dirty else CLEAN,
        {
            "primary_sequence": primary,
            "secondary_sequence": secondary,
            "checksum_valid": checksum_valid,
        },
    )


def _hive_checksum(header: bytes) -> int:
    """XOR-32 checksum of the first 508 bytes of a base block."""
    checksum = 0
    for (group,) in struct.iter_unpack("<I", header[:_HIVE_CHECKSUM_OFFSET]):
        checksum ^= group
    if checksum == 0xFFFFFFFF:
        return 0xFFFFFFFE
    if checksum == 0:
        return 1
    return checksum


def ese_state(path: Union[str, Path]) -> TransactionState:
    """
    State of the copy of an ESE database, from its file header.

    Args:
        path: The copy in the case folder

    Returns:
        ``CLEAN`` for the database state clean shutdown, ``DIRTY`` for every
        other state, ``UNKNOWN`` for a file that cannot be read or has no
        ESE header.
    """
    header = _header(path, _ESE_HEADER_SIZE)
    if header is None:
        return TransactionState(ESE_DATABASE, UNKNOWN, {"reason": "the file could not be read"})
    if len(header) < _ESE_HEADER_SIZE:
        return TransactionState(ESE_DATABASE, UNKNOWN, {"reason": "shorter than an ESE header"})
    if header[4:8] != _ESE_SIGNATURE:
        return TransactionState(ESE_DATABASE, UNKNOWN, {"reason": "no ESE signature"})
    number = struct.unpack_from("<I", header, _ESE_STATE_OFFSET)[0]
    return TransactionState(
        ESE_DATABASE,
        CLEAN if number == _ESE_CLEAN_SHUTDOWN else DIRTY,
        {
            "database_state": number,
            "database_state_name": _ESE_STATE_NAMES.get(number, "not known"),
        },
    )


_STATE_OF = {REGISTRY_HIVE: hive_state, ESE_DATABASE: ese_state}


def state_of(path: Union[str, Path], kind: str) -> TransactionState:
    """State of the copy at ``path`` (``kind``: ``REGISTRY_HIVE`` or ``ESE_DATABASE``)."""
    return _STATE_OF[kind](path)


def warning_text(
    state: TransactionState,
    source_path: Any,
    partition_index: Optional[int],
    *,
    for_log: bool = False,
) -> str:
    """
    The warning of a dirty file: its name, why it is dirty, what it means.

    Args:
        state: The state of the file (``DIRTY``)
        source_path: Path of the file in the evidence
        partition_index: Its partition, or None when it is not known
        for_log: The path comes from the evidence: for a log line it is
            written with ``log_safe``. The manifest keeps it as it is.
    """
    path = log_safe(source_path, EVIDENCE_TEXT_LIMIT) if for_log else str(source_path)
    where = path if partition_index is None else f"{path} (partition {partition_index})"
    if state.kind == REGISTRY_HIVE:
        return (
            f"Registry hive {where} is in a dirty state ({state.reason()}): its last changes "
            "are only in the transaction logs beside it (.LOG1, .LOG2), which are not read. "
            "Keys and values that were changed last may be missing, have their earlier "
            "content, or still be shown although they were deleted"
        )
    return (
        f"ESE database {where} was not shut down cleanly ({state.reason()}): its last changes "
        "are only in the log files beside it, which are not applied. "
        "Records that were changed last may be missing, have their earlier content, "
        "or still be shown although they were deleted"
    )


def _warn(state: TransactionState, source_path: Any, partition_index: Optional[int], callbacks) -> None:
    line = warning_text(state, source_path, partition_index, for_log=True)
    if callbacks is not None:
        callbacks.on_log(line, "warning")
    LOGGER.warning("%s", line)


def record_copy_state(
    entry: Dict[str, Any],
    copy_path: Union[str, Path],
    kind: str,
    *,
    source_path: Any,
    partition_index: Optional[int],
    manifest_data: Optional[Dict[str, Any]],
    callbacks,
) -> TransactionState:
    """
    Extraction: record the state of a copied hive or database.

    The manifest entry of the file gets the state (``MANIFEST_KEY``). A
    dirty file gets a warning in the run log (the worker writes it to the
    evidence log too) and a note in the manifest. The status of the run is
    not changed.

    Args:
        entry: Manifest entry of the copied file
        copy_path: The copy in the case folder
        kind: ``REGISTRY_HIVE`` or ``ESE_DATABASE``
        source_path: Path of the file in the evidence
        partition_index: Its partition
        manifest_data: Manifest of the run (its ``notes``)
        callbacks: Extractor callbacks

    Returns:
        The state
    """
    state = state_of(copy_path, kind)
    entry[MANIFEST_KEY] = state.record()
    if state.dirty:
        _warn(state, source_path, partition_index, callbacks)
        if manifest_data is not None:
            manifest_data.setdefault("notes", []).append(
                warning_text(state, source_path, partition_index)
            )
    return state


def report_read_state(
    copy_path: Union[str, Path],
    kind: str,
    *,
    source_path: Any,
    partition_index: Optional[int],
    callbacks,
    evidence_conn,
    evidence_id: int,
    run_id: str,
    extractor_name: str,
    artifact_type: Optional[str] = None,
) -> TransactionState:
    """
    Ingestion: report a dirty hive or database before its copy is read.

    The state is read from the copy itself, not from the manifest, so the
    copy of a run of an earlier version is reported too. A dirty copy gets
    the warning in the log of the ingestion and a row in
    ``extraction_warnings`` (the warnings of the Audit tab), written into
    the open transaction of the ingestion. The extractor declares
    ``extraction_warnings`` in ``ingestion_tables``, so the frame replaces
    its earlier rows. Call it for a copy the ingestion reads, and outside a
    ``file_unit``: the warning holds whether the rows of the file can be
    written or not.

    The status of the ingestion is not changed.

    Returns:
        The state
    """
    state = state_of(copy_path, kind)
    if not state.dirty:
        return state
    _warn(state, source_path, partition_index, callbacks)

    hive = state.kind == REGISTRY_HIVE
    collector = ExtractionWarningCollector(
        # The column takes no NULL: a run without a run id has an empty one
        extractor_name=extractor_name, run_id=run_id or "", evidence_id=evidence_id,
    )
    collector.add_warning(
        WARNING_TYPE_TRANSACTION_LOG_NOT_APPLIED,
        # The name of the file; the whole path is the source file
        item_name=PureWindowsPath(str(source_path).replace("/", "\\")).name or str(source_path),
        severity=SEVERITY_WARNING,
        category=CATEGORY_REGISTRY if hive else CATEGORY_DATABASE,
        artifact_type=artifact_type,
        source_file=str(source_path),
        item_value=(
            f"{state.reason()}; the {'transaction logs' if hive else 'log files'} beside "
            "the file are not applied: what was changed last may be missing or have its "
            "earlier content, what was deleted last may still be shown"
        ),
        context_json={"partition_index": partition_index, "kind": state.kind, **state.record()},
    )
    collector.make_bindable()
    collector.flush_to_database(evidence_conn, commit=False)
    return state
