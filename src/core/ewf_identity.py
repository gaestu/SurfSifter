"""
Identity of an EWF image, to relink an evidence to its moved image (#41).

An evidence names its image by an absolute path. When the image (or the
case) is moved, the path is gone. Relink Image points the evidence at the
image in its new place, and only after a check shows that the selected image
is the image of the evidence:

- ``read_ewf_identity`` reads what the image says about itself, in seconds:
  media size, sector size and count, the acquisition hashes stored in it
  and its header values. Add Evidence keeps this record with a new image
  (``evidences.ewf_info_json``).
- ``hash_ewf_media`` reads all media data and computes MD5 and SHA-1, as
  ``ewfverify`` does.
- ``check_relink`` compares the record of the evidence with the selected
  image and says what matched, what differs and what could not be compared.
  A relink passes only if no value differs and at least one value of the
  case's record was compared; the integrity of the selected image (its
  computed hashes against the hashes stored in it) must not differ, but
  does not count as such a comparison, since it says nothing about which
  image it is.

The acquisition and system dates of the header are recorded but not
compared: libewf gives them in the local time zone of the workstation, so
the same image shows other dates on a workstation in another time zone.

No time and no random value is written here (forensic integrity: the
result depends on the image and the record only).
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from core.evidence_fs import DIRECT_FILESYSTEM_DESCRIPTION
from core.logging import get_logger

LOGGER = get_logger(__name__)

#: Version of the record in ``evidences.ewf_info_json``
IDENTITY_VERSION = 1

#: Hash algorithms an EWF image stores and that are computed (pyewf names)
HASH_ALGORITHMS: Tuple[str, ...] = ("MD5", "SHA1")

#: Header values that are recorded but not compared (local time of the
#: workstation, see the module text)
UNCOMPARED_HEADERS = frozenset({"acquiry_date", "system_date"})

#: Bytes read at a time by ``hash_ewf_media``
HASH_READ_SIZE = 16 * 1024 * 1024

#: Names of the compared values, as the result shows them
FIRST_SEGMENT_SIZE = "Size of the first segment file"
PARTITION_TABLE = "Partition table"
MEDIA_SIZE = "Media size"
BYTES_PER_SECTOR = "Bytes per sector"
NUMBER_OF_SECTORS = "Number of sectors"
HEADER_VALUES = "Header values"

MATCH = "match"
DIFFERS = "differs"
NOT_COMPARED = "not_compared"


class HashCancelled(Exception):
    """The full hash of the media was cancelled."""


def stored_hash_name(algorithm: str) -> str:
    """Name of an acquisition hash stored in the image, as shown."""
    return f"{_shown_algorithm(algorithm)} stored in the image"


def computed_hash_name(algorithm: str) -> str:
    """Name of the computed hash of the media data, as shown."""
    return f"Computed {_shown_algorithm(algorithm)} of the media data"


def _shown_algorithm(algorithm: str) -> str:
    return "SHA-1" if algorithm == "SHA1" else algorithm


# ---------------------------------------------------------------------------
# Reading the image
# ---------------------------------------------------------------------------


def _open_handle(segments: Sequence[Path]) -> Any:
    from core.evidence_fs import open_ewf_handle

    return open_ewf_handle(segments)


def identity_from_handle(handle: Any, segment_count: int) -> Dict[str, Any]:
    """
    The identity record of an open pyewf handle.

    Args:
        handle: Open pyewf handle (or an object with the same methods)
        segment_count: Number of segment files of the image (recorded, not
            compared: a copy can be cut into other segments)

    Returns:
        The record: ``version``, ``media_size``, ``bytes_per_sector``,
        ``number_of_sectors``, ``segment_count``, ``stored_hashes``
        (algorithm -> lower-case hex; only the hashes the image has) and
        ``headers`` (name -> value, sorted by name).
    """
    try:
        hash_values = handle.get_hash_values() or {}
    except OSError as exc:
        LOGGER.warning("The stored hashes of the image could not be read: %s", exc)
        hash_values = {}
    stored_hashes: Dict[str, str] = {}
    for algorithm in HASH_ALGORITHMS:
        value = hash_values.get(algorithm)
        if value:
            stored_hashes[algorithm] = str(value).strip().lower()
    try:
        header_values = handle.get_header_values() or {}
    except OSError as exc:
        LOGGER.warning("The header values of the image could not be read: %s", exc)
        header_values = {}
    headers = {str(name): str(value) for name, value in sorted(header_values.items())}
    return {
        "version": IDENTITY_VERSION,
        "media_size": int(handle.get_media_size()),
        "bytes_per_sector": int(handle.get_bytes_per_sector()),
        "number_of_sectors": int(handle.get_number_of_sectors()),
        "segment_count": int(segment_count),
        "stored_hashes": stored_hashes,
        "headers": headers,
    }


def read_ewf_identity(segments: Sequence[Path]) -> Dict[str, Any]:
    """
    Read the identity record of an EWF image (seconds: no media data is read).

    Args:
        segments: The segment files of the image (``find_ewf_segments``)

    Raises:
        OSError: The image cannot be opened
    """
    handle = _open_handle(segments)
    try:
        return identity_from_handle(handle, len(segments))
    finally:
        handle.close()


def hash_ewf_media(
    segments: Sequence[Path],
    *,
    progress: Optional[Callable[[int, int], None]] = None,
    cancelled: Optional[Callable[[], bool]] = None,
) -> Dict[str, str]:
    """
    Compute MD5 and SHA-1 of all media data of an EWF image.

    Args:
        segments: The segment files of the image
        progress: Called with (bytes read, media size) after each read
        cancelled: Asked before each read; True ends the hash

    Returns:
        algorithm -> lower-case hex digest (``HASH_ALGORITHMS``)

    Raises:
        HashCancelled: ``cancelled`` returned True
        OSError: The image cannot be opened or read, or the read ended
            before the media size
    """
    handle = _open_handle(segments)
    try:
        return hash_media_of_handle(handle, progress=progress, cancelled=cancelled)
    finally:
        handle.close()


def hash_media_of_handle(
    handle: Any,
    *,
    progress: Optional[Callable[[int, int], None]] = None,
    cancelled: Optional[Callable[[], bool]] = None,
) -> Dict[str, str]:
    """``hash_ewf_media`` on an open handle."""
    media_size = int(handle.get_media_size())
    digests = {"MD5": hashlib.md5(), "SHA1": hashlib.sha1()}
    offset = 0
    while offset < media_size:
        if cancelled is not None and cancelled():
            raise HashCancelled()
        data = handle.read_buffer_at_offset(min(HASH_READ_SIZE, media_size - offset), offset)
        if not data:
            raise OSError(
                f"The image could not be read past byte {offset:,} of {media_size:,}."
            )
        for digest in digests.values():
            digest.update(data)
        offset += len(data)
        if progress is not None:
            progress(offset, media_size)
    return {algorithm: digests[algorithm].hexdigest() for algorithm in HASH_ALGORITHMS}


# ---------------------------------------------------------------------------
# Comparing
# ---------------------------------------------------------------------------


#: A comparison with what the case recorded about the image of the evidence
BASIS_RECORD = "record"
#: A comparison of the selected image with itself (its integrity)
BASIS_SELF = "self"


def _cut(text: Optional[str], limit: Optional[int]) -> Optional[str]:
    if text is None or limit is None or len(text) <= limit:
        return text
    return f"{text[:limit]}… ({len(text) - limit:,} more characters)"


@dataclass(frozen=True)
class Comparison:
    """One compared value."""

    name: str
    status: str  # MATCH, DIFFERS or NOT_COMPARED
    recorded: Optional[str] = None
    found: Optional[str] = None
    reason: str = ""  # why not compared
    basis: str = BASIS_RECORD
    # A match made on less than the whole value: ``found`` says what was
    # compared, and summary() names the match with it, as line() does
    qualified: bool = False

    def line(self, limit: Optional[int] = None) -> str:
        """
        The comparison as one line of text.

        Args:
            limit: Cut each value (recorded, found, reason) after this many
                characters, with a note how many were left out (for the
                screen; the logs keep the whole values)
        """
        recorded, found, reason = _cut(self.recorded, limit), _cut(self.found, limit), _cut(self.reason, limit)
        if self.status == MATCH:
            return f"{self.name}: same ({found})" if found else f"{self.name}: same"
        if self.status == DIFFERS:
            return f"{self.name}: recorded {recorded}, selected image {found}"
        return f"{self.name}: not compared ({reason})"


@dataclass(frozen=True)
class RelinkCheck:
    """Result of ``check_relink``."""

    comparisons: Tuple[Comparison, ...]
    #: Record to store with the evidence after a relink that passed
    identity: Dict[str, Any] = field(default_factory=dict)

    @property
    def differences(self) -> List[Comparison]:
        return [c for c in self.comparisons if c.status == DIFFERS]

    @property
    def matches(self) -> List[Comparison]:
        return [c for c in self.comparisons if c.status == MATCH]

    @property
    def not_compared(self) -> List[Comparison]:
        return [c for c in self.comparisons if c.status == NOT_COMPARED]

    @property
    def record_matches(self) -> List[Comparison]:
        """Matches with what the case recorded (not the integrity check)."""
        return [c for c in self.matches if c.basis == BASIS_RECORD]

    @property
    def passed(self) -> bool:
        """No value differs and at least one value of the record was compared."""
        return not self.differences and bool(self.record_matches)

    def refusal_reason(self) -> str:
        """Why the relink is refused; empty if it passed."""
        if any(c.basis == BASIS_RECORD for c in self.differences):
            return "The selected image differs from the image of the evidence."
        if self.differences:
            return ("The media data of the selected image do not give the hashes stored in it: "
                    "the copy is damaged.")
        if not self.record_matches:
            return ("Nothing that the case recorded about the image of the evidence could be compared, "
                    "so the selected image cannot be shown to be that image.")
        return ""

    def summary(self) -> str:
        """The comparisons on one line, for a log record."""
        parts = []
        if self.differences:
            parts.append("differs: " + "; ".join(c.line() for c in self.differences))
        if self.matches:
            parts.append("same: " + ", ".join(
                f"{c.name} ({c.found})" if c.qualified else c.name for c in self.matches
            ))
        if self.not_compared:
            parts.append("not compared: " + "; ".join(f"{c.name} ({c.reason})" for c in self.not_compared))
        computed = self.identity.get("computed_hashes") or {}
        if computed:
            parts.append("computed: " + ", ".join(
                f"{_shown_algorithm(a)}={computed[a]}" for a in HASH_ALGORITHMS if a in computed
            ))
        return " | ".join(parts)

    def details(self) -> Dict[str, Any]:
        """The result as a dict for the audit log."""
        return {
            "passed": self.passed,
            "comparisons": [
                {
                    "name": c.name,
                    "status": c.status,
                    "recorded": c.recorded,
                    "found": c.found,
                    "reason": c.reason,
                    "basis": c.basis,
                }
                for c in self.comparisons
            ],
            "computed_hashes": dict(self.identity.get("computed_hashes") or {}),
        }


def parse_identity(ewf_info_json: Optional[str]) -> Optional[Dict[str, Any]]:
    """
    The identity record stored with an evidence, or None if it has none.

    A record that cannot be read (not JSON, not an object, no version) counts
    as none, and a warning is logged.
    """
    if not ewf_info_json:
        return None
    try:
        record = json.loads(ewf_info_json)
    except (TypeError, ValueError) as exc:
        LOGGER.warning("The stored image record could not be read: %s", exc)
        return None
    if not isinstance(record, dict) or "version" not in record:
        LOGGER.warning("The stored image record has no version; it is not used")
        return None
    return record


def identity_json(identity: Dict[str, Any]) -> str:
    """The record as stored in ``evidences.ewf_info_json`` (sorted keys)."""
    return json.dumps(identity, sort_keys=True, ensure_ascii=False)


def _partition_rows(partitions: Any) -> Optional[List[Tuple[Any, Any, Any]]]:
    """(offset, length, description) of each partition, or None if not readable."""
    if not isinstance(partitions, list):
        return None
    rows = []
    for partition in partitions:
        if not isinstance(partition, dict):
            return None
        rows.append((partition.get("offset"), partition.get("length"), partition.get("description")))
    return rows


def _partition_places(rows: List[Tuple[Any, Any, Any]]) -> List[Tuple[Any, Any]]:
    """What is compared of the partitions: offset and length of each.

    The description is pytsk3's text for the type of the partition, which a
    later version of the library can write otherwise; it is shown, not
    compared. One record is compared otherwise: see _recorded_size_is_0().
    """
    return [(offset, length) for offset, length, _description in rows]


def _is_zero(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value == 0


def _is_volume_entry(rows: List[Tuple[Any, Any, Any]]) -> bool:
    """Exactly one entry, the one that list_ewf_partitions gives an image
    without a partition table (offset 0, "Direct Filesystem"; SurfSifter's
    own text, not pytsk3's), of any length."""
    return (
        len(rows) == 1
        and _is_zero(rows[0][0])
        and rows[0][2] == DIRECT_FILESYSTEM_DESCRIPTION
    )


def _recorded_size_is_0(rows: List[Tuple[Any, Any, Any]]) -> bool:
    """
    The recorded partitions are the one entry of an image without a
    partition table with length 0.

    list_ewf_partitions stored 0 for every such entry up to #209; since then
    only an image whose media size is 0 gives 0. The 0 is not compared:
    check_relink compares the place only: the selected image must give the
    same one entry (_is_volume_entry); its length is not compared.
    """
    return _is_volume_entry(rows) and _is_zero(rows[0][1])


def _partition_text(rows: List[Tuple[Any, Any, Any]]) -> str:
    if not rows:
        return "no partitions"
    return "; ".join(
        f"{description or '?'} at {offset} ({length} bytes)" for offset, length, description in rows
    )


def _compare_value(name: str, recorded: Any, found: Any, reason: str) -> Comparison:
    if recorded is None or found is None:
        return Comparison(name, NOT_COMPARED, reason=reason)
    recorded_text, found_text = str(recorded), str(found)
    if recorded_text == found_text:
        return Comparison(name, MATCH, recorded_text, found_text)
    return Comparison(name, DIFFERS, recorded_text, found_text)


def _compare_number(name: str, recorded: Any, found: Any, reason: str) -> Comparison:
    if recorded is None or found is None:
        return Comparison(name, NOT_COMPARED, reason=reason)
    try:
        recorded_number, found_number = int(recorded), int(found)
    except (TypeError, ValueError):
        return Comparison(name, NOT_COMPARED, reason="the recorded value is not a number")
    status = MATCH if recorded_number == found_number else DIFFERS
    return Comparison(name, status, f"{recorded_number:,}", f"{found_number:,}")


def check_relink(
    *,
    recorded_size: Optional[int],
    recorded_partition_info: Optional[str],
    recorded_identity: Optional[Dict[str, Any]],
    found_size: int,
    found_partitions: Optional[List[Dict[str, Any]]],
    found_identity: Dict[str, Any],
    computed_hashes: Dict[str, str],
    partition_error: str = "",
) -> RelinkCheck:
    """
    Compare what the case recorded about the image of an evidence with the
    selected image.

    The partitions are compared by offset and length of each. Recorded
    partitions that are the one entry of an image without a partition table
    with the recorded size 0 (_recorded_size_is_0) are compared by their
    place only: they match a selected image that gives that one entry too,
    whatever its length.

    Args:
        recorded_size: ``evidences.size`` (size of the first segment file
            when the image was added)
        recorded_partition_info: ``evidences.partition_info`` (JSON)
        recorded_identity: ``parse_identity(evidences.ewf_info_json)``; None
            for an evidence added before the record existed
        found_size: Size of the first segment file of the selected image
        found_partitions: ``list_ewf_partitions`` of the selected image;
            None if they could not be read
        found_identity: ``read_ewf_identity`` of the selected image
        computed_hashes: ``hash_ewf_media`` of the selected image
        partition_error: Why the partitions of the selected image could not
            be read

    Returns:
        The comparisons, and the record to store after a relink that passed
        (the record of the selected image with its computed hashes).
    """
    no_record = "the evidence was added before the image record existed"
    comparisons: List[Comparison] = [
        _compare_number(FIRST_SEGMENT_SIZE, recorded_size, found_size, "no size is recorded"),
    ]

    # Partition table: offset and length of each partition (the description
    # is shown, not compared)
    recorded_rows = None
    if recorded_partition_info:
        try:
            recorded_rows = _partition_rows(json.loads(recorded_partition_info))
        except (TypeError, ValueError):
            recorded_rows = None
    found_rows = _partition_rows(found_partitions) if found_partitions is not None else None
    if recorded_rows is None:
        reason = (
            "no partitions are recorded" if not recorded_partition_info
            else "the recorded partitions could not be read"
        )
        comparisons.append(Comparison(PARTITION_TABLE, NOT_COMPARED, reason=reason))
    elif found_rows is None:
        reason = "the partitions of the selected image could not be read"
        if partition_error:
            reason += f": {partition_error}"
        comparisons.append(Comparison(PARTITION_TABLE, NOT_COMPARED, reason=reason))
    elif _recorded_size_is_0(recorded_rows):
        # The one entry of an image without a partition table, recorded with
        # size 0 (up to #209 every such entry had 0). A recorded size of 0 is
        # not compared, only the place; the media size of the image record
        # has a line of its own.
        recorded_text = f"{DIRECT_FILESYSTEM_DESCRIPTION} at 0 (recorded size 0)"
        if _is_volume_entry(found_rows):
            comparisons.append(Comparison(
                PARTITION_TABLE, MATCH, recorded_text,
                f"{DIRECT_FILESYSTEM_DESCRIPTION} at 0; the size is not compared, the recorded size is 0",
                qualified=True,
            ))
        else:
            comparisons.append(Comparison(PARTITION_TABLE, DIFFERS, recorded_text, _partition_text(found_rows)))
    else:
        status = MATCH if _partition_places(recorded_rows) == _partition_places(found_rows) else DIFFERS
        comparisons.append(
            Comparison(PARTITION_TABLE, status, _partition_text(recorded_rows), _partition_text(found_rows))
        )

    # Values of the image record
    record = recorded_identity or {}
    reason = no_record if recorded_identity is None else "not in the recorded image record"
    comparisons.append(_compare_number(MEDIA_SIZE, record.get("media_size"), found_identity.get("media_size"), reason))
    comparisons.append(_compare_number(
        BYTES_PER_SECTOR, record.get("bytes_per_sector"), found_identity.get("bytes_per_sector"), reason
    ))
    comparisons.append(_compare_number(
        NUMBER_OF_SECTORS, record.get("number_of_sectors"), found_identity.get("number_of_sectors"), reason
    ))

    recorded_stored = dict(record.get("stored_hashes") or {})
    found_stored = dict(found_identity.get("stored_hashes") or {})
    for algorithm in HASH_ALGORITHMS:
        name = stored_hash_name(algorithm)
        if recorded_identity is None:
            comparisons.append(Comparison(name, NOT_COMPARED, reason=no_record))
        elif algorithm not in recorded_stored:
            comparisons.append(Comparison(name, NOT_COMPARED, reason="the recorded image had none"))
        elif algorithm not in found_stored:
            # A copy keeps the hashes stored in the image: another image
            comparisons.append(Comparison(name, DIFFERS, recorded_stored[algorithm], "(none)"))
        else:
            comparisons.append(_compare_value(name, recorded_stored[algorithm], found_stored[algorithm], ""))

    if recorded_identity is None or "headers" not in record:
        comparisons.append(Comparison(HEADER_VALUES, NOT_COMPARED, reason=reason))
    else:
        recorded_headers = {
            k: v for k, v in dict(record.get("headers") or {}).items() if k not in UNCOMPARED_HEADERS
        }
        found_headers = {
            k: v for k, v in dict(found_identity.get("headers") or {}).items() if k not in UNCOMPARED_HEADERS
        }
        if recorded_headers == found_headers:
            comparisons.append(Comparison(
                HEADER_VALUES, MATCH, found=f"{len(found_headers):d} values; dates not compared"
            ))
        else:
            names = sorted(set(recorded_headers) | set(found_headers))
            changed = [n for n in names if recorded_headers.get(n) != found_headers.get(n)]
            comparisons.append(Comparison(
                HEADER_VALUES,
                DIFFERS,
                "; ".join(f"{n}={recorded_headers.get(n, '(none)')}" for n in changed),
                "; ".join(f"{n}={found_headers.get(n, '(none)')}" for n in changed),
            ))

    # Computed hashes of the media data: against the acquisition hash the
    # record holds and against those computed at an earlier relink (both
    # the case's record), and against the hashes stored in the selected
    # image (its integrity, which does not count as a comparison with the
    # record)
    recorded_computed = dict(record.get("computed_hashes") or {})
    for algorithm in HASH_ALGORITHMS:
        computed = computed_hashes.get(algorithm)
        name = computed_hash_name(algorithm)
        expected_values = (
            ("acquisition hash recorded for the evidence", recorded_stored.get(algorithm), BASIS_RECORD),
            ("earlier relink value", recorded_computed.get(algorithm), BASIS_RECORD),
            ("hash stored in the selected image (integrity of the copy)", found_stored.get(algorithm), BASIS_SELF),
        )
        if computed is None:
            comparisons.append(Comparison(name, NOT_COMPARED, reason="not computed"))
            continue
        if all(expected is None for _label, expected, _basis in expected_values):
            comparisons.append(Comparison(
                name, NOT_COMPARED,
                reason=f"the selected image stores no {_shown_algorithm(algorithm)} and none is recorded "
                       f"for the evidence ({computed})",
            ))
            continue
        for label, expected, basis in expected_values:
            if expected is None:
                continue
            status = MATCH if expected.lower() == computed.lower() else DIFFERS
            comparisons.append(Comparison(
                f"{name} against the {label}", status, expected.lower(), computed, basis=basis
            ))

    identity = dict(found_identity)
    identity["computed_hashes"] = {a: computed_hashes[a] for a in HASH_ALGORITHMS if a in computed_hashes}
    return RelinkCheck(tuple(comparisons), identity)
