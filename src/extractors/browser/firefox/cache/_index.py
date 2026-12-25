"""Firefox cache2 index file parser.

Parses the binary ``cache2/index`` file that Firefox maintains for its HTTP cache,
and its journal ``cache2/index.log``. All multi-byte integers are big-endian
(``NetworkEndian``) as defined in ``netwerk/cache2/CacheIndex.h``.

The index contains a ``CacheIndexRecord`` (``#pragma pack(push, 1)``)
for every cache entry — including entries whose content has been evicted or
marked for deletion.  This metadata can prove site visits even when the
cached content is gone.

The versions read (``kIndexVersion``)::

    0x9   Firefox 78       header 12 bytes, records 41 bytes
    0xA   Firefox 91-152   header 16 bytes (kilobytes written)
    0xC   Firefox 153      header 20 bytes (entries encrypted or not); one
                           bit of the file size is a flag now
    0xD   Firefox 154-     records 45 bytes: the time of the last fetch and
                           the fetch count in the place of the start and stop
                           time (read over, no column for them yet)

The journal has the records of the same version and does not name it.

What could not be read goes to ``UnreadParts``; a file of which nothing can be
read raises ``PartNotRead``.

Reference:
    - CacheIndex.h  (mozilla-central): header/record struct, flag masks
    - CacheIndex.cpp (mozilla-central): kIndexVersion, serialisation logic
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, NamedTuple, NoReturn, Optional

from core.logging import get_logger
from extractors._shared.extraction_warnings import CATEGORY_BINARY, ExtractionWarningCollector
from extractors._shared.unread_parts import PartNotRead, UnreadParts, row_not_read

LOGGER = get_logger(__name__)

# ---------------------------------------------------------------------------
# Index version constants (CacheIndex.cpp: ``#define kIndexVersion``)
# ---------------------------------------------------------------------------
INDEX_VERSION_9 = 0x00000009
INDEX_VERSION_A = 0x0000000A
INDEX_VERSION_C = 0x0000000C
INDEX_VERSION_D = 0x0000000D


class _Layout(NamedTuple):
    header_size: int
    # hash, frecency, origin attributes hash, two values that depend on the
    # version, content type, flags
    record: struct.Struct


_LAYOUTS: Dict[int, _Layout] = {
    INDEX_VERSION_9: _Layout(12, struct.Struct("!20sIQHHBI")),
    INDEX_VERSION_A: _Layout(16, struct.Struct("!20sIQHHBI")),
    INDEX_VERSION_C: _Layout(20, struct.Struct("!20sIQHHBI")),
    INDEX_VERSION_D: _Layout(20, struct.Struct("!20sIQIIBI")),
}
KNOWN_VERSIONS = frozenset(_LAYOUTS)

# Trailing CRC hash size
CRC_SIZE = 4

# ---------------------------------------------------------------------------
# mFlags bitmasks (CacheIndex.h)
# ---------------------------------------------------------------------------
FLAG_INITIALIZED = 0x80000000
FLAG_ANONYMOUS = 0x40000000
FLAG_REMOVED = 0x20000000
FLAG_DIRTY = 0x10000000  # Cleared on disk writes
FLAG_FRESH = 0x08000000  # Cleared on disk writes
FLAG_PINNED = 0x04000000
FLAG_HAS_ALT_DATA = 0x02000000
FLAG_FILE_SIZE_MASK = 0x00FFFFFF  # File size in KB (lower 24 bits)
# From version 0xC on: the bit above it says that the entry has a
# No-Vary-Search header
FLAG_FILE_SIZE_MASK_C = 0x007FFFFF

# ---------------------------------------------------------------------------
# Content type enum (nsICacheEntry.idl)
# ---------------------------------------------------------------------------
MAX_KNOWN_CONTENT_TYPE = 6
CONTENT_TYPES: Dict[int, str] = {
    0: "unknown",
    1: "other",
    2: "javascript",
    3: "image",
    4: "media",
    5: "stylesheet",
    6: "wasm",
}


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------
@dataclass(slots=True)
class CacheIndexEntry:
    """Represents an entry in the Firefox cache2 index."""

    hash: str               # SHA1 hash (hex, uppercase)
    frecency: int           # Frecency score
    origin_attrs_hash: int  # uint64 origin attributes hash
    on_start_time: Optional[int]  # Response start (uint16, ms resolution); not in 0xD
    on_stop_time: Optional[int]   # Response end (uint16, ms resolution); not in 0xD
    content_type: int       # Content type enum (0-6)
    flags: int              # Full mFlags uint32
    file_size_mask: int = FLAG_FILE_SIZE_MASK

    @property
    def is_initialized(self) -> bool:
        return bool(self.flags & FLAG_INITIALIZED)

    @property
    def is_anonymous(self) -> bool:
        return bool(self.flags & FLAG_ANONYMOUS)

    @property
    def is_removed(self) -> bool:
        return bool(self.flags & FLAG_REMOVED)

    @property
    def is_pinned(self) -> bool:
        return bool(self.flags & FLAG_PINNED)

    @property
    def has_alt_data(self) -> bool:
        return bool(self.flags & FLAG_HAS_ALT_DATA)

    @property
    def file_size_kb(self) -> int:
        """File size in KB (the lower bits of the flags)."""
        return self.flags & self.file_size_mask

    @property
    def content_type_name(self) -> str:
        return CONTENT_TYPES.get(self.content_type, f"unknown({self.content_type})")


@dataclass
class CacheIndex:
    """Represents a parsed Firefox cache2 index."""

    version: int
    timestamp: int              # Unix timestamp (seconds)
    is_dirty: bool
    kb_written: Optional[int]   # None for version 9
    entries: List[CacheIndexEntry]


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------
def parse_cache_index(
    index_path: Path,
    warning_collector: Optional[ExtractionWarningCollector] = None,
    unread: Optional[UnreadParts] = None,
) -> CacheIndex:
    """Parse Firefox cache2 index file.

    Args:
        index_path: Path to the cache2 index file.
        warning_collector: Optional structured warning collector.  When
            provided, format anomalies are persisted to the
            ``extraction_warnings`` table for forensic review in the
            Audit tab.
        unread: Counts what of the records could not be read. Without it the
            first one raises ``PartNotRead``.

    Raises:
        PartNotRead: The header cannot be read, or the version is not known
    """
    warnings = _Warnings(index_path, "firefox_cache2_index", warning_collector)
    data = warnings.read()

    version = int.from_bytes(data[0:4], "big") if len(data) >= 4 else None
    if version is not None and version not in KNOWN_VERSIONS:
        known = [f"0x{v:X}" for v in sorted(KNOWN_VERSIONS)]
        warnings.refuse(
            "version_unsupported",
            f"the version 0x{version:X} of the index is not known (known: {', '.join(known)})",
            {"found_version": f"0x{version:X}", "known_versions": known},
        )
    if version is None or len(data) < _LAYOUTS[version].header_size + CRC_SIZE:
        warnings.refuse("file_corrupt", f"the file is too small for the header of an index ({len(data)} bytes)")

    header_size = _LAYOUTS[version].header_size
    # Version, timestamp, dirty; kilobytes written; entries encrypted or not
    header = struct.unpack(f"!{header_size // 4}I", data[:header_size])
    index = CacheIndex(
        version=version,
        timestamp=header[1],
        is_dirty=header[2] != 0,
        kb_written=header[3] if len(header) > 3 else None,
        entries=_read_records(data, header_size, version, "cache index", warnings, unread),
    )
    LOGGER.info(
        "Parsed cache index v0x%X: %d entries, %d removed, dirty=%s",
        version, len(index.entries), sum(1 for e in index.entries if e.is_removed), index.is_dirty,
    )
    return index


def parse_journal(
    journal_path: Path,
    version: int,
    warning_collector: Optional[ExtractionWarningCollector] = None,
    unread: Optional[UnreadParts] = None,
) -> List[CacheIndexEntry]:
    """Parse Firefox cache2 journal file (``index.log``).

    The journal has the records of the index and a trailing 4-byte CRC, but
    **no** header, so it does not say which version its records are of.

    Args:
        journal_path: Path to the ``cache2/index.log`` file.
        version: Version of the index in the same folder.
        warning_collector: Optional warning collector.
        unread: As in ``parse_cache_index``.

    Raises:
        PartNotRead: The file cannot be read
    """
    warnings = _Warnings(journal_path, "firefox_cache2_journal", warning_collector)
    data = warnings.read()
    if len(data) < CRC_SIZE:
        warnings.refuse("file_corrupt", f"the file is too small for a journal ({len(data)} bytes)")
    entries = _read_records(data, 0, version, "cache journal", warnings, unread)
    LOGGER.info("Parsed cache journal: %d entries", len(entries))
    return entries


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------
class _Warnings:
    """The structured warnings of one file, for the Audit tab."""

    def __init__(self, path: Path, item_name: str, collector: Optional[ExtractionWarningCollector]) -> None:
        self._path = path
        self._item_name = item_name
        self._collector = collector

    def add(self, warning_type: str, severity: str, message: str, context: Optional[dict] = None) -> None:
        if self._collector:
            self._collector.add_warning(
                warning_type=warning_type,
                item_name=self._item_name,
                severity=severity,
                category=CATEGORY_BINARY,
                artifact_type="cache_index",
                source_file=str(self._path),
                item_value=message,
                context_json=context,
            )

    def refuse(self, warning_type: str, message: str, context: Optional[dict] = None) -> NoReturn:
        self.add(warning_type, "error", message, context)
        raise PartNotRead(message)

    def read(self) -> bytes:
        try:
            return self._path.read_bytes()
        except OSError as error:
            self.refuse("file_corrupt", f"the copy could not be read: {error}")


def _read_records(
    data: bytes, start: int, version: int, part: str, warnings: _Warnings, unread: Optional[UnreadParts]
) -> List[CacheIndexEntry]:
    """The records between ``start`` and the trailing hash."""
    size = _LAYOUTS[version].record.size
    region = len(data) - start - CRC_SIZE
    count, remainder = divmod(region, size)
    entries: List[CacheIndexEntry] = []
    unknown_content_types: set = set()
    for offset in range(start, start + count * size, size):
        try:
            entry = _parse_index_record(data[offset:offset + size], version)
        except PartNotRead as error:
            row_not_read(error, part, unread, "record(s)")
            continue
        entries.append(entry)
        if entry.content_type > MAX_KNOWN_CONTENT_TYPE:
            unknown_content_types.add(entry.content_type)

    if remainder:
        message = f"the file ends within a record of {size} bytes: it is cut off, or its last {remainder} bytes are no record"
        warnings.add(
            "binary_format_error", "warning", message,
            {"region_size": region, "record_size": size, "remainder": remainder},
        )
        cut_off = PartNotRead(message, rows_read=len(entries))
        if unread is None:
            raise cut_off
        unread.add(part, cut_off)
    if unknown_content_types:
        warnings.add(
            "binary_format_error",
            "info",
            f"Unknown mContentType values encountered: {sorted(unknown_content_types)} "
            f"(known range: 0-{MAX_KNOWN_CONTENT_TYPE})",
            {"unknown_content_types": sorted(unknown_content_types)},
        )
    return entries


def _parse_index_record(data: bytes, version: int) -> CacheIndexEntry:
    """One CacheIndexRecord (all big-endian)::

        uint8[20] SHA1 hash
        uint32    mFrecency
        uint64    mOriginAttrsHash
        uint16    mOnStartTime    (0xD: uint32 mLastFetched)
        uint16    mOnStopTime     (0xD: uint32 mFetchCount)
        uint8     mContentType
        uint32    mFlags

    ``PartNotRead`` when it is zeros: a file whose end was never written.
    """
    sha1, frecency, origin_attrs_hash, first, second, content_type, flags = _LAYOUTS[version].record.unpack(data)
    if not any(data):
        raise PartNotRead("the record is zeros")
    has_times = version != INDEX_VERSION_D
    return CacheIndexEntry(
        hash=sha1.hex().upper(),
        frecency=frecency,
        origin_attrs_hash=origin_attrs_hash,
        on_start_time=first if has_times else None,
        on_stop_time=second if has_times else None,
        content_type=content_type,
        flags=flags,
        file_size_mask=FLAG_FILE_SIZE_MASK if version <= INDEX_VERSION_A else FLAG_FILE_SIZE_MASK_C,
    )
