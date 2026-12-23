"""
Simple cache index file parser.

Parses Chromium simple cache index files to extract entry metadata
(hash, last_used_time, entry_size) for forensic timeline correlation.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional, Tuple

from core.logging import get_logger
from ._schemas import (
    SIMPLE_INDEX_ACCEPTED_MAGICS,
    SIMPLE_INDEX_VERSION,
    SIMPLE_INDEX_MIN_VERSION,
    SIMPLE_INDEX_PACKED_SIZE_VERSION,
    WINDOWS_EPOCH_OFFSET_MICROSECONDS,
)

LOGGER = get_logger("extractors.cache_simple.index")


# One entry, the same in every version (simple_index.cc, EntryMetadata::Serialize)
_ENTRY = struct.Struct("<QqQ")
# The size without the in-memory data in the lowest 8 bits
_PACKED_SIZE_MASK = ~0xFF


@dataclass
class IndexEntry:
    """Parsed entry from the cache index file."""
    entry_hash: int  # 64-bit hash of the cache key (URL)
    last_used_time: Optional[datetime]  # When the entry was last accessed; None: the index has no time for it
    entry_size: int  # Size in bytes (since version 8 rounded up to 256)


@dataclass
class IndexMetadata:
    """Parsed metadata from the cache index file header."""
    magic: int
    version: int
    entry_count: int
    cache_size: int
    write_reason: int
    cache_last_modified: Optional[datetime] = None


def _last_used_time(value: int) -> Optional[datetime]:
    """
    The time an index entry holds, None when it holds none.

    The field is in microseconds since 1601. It is 0 when the time is not
    set. In the index of a CacheStorage cache it is no time in newer versions
    (Chrome 65 still wrote one): Chromium keeps the size of the trailer to
    prefetch there, a number far below 1970 (#256).
    """
    if value <= WINDOWS_EPOCH_OFFSET_MICROSECONDS:
        return None
    try:
        return datetime.fromtimestamp((value - WINDOWS_EPOCH_OFFSET_MICROSECONDS) / 1_000_000, tz=timezone.utc)
    except (ValueError, OSError, OverflowError):
        return None


def parse_index_file(file_path: Path) -> Tuple[Optional[IndexMetadata], List[IndexEntry]]:
    """
    Parse a Chromium simple cache index file.

    The index file format (per simple_index_file.cc):
    1. Pickle header: payload_size (uint32) + CRC (uint32)
    2. Index metadata: magic (uint64), version (uint32), entry_count (uint64),
       cache_size (uint64), write_reason (uint32)
    3. Entries, 24 bytes each: hash_key (uint64), last used (int64, see
       ``_last_used_time``), size (uint64; since version 8 its lowest 8 bits
       are other data)
    4. Final data: cache_last_modified (int64)

    Args:
        file_path: Path to index file (either 'index' or 'the-real-index')

    Returns:
        Tuple of (IndexMetadata, list of IndexEntry) or (None, []) on failure
    """
    entries = []

    try:
        data = file_path.read_bytes()
        if len(data) < 8:  # Minimum: pickle header
            LOGGER.debug("Index file too small: %s (%d bytes)", file_path, len(data))
            return None, []

        # Parse Pickle header
        # The Pickle format: uint32 payload_size, then payload bytes
        # For SimpleIndexPickle, header also contains uint32 crc after payload_size
        offset = 0

        # Skip pickle header (payload_size)
        payload_size = struct.unpack_from('<I', data, offset)[0]
        offset += 4

        # After payload_size comes the CRC (part of custom PickleHeader)
        if len(data) < offset + 4:
            LOGGER.debug("Index file missing CRC header: %s", file_path)
            return None, []

        crc_read = struct.unpack_from('<I', data, offset)[0]
        offset += 4

        # Now parse index metadata
        # magic (uint64), version (uint32), entry_count (uint64), cache_size (uint64), reason (uint32)
        if len(data) < offset + 8 + 4 + 8 + 8 + 4:
            LOGGER.debug("Index file too small for metadata: %s", file_path)
            return None, []

        magic = struct.unpack_from('<Q', data, offset)[0]
        offset += 8

        version = struct.unpack_from('<I', data, offset)[0]
        offset += 4

        entry_count = struct.unpack_from('<Q', data, offset)[0]
        offset += 8

        cache_size = struct.unpack_from('<Q', data, offset)[0]
        offset += 8

        write_reason = struct.unpack_from('<I', data, offset)[0]
        offset += 4

        # Validate magic and version
        if magic not in SIMPLE_INDEX_ACCEPTED_MAGICS:
            LOGGER.debug("Invalid index magic: 0x%x in %s (not in accepted set)",
                        magic, file_path)
            return None, []

        if version < SIMPLE_INDEX_MIN_VERSION or version > SIMPLE_INDEX_VERSION:
            LOGGER.warning("Unsupported index version %d (supported: %d-%d) in %s",
                          version, SIMPLE_INDEX_MIN_VERSION, SIMPLE_INDEX_VERSION, file_path)
            # Continue anyway - format is usually stable

        if entry_count > 1000000:  # Sanity check
            LOGGER.warning("Suspicious entry count %d in %s", entry_count, file_path)
            return None, []

        metadata = IndexMetadata(
            magic=magic,
            version=version,
            entry_count=entry_count,
            cache_size=cache_size,
            write_reason=write_reason,
        )

        # Each entry: hash_key (uint64), last_used (int64), size (uint64)
        for i in range(entry_count):
            if len(data) < offset + _ENTRY.size:
                LOGGER.warning("Index file truncated at entry %d/%d: %s", i, entry_count, file_path)
                break
            entry_hash, last_used_us, packed_size = _ENTRY.unpack_from(data, offset)
            offset += _ENTRY.size
            entries.append(IndexEntry(
                entry_hash=entry_hash,
                last_used_time=_last_used_time(last_used_us),
                entry_size=(
                    packed_size & _PACKED_SIZE_MASK
                    if version >= SIMPLE_INDEX_PACKED_SIZE_VERSION else packed_size
                ),
            ))

        # Parse final data: cache_last_modified (int64)
        if len(data) >= offset + 8:
            cache_last_modified_raw = struct.unpack_from('<q', data, offset)[0]
            # This is base::Time::ToInternalValue() — microseconds since 1601
            try:
                unix_microseconds = cache_last_modified_raw - WINDOWS_EPOCH_OFFSET_MICROSECONDS
                if unix_microseconds > 0:
                    metadata.cache_last_modified = datetime.fromtimestamp(
                        unix_microseconds / 1_000_000, tz=timezone.utc
                    )
            except (ValueError, OSError):
                pass

        LOGGER.debug("Parsed index file %s: %d entries, cache_size=%d bytes",
                    file_path.name, len(entries), cache_size)

        return metadata, entries

    except Exception as e:
        LOGGER.warning("Failed to parse index file %s: %s", file_path, e)
        return None, []


# Backward compatibility alias
_parse_index_file = parse_index_file
