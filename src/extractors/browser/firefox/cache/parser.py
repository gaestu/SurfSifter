"""
Firefox Cache2 Parser

Parses Firefox cache2 entry files (body-first layout, big-endian metadata).
Extracts URLs, HTTP metadata, and elements from cache entry files.

Firefox cache2 layout:
┌─────────────────────────────────────────────────────────────┐
│ Response Body (raw or compressed)                           │  ← Offset 0
├─────────────────────────────────────────────────────────────┤
│ Metadata Checksum (4 bytes, big-endian Jenkins Hash)        │  ← metaOffset
├─────────────────────────────────────────────────────────────┤
│ Hash Array (2 bytes × chunk_count)                          │
├─────────────────────────────────────────────────────────────┤
│ CacheFileMetadataHeader (28-32 bytes, BIG ENDIAN)           │
├─────────────────────────────────────────────────────────────┤
│ Key (cache key/URL) + null terminator                       │
├─────────────────────────────────────────────────────────────┤
│ Elements (key\\0value\\0 pairs)                              │
├─────────────────────────────────────────────────────────────┤
│ Metadata Offset (4 bytes, big-endian uint32)                │  ← LAST 4 bytes
└─────────────────────────────────────────────────────────────┘

Version 4 (Firefox 153) puts the version a second time before the offset. The
highest bit of the offset says that body and metadata are encrypted.

Reference:
- https://www.forensicswiki.org/wiki/Mozilla_Cache2
- https://firefox-source-docs.mozilla.org/netwerk/cache2/cache2.html
"""

from __future__ import annotations

import hashlib
import re
import struct
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from core.logging import get_logger
from extractors._shared.unread_parts import PartNotRead, UnreadParts, value_not_read

LOGGER = get_logger("extractors.cache_firefox.parser")

# Firefox cache2 constants
CACHE2_VERSIONS = {1, 2, 3, 4}  # Supported versions
_VERSIONS_END = 100  # From here on no version, but other data read as one
CACHE2_CHUNK_SIZE = 262144  # 256 KB chunks for hash array


@dataclass
class Cache2ParseResult:
    """Result from parsing a Firefox cache2 entry file."""
    url: Optional[str] = None
    cache_key: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    elements: Dict[str, str] = field(default_factory=dict)
    is_image: bool = False
    content_type: Optional[str] = None
    content_encoding: Optional[str] = None
    content_length: Optional[int] = None
    response_code: Optional[int] = None
    body_offset: int = 0
    body_size: int = 0


@dataclass
class HttpMetadata:
    """HTTP metadata extracted from response-head element."""
    response_code: Optional[int] = None
    content_type: Optional[str] = None
    content_encoding: Optional[str] = None
    content_length: Optional[int] = None
    cache_control: Optional[str] = None
    date: Optional[str] = None
    age: Optional[int] = None
    last_modified: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "response_code": self.response_code,
            "content_type": self.content_type,
            "content_encoding": self.content_encoding,
            "content_length": self.content_length,
            "cache_control": self.cache_control,
            "date": self.date,
            "age": self.age,
            "last_modified": self.last_modified,
        }


def parse_cache2_entry(
    file_path: Path, file_entry: Optional[dict] = None, unread: Optional[UnreadParts] = None
) -> Cache2ParseResult:
    """
    Parse Firefox cache2 entry file (metadata at END, big-endian).

    Args:
        file_path: Path to extracted cache entry file
        file_entry: Optional manifest entry dict (for context)
        unread: Counts a value the entry is kept without. Without it one
            raises ``PartNotRead``.

    Returns:
        Cache2ParseResult with parsed data. A key that is no http address (an
        internal key of Firefox) gives one without ``url``.

    Raises:
        PartNotRead: The file is no cache entry, or a damaged one
    """
    try:
        data = file_path.read_bytes()
    except OSError as error:
        raise PartNotRead(f"the copy could not be read: {error}") from error
    file_size = len(data)

    # Minimum size: at least 4 bytes for meta_offset
    if file_size < 4:
        raise PartNotRead(f"the file is too small for a cache entry ({file_size} bytes)")

    # 1. Read metadata offset from LAST 4 bytes (BIG ENDIAN). 0: no body
    version_word, meta_offset = struct.unpack(">II", data[-8:].rjust(8, b"\0"))
    if version_word == 4 and meta_offset & 0x80000000:
        raise PartNotRead("the entry is encrypted (Firefox 153 and later can encrypt its disk cache)")
    if meta_offset != 0 and meta_offset >= file_size - 4:
        raise PartNotRead(f"the offset of the metadata ({meta_offset}) is beyond the end of the file")

    # 2. Body is from 0 to meta_offset
    body_size = meta_offset

    # 3. Calculate hash array size
    hash_count = (meta_offset + CACHE2_CHUNK_SIZE - 1) // CACHE2_CHUNK_SIZE if meta_offset > 0 else 0
    hashes_len = hash_count * 2

    # 4. Calculate offsets for metadata components
    checksum_offset = meta_offset
    hashes_offset = checksum_offset + 4
    header_offset = hashes_offset + hashes_len

    # Check if we have enough data for minimum header
    if file_size < header_offset + 28 + 4:  # +4 for meta_offset at end
        raise PartNotRead("the file is too small for the header of a cache entry")

    # 5. Parse header (BIG ENDIAN)
    header_data = data[header_offset:header_offset + 32]
    (
        version,
        fetch_count,
        last_fetched,
        last_modified,
        frecency,
        expiration,
        key_size,
    ) = struct.unpack(">7I", header_data[0:28])

    # Version 1: 28-byte header (no flags)
    # Version 2+: 32-byte header (with flags)
    header_size = 28 if version == 1 else 32

    # A later version is read like the last one that is known
    if not 1 <= version < _VERSIONS_END:
        raise PartNotRead(f"the version of the entry ({version}) is none of Firefox: its end is damaged")
    if version not in CACHE2_VERSIONS:
        LOGGER.debug("Unusual cache2 version %d in %s (continuing anyway)", version, file_path)

    flags = 0
    if version >= 2 and len(header_data) >= 32:
        flags = struct.unpack(">I", header_data[28:32])[0]

    # 6. Extract key (URL)
    key_offset = header_offset + header_size

    # Validate key_size
    if key_size == 0:
        raise PartNotRead("the entry has no key")
    if key_offset + key_size > file_size - 4:
        raise PartNotRead(f"the key ({key_size} bytes) goes beyond the end of the file")

    key_bytes = data[key_offset:key_offset + key_size]
    if data[key_offset + key_size]:
        raise PartNotRead(f"the key does not end after {key_size} bytes, where the header says")
    if b'\x00' in key_bytes:
        raise PartNotRead(f"the key ({key_size} bytes) has zeros in it")
    cache_key = key_bytes.decode('utf-8', errors='replace')

    # Extract URL from cache key
    url = extract_url_from_key(cache_key)

    # 7. Parse elements (key\0value\0 pairs)
    elements_offset = key_offset + key_size + 1  # +1 for null terminator
    # Before the meta_offset field, and since version 4 the version before it
    elements_end = file_size - (8 if version >= 4 else 4)
    elements, rest = _read_elements(data[elements_offset:elements_end])
    if rest:
        value_not_read(
            PartNotRead(f"its last {rest} byte(s) are no name with a value"), "metadata", unread, "cache entry"
        )

    # 8. Extract HTTP metadata from elements
    http_meta = extract_http_metadata(elements, unread)

    # Determine if image based on content type or URL extension
    is_image = _is_image_content(http_meta.content_type, url)

    # Convert timestamps to ISO format
    metadata = {
        "version": version,
        "fetch_count": fetch_count,
        "frecency": frecency,
        "flags": flags,
    }

    if last_fetched > 0 and last_fetched < 2000000000:  # Reasonable Unix timestamp
        metadata["last_fetched"] = datetime.fromtimestamp(last_fetched, tz=timezone.utc).isoformat()
        metadata["last_fetched_unix"] = last_fetched
    if last_modified > 0 and last_modified < 2000000000:
        metadata["last_modified"] = datetime.fromtimestamp(last_modified, tz=timezone.utc).isoformat()
        metadata["last_modified_unix"] = last_modified
    if expiration > 0 and expiration != 0xFFFFFFFF and expiration < 2000000000:
        metadata["expiration"] = datetime.fromtimestamp(expiration, tz=timezone.utc).isoformat()
        metadata["expiration_unix"] = expiration

    return Cache2ParseResult(
        url=url,
        cache_key=cache_key,
        metadata=metadata,
        elements=elements,
        is_image=is_image,
        content_type=http_meta.content_type,
        content_encoding=http_meta.content_encoding,
        content_length=http_meta.content_length,
        response_code=http_meta.response_code,
        body_offset=0,
        body_size=body_size,
    )


def read_key_sha1(file_path: Path) -> Optional[str]:
    """
    SHA1 of the key of a cache2 entry file, as 40 upper-case hex characters.

    Firefox names an entry file after it (``CacheFileIOManager::HashToStr``
    of the SHA1 of the key), so the copy of a recovered file can be checked
    against its name (#121). Only the end of the file is read, with the
    layout and checks of ``parse_cache2_entry``, and the key is hashed in
    parts: the copy of a reused record can be any file, of any size.

    Returns:
        The hash, or None when the file is not a cache2 entry with a key, or
        cannot be read.
    """
    try:
        with open(file_path, "rb") as f:
            file_size = f.seek(0, 2)
            if file_size < 4:
                return None
            f.seek(file_size - 4)
            meta_offset = struct.unpack(">I", f.read(4))[0]
            if meta_offset != 0 and meta_offset >= file_size - 4:
                return None

            hash_count = (meta_offset + CACHE2_CHUNK_SIZE - 1) // CACHE2_CHUNK_SIZE if meta_offset > 0 else 0
            header_offset = meta_offset + 4 + hash_count * 2
            if file_size < header_offset + 28 + 4:
                return None

            f.seek(header_offset)
            header_data = f.read(32)
            if len(header_data) < 28:
                return None
            version = struct.unpack(">I", header_data[0:4])[0]
            key_size = struct.unpack(">I", header_data[24:28])[0]
            header_size = 28 if version == 1 else 32
            key_offset = header_offset + header_size
            if key_size == 0 or key_offset + key_size > file_size - 4:
                return None

            f.seek(key_offset)
            digest = hashlib.sha1()
            remaining = key_size
            while remaining:
                part = f.read(min(remaining, 1024 * 1024))
                if not part:
                    return None
                digest.update(part)
                remaining -= len(part)
            return digest.hexdigest().upper()
    except (OSError, struct.error) as e:
        LOGGER.debug("Cannot read the key of %s: %s", file_path, e)
        return None


def parse_elements(data: bytes) -> Dict[str, str]:
    """
    Parse cache2 elements section (key\\0value\\0 pairs).

    Known keys:
    - "request-method" → "GET", "POST", etc.
    - "response-head" → Full HTTP response headers
    - "security-info" → TLS certificate chain (binary, skip decoding)
    - "original-response-headers" → Pre-modification headers

    Args:
        data: Raw bytes from elements section

    Returns:
        Dict mapping element keys to values (text keys only)
    """
    return _read_elements(data)[0]


def _read_elements(data: bytes) -> Tuple[Dict[str, str], int]:
    """The elements, and how many bytes after them are none. Firefox writes
    nothing after the last one."""
    elements: Dict[str, str] = {}

    # Binary keys to skip (contain non-text data)
    binary_keys = {"security-info", "alt-data", "alt-data-info"}

    i = rest = 0
    while i < len(data):
        # Find key (null-terminated)
        null_pos = data.find(b'\x00', i)
        if null_pos == -1 or null_pos == i:
            rest = len(data) - i
            break

        key = data[i:null_pos].decode('utf-8', errors='replace')
        i = null_pos + 1

        # Find value (null-terminated)
        null_pos = data.find(b'\x00', i)
        if null_pos == -1:
            # Its end is missing: what is there is kept, and counted
            value_bytes = data[i:]
            rest = len(value_bytes)
            i = len(data)
        else:
            value_bytes = data[i:null_pos]
            i = null_pos + 1

        # Skip binary keys
        if key in binary_keys:
            continue

        # Try to decode value as text
        try:
            value = value_bytes.decode('utf-8', errors='replace')
            elements[key] = value
        except Exception:
            # Skip values that can't be decoded
            pass

    return elements, rest


def extract_http_metadata(elements: Dict[str, str], unread: Optional[UnreadParts] = None) -> HttpMetadata:
    """
    Parse response-head element for HTTP metadata.

    Args:
        elements: Parsed elements dict
        unread: Counts a status code that cannot be read. Without it one
            raises ``PartNotRead``.

    Returns:
        HttpMetadata with parsed values
    """
    result = HttpMetadata()

    response_head = elements.get("response-head", "")
    if not response_head:
        return result

    lines = response_head.split('\r\n')
    if not lines:
        lines = response_head.split('\n')

    # Parse status line (e.g., "HTTP/1.1 200 OK")
    if lines:
        status_line = lines[0]
        parts = status_line.split()
        if len(parts) < 2:
            value_not_read(
                PartNotRead(f"the status line is {status_line[:50]!r}"), "response head", unread, "cache entry"
            )
        else:
            code = parts[1]
            if code.isascii() and code.isdigit() and len(code) <= 3:
                result.response_code = int(code)
            else:
                value_not_read(
                    PartNotRead(f"the status code is {code[:50]!r}"), "response head", unread, "cache entry"
                )

    # Parse headers
    for line in lines[1:]:
        if ':' not in line:
            continue
        header_name, _, header_value = line.partition(':')
        header_name = header_name.strip().lower()
        header_value = header_value.strip()

        if header_name == "content-type":
            # Take only the MIME type, ignore parameters like charset
            result.content_type = header_value.split(';')[0].strip()
        elif header_name == "content-encoding":
            result.content_encoding = header_value
        elif header_name == "content-length":
            try:
                result.content_length = int(header_value)
            except ValueError:
                pass
        elif header_name == "cache-control":
            result.cache_control = header_value
        elif header_name == "date":
            result.date = _http_date(header_value)
        elif header_name == "age":
            # Age is cache age in seconds
            try:
                result.age = int(header_value)
            except ValueError:
                pass
        elif header_name == "last-modified":
            result.last_modified = _http_date(header_value)

    return result


def _http_date(value: str) -> str:
    """An HTTP date ("Thu, 01 Jan 2026 12:00:00 GMT") in ISO format; the text
    as it is when it is none."""
    try:
        return parsedate_to_datetime(value).isoformat()
    except (ValueError, TypeError, OverflowError):
        # OverflowError: a year or a time zone with 20 digits
        return value


def extract_url_from_key(key_str: str) -> Optional[str]:
    """
    Extract URL from Firefox cache2 key string.

    Key formats (Mozilla cache2 origin attributes):
    - Plain URL: "https://example.com/image.jpg"
    - Prefixed: ":/https://example.com/image.jpg"
    - Partition key: "O^partitionKey=...,:https://example.com/..."
    - Anonymous: "a,~1234,:http://example.com/..."
    - Complex: "O^partitionKey=%28https...%29,:https://..."

    Args:
        key_str: Raw key string from cache entry

    Returns:
        Extracted URL or None
    """
    if not key_str:
        return None

    # Strategy 1: Find the last occurrence of ,:http or ,:https
    # This handles partition keys and origin attributes
    for marker in (',:', ':,'):
        if marker + 'http' in key_str:
            idx = key_str.rfind(marker + 'http')
            if idx != -1:
                url_part = key_str[idx + len(marker):]
                # Clean up: take until first whitespace or null
                url = re.split(r'[\s\x00]', url_part, maxsplit=1)[0]
                if url.startswith(('http://', 'https://')):
                    return url

    # Strategy 2: Handle simple ":/" prefix
    if key_str.startswith(':/'):
        url_part = key_str[2:]
        # Remove any leading digits and comma (e.g., "0,")
        if url_part and url_part[0].isdigit() and ',' in url_part:
            url_part = url_part.split(',', 1)[1] if ',' in url_part else url_part
        url = re.split(r'[\s\x00]', url_part, maxsplit=1)[0]
        if url.startswith(('http://', 'https://')):
            return url

    # Strategy 3: Handle ":" prefix without slash
    if key_str.startswith(':') and not key_str.startswith(':/'):
        url_part = key_str[1:]
        url = re.split(r'[\s\x00]', url_part, maxsplit=1)[0]
        if url.startswith(('http://', 'https://')):
            return url

    # Strategy 4: Direct regex search for URL
    url_match = re.search(r'https?://[^\s\x00]+', key_str)
    if url_match:
        return url_match.group(0)

    # Strategy 5: If key looks like a URL directly
    if key_str.startswith(('http://', 'https://')):
        url = re.split(r'[\s\x00]', key_str, maxsplit=1)[0]
        return url

    LOGGER.debug("Could not extract URL from key: %s", key_str[:100] if len(key_str) > 100 else key_str)
    return None


def _is_image_content(content_type: Optional[str], url: Optional[str]) -> bool:
    """
    Determine if content is an image based on content type or URL extension.

    Args:
        content_type: HTTP Content-Type header value
        url: URL string

    Returns:
        True if content appears to be an image
    """
    if content_type:
        ct_lower = content_type.lower()
        if ct_lower.startswith("image/") or "svg" in ct_lower:
            return True

    if url:
        url_lower = url.lower()
        image_extensions = [".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".svg", ".ico", ".avif", ".heic"]
        if any(url_lower.endswith(ext) or f"{ext}?" in url_lower for ext in image_extensions):
            return True

    return False
