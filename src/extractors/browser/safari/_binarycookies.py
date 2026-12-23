"""
Reader of ``Cookies.binarycookies``, the cookie file of Safari (issue #258).

It reads cookie by cookie: a page or a cookie that cannot be read costs
nothing but itself and is counted in ``UnreadParts``. The file is evidence,
so no count, size or offset in it is trusted.

Format (libyal/dtformats, "Safari Cookies"):

    file    "cook", number of pages (uint32 BE), size of each page (uint32
            BE), the pages, a footer that is not read
    page    signature 00 00 01 00, number of cookies (uint32), offset of each
            cookie in the page (uint32), 00 00 00 00, the cookies
    cookie  size (uint32), 4 bytes, flags (uint32), 4 bytes, offsets in the
            cookie of domain, name, path and value (uint32 each), 8 bytes,
            expiry and creation (double, seconds since 2001-01-01 UTC), then
            the texts, each ended by a zero byte
"""
from __future__ import annotations

import struct
from bisect import bisect_right
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from extractors._shared.unread_parts import PartNotRead, UnreadParts

__all__ = ["BinaryCookie", "read_binary_cookies"]

_FILE_SIGNATURE = b"cook"
# As dtformats gives it, and as the binarycookies library writes it
_PAGE_SIGNATURES = (b"\x00\x00\x01\x00", b"\x00\x01\x00\x00")
_PAGE_HEADER_SIZE = 8
# A checksum (uint32 BE) and this signature; the library writes other bytes
_FOOTER_SIZE = 8
_FOOTER_SIGNATURE = b"\x07\x17\x20\x05"
# size, flags, offsets of domain, name, path and value, expiry, creation
_COOKIE_HEADER = struct.Struct("<I4xI4x4I8x2d")
_COCOA_EPOCH = datetime(2001, 1, 1, tzinfo=timezone.utc)
_FLAG_SECURE = 0x1
_FLAG_HTTPONLY = 0x4


@dataclass
class BinaryCookie:
    """One cookie. Value, path and the times are None when they cannot be read."""
    domain: str
    name: str
    value: Optional[str]
    path: Optional[str]
    expires: Optional[datetime]
    creation: Optional[datetime]
    is_secure: bool
    is_httponly: bool


def read_binary_cookies(data: bytes, unread: UnreadParts) -> List[BinaryCookie]:
    """
    The cookies of a file, in its order.

    Args:
        data: Content of the file
        unread: Takes the pages, cookies and values that could not be read

    Raises:
        PartNotRead: The file is no cookie file, or its list of pages is not
            in it
    """
    if data[:4] != _FILE_SIGNATURE:
        raise PartNotRead("the file is empty" if not data else "the file does not begin with the signature 'cook'")
    if len(data) < 8:
        raise PartNotRead("the file ends inside its header")
    page_count = struct.unpack_from(">I", data, 4)[0]
    start = 8 + 4 * page_count
    if start > len(data):
        raise PartNotRead(f"the file names {page_count} page(s), more than its {len(data)} bytes can list")

    cookies: List[BinaryCookie] = []
    pages = unread.rows("pages", "page(s)")
    for number, (size,) in enumerate(struct.iter_unpack(">I", data[8:start]), 1):
        missing = start + size - len(data)
        if missing > 0:
            pages.add(f"the file ends {missing} bytes before the end of page {number}")
        try:
            _Page(data[start:start + size], number, unread).read_into(cookies)
        except PartNotRead as error:
            # A page that is cut off is counted once
            if missing <= 0:
                pages.add(error)
        start += size
    if page_count == 0 and len(data) > start + _FOOTER_SIZE and data[start + 4:start + 8] != _FOOTER_SIGNATURE:
        unread.add("pages", PartNotRead(f"the file names no page, but {len(data) - start} bytes follow"))
    elif _is_page_start(data[start:start + _PAGE_HEADER_SIZE + 4]):
        unread.add("pages", PartNotRead(
            f"another page follows the {page_count} page(s) the file names", rows_read=page_count
        ))
    return cookies


def _is_page_start(data: bytes) -> bool:
    """Whether a page begins here: its signature, and a first cookie right
    after the list of offsets."""
    if len(data) < _PAGE_HEADER_SIZE + 4 or data[:4] not in _PAGE_SIGNATURES:
        return False
    count, first = struct.unpack_from("<2I", data, 4)
    return first == _PAGE_HEADER_SIZE + 4 * count + 4


class _Page:
    """Reads the cookies of one page."""

    def __init__(self, data: bytes, number: int, unread: UnreadParts) -> None:
        self._data = data
        self._number = number
        self._unread = unread
        self._unusable = unread.values("cookies", "cookie(s)")
        # Bytes of text that may still be looked at. Those of a page need no
        # more than its size; offsets that point into each other would let a
        # small file take any time and memory
        self._room = 2 * len(data)
        # Where the cookies of the list begin, in order
        self._starts: List[int] = []

    def read_into(self, cookies: List[BinaryCookie]) -> None:
        """Append the cookies of the page to ``cookies``.

        Raises:
            PartNotRead: The page has no header, or no cookie and an unknown
                signature
        """
        data = self._data
        if len(data) < _PAGE_HEADER_SIZE:
            raise PartNotRead(f"page {self._number} has {len(data)} bytes and no header")
        count = struct.unpack_from("<I", data, 4)[0]
        if count == 0 and data[:4] not in _PAGE_SIGNATURES:
            raise PartNotRead(f"page {self._number} begins with {data[:4].hex()} and not with its signature")

        list_size = 4 * min(count, (len(data) - _PAGE_HEADER_SIZE) // 4)
        offsets = struct.iter_unpack("<I", data[_PAGE_HEADER_SIZE:_PAGE_HEADER_SIZE + list_size])
        self._starts = sorted({offset for (offset,) in offsets if self._is_cookie_start(offset)})
        not_read = self._unread.rows("cookies", "cookie(s)")
        seen = set()
        # The list of offsets ends where the first cookie begins
        list_end = len(data)
        position = _PAGE_HEADER_SIZE
        for index in range(count):
            if position + 4 > list_end:
                self._list_is_wrong(f"it names {count} cookie(s), its list ends after {index}", index)
                return
            offset = struct.unpack_from("<I", data, position)[0]
            position += 4
            try:
                if offset in seen:
                    raise PartNotRead(f"the offset {offset} is named twice in page {self._number}")
                seen.add(offset)
                cookies.append(self._cookie(offset))
            except (PartNotRead, UnicodeDecodeError) as error:
                not_read.add(error)
            else:
                list_end = min(list_end, offset)
        if position + 4 <= list_end and data[position:position + 4] != b"\x00\x00\x00\x00":
            self._list_is_wrong(f"its list goes on after the {count} cookie(s) it names", count)

    def _list_is_wrong(self, reason: str, cookies_read: int) -> None:
        self._unread.add(f"page {self._number}", PartNotRead(reason, rows_read=cookies_read))

    def _is_cookie_start(self, start: int) -> bool:
        """Whether a whole cookie with texts inside it begins here. A wrong
        offset rarely looks so, and must not cut off the cookie it points into."""
        if not _PAGE_HEADER_SIZE <= start <= len(self._data) - _COOKIE_HEADER.size:
            return False
        size, _flags, *texts, _expires, _creation = _COOKIE_HEADER.unpack_from(self._data, start)
        return start + size <= len(self._data) and all(_COOKIE_HEADER.size <= text < size for text in texts)

    def _end(self, start: int, size: int) -> int:
        """Where the cookie at ``start`` ends: with a size that is too large
        where the next one begins, so that it takes no text of that one."""
        end = min(start + size, len(self._data))
        following = bisect_right(self._starts, start)
        return min(end, self._starts[following]) if following < len(self._starts) else end

    def _cookie(self, start: int) -> BinaryCookie:
        """
        The cookie at ``start``. Without its domain or name it is no use; a
        value, a path or a time that cannot be read is counted and left empty.

        Raises:
            PartNotRead, UnicodeDecodeError: The cookie, its domain or its
                name cannot be read
        """
        if not _PAGE_HEADER_SIZE <= start <= len(self._data) - _COOKIE_HEADER.size:
            raise PartNotRead(f"a cookie at offset {start} is not in page {self._number}")
        size, flags, domain, name, path, value, expires, creation = _COOKIE_HEADER.unpack_from(self._data, start)
        if size < _COOKIE_HEADER.size:
            raise PartNotRead(f"a cookie of {size} bytes is smaller than its header")
        end = self._end(start, size)
        return BinaryCookie(
            domain=self._text(start, end, domain, "domain"),
            name=self._text(start, end, name, "name"),
            value=self._text_or_none(start, end, value, "value"),
            path=self._text_or_none(start, end, path, "path"),
            expires=self._time_or_none(expires, "expiry"),
            creation=self._time_or_none(creation, "creation"),
            is_secure=bool(flags & _FLAG_SECURE),
            is_httponly=bool(flags & _FLAG_HTTPONLY),
        )

    def _text(self, start: int, end: int, offset: int, what: str) -> str:
        """The text at ``offset`` of the cookie from ``start`` to ``end``, up
        to its zero byte."""
        begin = start + offset
        if offset < _COOKIE_HEADER.size or begin >= end:
            raise PartNotRead(f"the {what} of a cookie begins at offset {offset}, outside of it")
        stop = min(end, begin + self._room)
        zero = self._data.find(b"\x00", begin, stop)
        self._room -= (stop if zero < 0 else zero) - begin
        if zero < 0:
            raise PartNotRead(
                f"the {what} of a cookie has no end" if stop == end
                else f"the cookies of page {self._number} lie in each other"
            )
        return self._data[begin:zero].decode("utf-8")

    def _text_or_none(self, start: int, end: int, offset: int, what: str) -> Optional[str]:
        try:
            return self._text(start, end, offset, what)
        except (PartNotRead, UnicodeDecodeError) as error:
            self._unusable.add(error)
            return None

    def _time_or_none(self, seconds: float, what: str) -> Optional[datetime]:
        try:
            return _COCOA_EPOCH + timedelta(seconds=seconds)
        except (ValueError, OverflowError):
            self._unusable.add(f"the {what} of a cookie is no time: {seconds} seconds since 2001")
            return None
