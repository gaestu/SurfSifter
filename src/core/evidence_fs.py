from __future__ import annotations

import fnmatch
import io
import os
import re
import stat as stat_module
import sys
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Set, Tuple, Union

from .logging import get_logger
from .wof import WOF_STREAM_NAME, WofError, wof_algorithm, wof_chunks

LOGGER = get_logger("core.evidence_fs")

# How a file of the file list was read (``EvidenceFS.open_listed_for_stream``).
# The values are written to manifests.
READ_BY_METADATA_ADDRESS = "metadata_address"
READ_BY_PATH = "path"


class ListedChunks:
    """
    The chunks of a file, as ``open_listed_for_stream`` and
    ``PyEwfTskFS.open_for_stream`` return them, and how the file was stored.

    ``stored_as`` is None for a file read as it is stored, and the name of
    the compression its content was decompressed from (``wof_xpress4k``, see
    ``core.wof``) once the first chunk has been read. Nothing is read before
    the first chunk is asked for.
    """

    __slots__ = ("stored_as", "_chunks")

    def __init__(self, read: Callable[["ListedChunks"], Iterator[bytes]]) -> None:
        self.stored_as: Optional[str] = None
        # A generator function: its body runs at the first chunk
        self._chunks = read(self)

    def __iter__(self) -> "ListedChunks":
        return self

    def __next__(self) -> bytes:
        return next(self._chunks)


# ``import_source`` of a file list row that the File List extractor wrote from
# the output of ``fls``
LISTED_BY_FLS = "fls"


def listed_metadata_address(
    inode: Any, import_source: Any, partition_index: Any, *, deleted: Any,
) -> Optional[int]:
    """
    The metadata address of a file list row that a read may use
    (``EvidenceFS.open_listed_for_stream``), or None for the read by path.

    The address is used only if all of these hold (#224, #227):

    - The row is not of a deleted file. The entry of a deleted name that is
      allocated again (``deleted-realloc``) belongs to another file now, and
      that file often has the same name and can have the same size: it would
      pass the checks of the read and count as proven.

    - ``fls`` wrote the row (``import_source``). A row of a CSV import of an
      older case can have the number of another tool in its ``inode``
      column, and a row of a folder evidence has no address.
    - The row has a partition number (0 for an image without a partition
      table, 1 and above for a partition). An address belongs to the
      partition it was listed for; a row without a number (-1, NULL) is read
      from a partition that is chosen when it is opened.
    - The address is above 0 (0 is ``$MFT`` on NTFS, #119).

    Args:
        inode: The ``inode`` column: a number, or on NTFS
            ``"<MFT entry>-<attribute type>-<attribute id>"``
        import_source: The ``import_source`` column
        partition_index: The ``partition_index`` column
        deleted: The ``deleted`` column. It has no default: every caller
            says whether its row is of a deleted file.
    """
    if deleted or import_source != LISTED_BY_FLS:
        return None
    if isinstance(partition_index, bool) or not isinstance(partition_index, int) or partition_index < 0:
        return None
    if isinstance(inode, bool):
        return None
    if isinstance(inode, str):
        # The first part is the number of the MFT entry
        number = inode.split("-", 1)[0]
        if not (number.isascii() and number.isdigit()):
            return None
        inode = int(number)
    if not isinstance(inode, int) or inode <= 0:
        return None
    return inode


def listed_stored_as(chunks: Any) -> Optional[str]:
    """``stored_as`` of the chunks of ``open_listed_for_stream`` or
    ``open_for_stream``; None for chunks of an implementation that reads
    every file as it is stored."""
    if isinstance(chunks, ListedChunks):
        return chunks.stored_as
    return None


# NTFS attribute types (the numbers of the format, which The Sleuth Kit gives
# as they are): the data streams and the reparse point
_NTFS_ATTRIBUTE_DATA = 0x80
_NTFS_ATTRIBUTE_REPARSE_POINT = 0xC0
# A reparse point holds at most 16 KiB of data after its 8-byte header
_REPARSE_POINT_MAX_SIZE = 8 + 16 * 1024


def _attribute_name(info: Any) -> Optional[str]:
    """The name of an attribute of The Sleuth Kit (a named data stream), or None."""
    name = getattr(info, "name", None)
    if isinstance(name, bytes):
        return name.decode("utf-8", "replace")
    return name if isinstance(name, str) else None


@dataclass(frozen=True)
class _NamedStream:
    """A named ``$DATA`` attribute of an NTFS entry (an alternate data
    stream): what The Sleuth Kit needs to read it, and its size."""

    type: int
    id: int
    size: int


_GLOB_WILDCARDS = re.compile(r"([*?\[])")
# One level of a pattern in which every wildcard character is escaped
_ESCAPED_ONLY = re.compile(r"(?:[^*?\[]|\[[*?\[]\])*")
_ESCAPED_WILDCARD = re.compile(r"\[([*?\[])\]")


def escape_glob(text: str) -> str:
    """
    A path as a pattern of ``iter_paths`` that matches only that path.

    ``*``, ``?`` and ``[`` are wildcards in a pattern, and a file or folder
    name can hold them (``[`` on every file system, ``*`` and ``?`` on all but
    NTFS and FAT). A path that was read from the evidence goes through this
    function before it becomes part of a pattern::

        fs.iter_paths(f"{escape_glob(folder)}/*.log")

    Each of the three characters is put in brackets (``[*]``), which every
    ``iter_paths`` reads as that one character. A folder level that holds no
    other wildcard is then looked up like a level without any: ``MountedFS``
    compares it as the host does, ``PyEwfTskFS`` takes the name as written
    and, only if there is none, one name that differs in case. (``PyEwfTskFS``
    does so in its search level by level, which every pattern with a ``/``
    and without ``**`` gets; its walk of the whole file system compares
    without case.)
    """
    return _GLOB_WILDCARDS.sub(r"[\1]", text)


def _unescape_glob_level(level: str) -> Optional[str]:
    """
    The name that one level of a pattern stands for, or None if the level
    holds a wildcard that is not escaped.
    """
    if _ESCAPED_ONLY.fullmatch(level) is None:
        return None
    return _ESCAPED_WILDCARD.sub(r"\1", level)


@dataclass
class EvidenceFileStat:
    """
    File metadata from evidence filesystem.

    Provides forensically-accurate timestamp and inode information.
    All timestamps are Unix epochs (float) for precision.

    Timestamp semantics:
        - mtime: Modification time (content changed)
        - atime: Access time (file read)
        - ctime: Metadata change time (Unix: inode change, Windows: often same as crtime)
        - crtime: Creation time (NTFS $SI Create, ext4 crtime if available)
    """
    size_bytes: int
    mtime_epoch: Optional[float]   # Modification time (Unix epoch)
    atime_epoch: Optional[float]   # Access time
    ctime_epoch: Optional[float]   # Metadata change time (NOT creation on Unix!)
    crtime_epoch: Optional[float]  # Creation time (NTFS $SI, ext4 crtime)
    inode: Optional[int]           # Inode/MFT entry number
    is_file: bool                  # True if regular file
    is_dir: bool = False           # True if directory


def is_ewf_first_segment(path: Path) -> bool:
    """True if ``path`` names the first segment of an EWF image.

    The one rule of the application for an image: its first segment, the
    extension ``.E01`` in any case. Add Evidence, Relink Image and every
    place that opens an image use it. A later segment (``.E02``) is not an
    image: libewf does not open a set from it.
    """
    return path.suffix.lower() == ".e01"


def ewf_segment_extension(first_extension: str, number: int) -> Optional[str]:
    """The extension of segment ``number`` (1 for the first) of an EWF image.

    The naming of libewf for ``.E01`` images: ``.E01`` to ``.E99``, then
    ``.EAA`` to ``.EZZ``, ``.FAA`` to ``.FZZ`` and on up to ``.ZZZ``. The
    letters take the case of the first letter of ``first_extension``
    (``.e01`` gives ``.e02`` and ``.eaa``). None past ``.ZZZ``, where the
    naming ends.
    """
    upper = first_extension[1:2].isupper()
    base = "E" if upper else "e"
    if number < 100:
        return f".{base}{number:02d}"
    rest = number - 100
    third = rest % 26
    rest //= 26
    second = rest % 26
    rest //= 26
    first = ord(base) + rest
    if first > ord("Z" if upper else "z"):
        return None
    letter_a = ord("A" if upper else "a")
    return f".{chr(first)}{chr(letter_a + second)}{chr(letter_a + third)}"


def find_ewf_segments(first_segment: Path) -> List[Path]:
    """
    The segment files of the EWF image whose first segment is ``first_segment``.

    The segments lie in the folder of the first one and have its name with
    the extension of each segment number (``ewf_segment_extension``: ``.E01``
    to ``.E99``, ``.EAA`` to ``.EZZ``, ``.FAA`` and on; the case of the
    first segment), the names ``pyewf.glob`` gives. The list ends before the
    first number whose file is not there. Another file beside the image
    (``disk.exe``, ``disk.sha256``) is never a segment.

    A path that is not a first segment (``is_ewf_first_segment``) gives a
    list of itself alone, with a warning in the log.

    Raises:
        FileNotFoundError: If ``first_segment`` does not exist
    """
    if not first_segment.exists():
        raise FileNotFoundError(f"E01 segment not found: {first_segment}")

    if not is_ewf_first_segment(first_segment):
        LOGGER.warning("Not the first segment of an EWF image (.E01): %s", first_segment.name)
        return [first_segment]

    stem = first_segment.stem
    parent = first_segment.parent
    segments = [first_segment]
    number = 2
    while True:
        extension = ewf_segment_extension(first_segment.suffix, number)
        if extension is None:
            break
        next_path = parent / f"{stem}{extension}"
        if not next_path.exists():
            break
        segments.append(next_path)
        number += 1

    LOGGER.info("Discovered %d EWF segment(s) for %s", len(segments), first_segment.name)
    return segments


def pytsk3_sleuthkit_version() -> Optional[str]:
    """
    Version of The Sleuth Kit that pytsk3 was built with, or None if unknown.

    list_ewf_partitions() and PyEwfTskFS use this library; an external fls
    can be another version.
    """
    try:
        import pytsk3  # type: ignore
        return str(pytsk3.TSK_VERSION_STR)
    except Exception:
        return None


# Signatures of BitLocker and LUKS volumes, read from the first 512 bytes of
# a volume by detect_volume_encryption().
_VOLUME_HEADER_SIZE = 512
# BitLocker: "-FVE-FS-" at offset 3 (Windows Vista, Windows 7 and later,
# Used Disk Space Only).
_BITLOCKER_SIGNATURE = b"-FVE-FS-"
# BitLocker To Go on a FAT volume: OEM id "MSWIN4.1" at offset 3 and the
# BitLocker identifier GUID 4967d63b-2e29-4ad8-8399-f6a339e3d001 at offset
# 424, in the byte order in which it is stored (as libbde compares it).
_BITLOCKER_TO_GO_OEM_ID = b"MSWIN4.1"
_BITLOCKER_TO_GO_IDENTIFIER_OFFSET = 424
_BITLOCKER_IDENTIFIER = bytes((
    0x3B, 0xD6, 0x67, 0x49, 0x29, 0x2E, 0xD8, 0x4A,
    0x83, 0x99, 0xF6, 0xA3, 0x39, 0xE3, 0xD0, 0x01,
))
# LUKS1 and LUKS2: magic "LUKS\xba\xbe" at offset 0 (primary header).
_LUKS_MAGIC = b"LUKS\xba\xbe"


def detect_volume_encryption(handle: Any, partition_offset: int) -> str:
    """
    Look for the signature of a BitLocker or LUKS volume at a partition offset.

    Reads the first 512 bytes of the volume through the open pyewf handle
    (``seek`` and ``read``); nothing is written. Returns:

    - ``"bitlocker"``: bytes 3-10 are ``-FVE-FS-`` (BitLocker volume header
      of Windows Vista, Windows 7 and later), or the volume header is that
      of BitLocker To Go on a FAT volume: bytes 3-10 are ``MSWIN4.1`` and
      bytes 424-439 are the BitLocker identifier GUID
      4967d63b-2e29-4ad8-8399-f6a339e3d001. ``MSWIN4.1`` alone is the OEM id
      of an ordinary FAT32 volume and gives ``"none"``.
      Source: libbde, "BitLocker Drive Encryption (BDE) format
      specification" (Joachim Metz), section "Volume header", and the check
      of the identifier in ``libbde/libbde_volume_header.c``.
    - ``"luks"``: bytes 0-5 are ``LUKS\\xba\\xbe``. Source: "LUKS1 On-Disk
      Format Specification" 1.2.3 (``LUKS_MAGIC``) and "LUKS2 On-Disk Format
      Specification" 1.1.5 (``MAGIC_1ST``, the primary header), cryptsetup.
    - ``"none"``: the 512 bytes were read and hold no BitLocker or LUKS
      signature. This does not mean that the volume is not encrypted:
      encryption of another kind is not checked.
    - ``"unreadable"``: the 512 bytes could not be read, so nothing was
      checked: the read raised an error or gave fewer than 512 bytes (pyewf
      gives 0 bytes without an error at an offset past the end of the
      media, for example for a partition that the partition table places
      past the end of a truncated image). A debug log line says which.

    A signature shows the header of such a volume, not that its data is
    encrypted now. The function never raises, so the detection never makes
    the listing of the partitions fail.
    """
    try:
        handle.seek(partition_offset)
        header = handle.read(_VOLUME_HEADER_SIZE)
    except Exception as exc:
        LOGGER.debug(
            "Encryption check at offset %d: the volume header could not be read: %s",
            partition_offset, exc,
        )
        return "unreadable"
    if not isinstance(header, (bytes, bytearray)) or len(header) < _VOLUME_HEADER_SIZE:
        LOGGER.debug(
            "Encryption check at offset %d: short read of the volume header (%s bytes)",
            partition_offset,
            len(header) if isinstance(header, (bytes, bytearray)) else "no",
        )
        return "unreadable"
    header = bytes(header)
    if header[3:11] == _BITLOCKER_SIGNATURE:
        return "bitlocker"
    if (
        header[3:11] == _BITLOCKER_TO_GO_OEM_ID
        and header[
            _BITLOCKER_TO_GO_IDENTIFIER_OFFSET:_BITLOCKER_TO_GO_IDENTIFIER_OFFSET + 16
        ] == _BITLOCKER_IDENTIFIER
    ):
        return "bitlocker"
    if header[0:6] == _LUKS_MAGIC:
        return "luks"
    return "none"


# What the error names when a partition of a partition table could not be
# opened and has a signature (PyEwfTskFS)
_SIGNATURE_PARTITION_TEXT = {
    "bitlocker": "The partition has a BitLocker signature. "
                 "SurfSifter cannot decrypt BitLocker volumes.",
    "luks": "The partition has a LUKS signature. "
            "SurfSifter cannot decrypt LUKS volumes.",
}
# The same for an image without a partition table, checked at its start
_SIGNATURE_IMAGE_TEXT = {
    "bitlocker": "The image has a BitLocker signature at its start. "
                 "SurfSifter cannot decrypt BitLocker volumes.",
    "luks": "The image has a LUKS signature at its start. "
            "SurfSifter cannot decrypt LUKS volumes.",
}

# Description of the one entry that list_ewf_partitions gives an image
# without a partition table (also read by core.ewf_identity.check_relink)
DIRECT_FILESYSTEM_DESCRIPTION = "Direct Filesystem"


def open_ewf_handle(ewf_paths: Sequence[Path]) -> Any:
    """
    Open an EWF image read-only with pyewf and return the handle.

    For reading the image as a whole (its stored hashes, header values and
    media data, ``core.ewf_identity``); the caller closes the handle.
    """
    try:
        import pyewf  # type: ignore
    except ModuleNotFoundError as exc:  # pragma: no cover - dependency guard
        raise RuntimeError("Reading an EWF image requires pyewf.") from exc
    handle = pyewf.handle()
    handle.open([str(path) for path in ewf_paths])
    return handle


def list_ewf_partitions(ewf_paths: List[Path]) -> List[Dict[str, Any]]:
    """
    List all partitions in an E01 image with metadata.

    Returns a list of partition info dictionaries:
    [
        {
            'index': 1,
            'addr': 0,  # pytsk3 partition address
            'offset': 1048576,  # bytes
            'length': 107374182400,  # bytes
            'block_size': 512,  # sector/block size in bytes
            'description': 'NTFS',
            'filesystem_readable': True,
            'encryption_type': 'none',
            'root_file_count': 42
        },
        ...
    ]

    Note: block_size is detected from volume info (typically 512 or 4096).
    For direct filesystems (no partition table), block_size comes from FS_Info.

    An image without a partition table gives one entry: index 0, offset 0,
    description "Direct Filesystem", root_file_count None. Its length is the
    media size of the image. filesystem_readable is True only when pytsk3 could
    open a file system at offset 0, as for a partition of a partition table;
    then block_size is that of the file system, else 512.

    encryption_type is the result of detect_volume_encryption() at the
    offset of the partition ("bitlocker", "luks", "none" or "unreadable";
    "none" means that the header was read and no signature was found,
    "unreadable" that the header could not be read and nothing was
    checked). Every partition is checked, also one
    whose file system pytsk3 could open, and the one entry of an image
    without a partition table (offset 0). Partition info stored before this
    key existed has no encryption_type.
    """
    try:
        import pyewf  # type: ignore
        import pytsk3  # type: ignore
    except ModuleNotFoundError as exc:  # pragma: no cover - dependency guard
        raise RuntimeError(
            "list_ewf_partitions requires pyewf and pytsk3 to be installed."
        ) from exc

    # Open EWF image
    handle = pyewf.handle()
    handle.open([str(path) for path in ewf_paths])

    try:
        img_info = _PyEwfImgInfo(handle, pytsk3)

        # Try to read partition table
        try:
            volume = pytsk3.Volume_Info(img_info)
        except OSError:
            # No partition table - direct filesystem
            LOGGER.debug("No partition table found - direct filesystem")

            # Open the file system as for a partition of a partition table;
            # its block size is that of the file system
            fs_block_size = 512  # Default fallback
            fs_readable = False
            try:
                fs = pytsk3.FS_Info(img_info, offset=0)
                fs_readable = True
                fs_block_size = fs.info.block_size
            except Exception as exc:
                LOGGER.debug("Image without a partition table: file system not readable: %s", exc)

            encryption_type = detect_volume_encryption(handle, 0)
            # Read while the handle is open: a closed pyewf handle gives 0
            media_size = int(handle.get_media_size())
            handle.close()
            return [{
                'index': 0,
                'addr': 0,
                'offset': 0,
                'length': media_size,
                'block_size': fs_block_size,
                'description': DIRECT_FILESYSTEM_DESCRIPTION,
                'filesystem_readable': fs_readable,
                'encryption_type': encryption_type,
                'root_file_count': None
            }]

        # Extract partition info
        partitions = []
        partition_index = 1
        volume_block_size = volume.info.block_size

        for part in volume:
            # Skip metadata partitions and unallocated space
            if part.flags != pytsk3.TSK_VS_PART_FLAG_ALLOC:
                continue

            offset = part.start * volume_block_size
            length = part.len * volume_block_size
            desc = part.desc.decode('utf-8', 'ignore')

            # Try to detect filesystem
            fs_readable = False
            root_count = None
            try:
                fs = pytsk3.FS_Info(img_info, offset=offset)
                fs_readable = True
                # Try to count root directory entries
                try:
                    root_dir = fs.open_dir("/")
                    root_count = len([
                        e for e in root_dir
                        if e.info.name.name.decode('utf-8', 'ignore') not in {'.', '..'}
                    ])
                except Exception:
                    pass
            except Exception as e:
                LOGGER.debug("Partition %d filesystem not readable: %s", part.addr, e)

            partitions.append({
                'index': partition_index,
                'addr': part.addr,
                'offset': offset,
                'length': length,
                'block_size': volume_block_size,
                'description': desc,
                'filesystem_readable': fs_readable,
                'encryption_type': detect_volume_encryption(handle, offset),
                'root_file_count': root_count
            })
            partition_index += 1

        handle.close()
        LOGGER.info("Found %d partition(s) in E01 image", len(partitions))
        return partitions

    except Exception:
        handle.close()
        raise


def open_ewf_partition(
    ewf_paths: List[Path],
    partition_index: int = -1,
) -> "PyEwfTskFS":
    """
    Open a specific partition from an EWF image.

    This is a convenience wrapper around PyEwfTskFS that makes it easy
    to open specific partitions by index.

    Args:
        ewf_paths: List of EWF segment paths (E01, E02, etc.)
        partition_index: Partition to open (from list_ewf_partitions):
            -1 = auto-select (largest NTFS/FAT with Windows folder)
             0 = direct filesystem (no partition table)
            1+ = specific partition index (from list_ewf_partitions)

    Returns:
        PyEwfTskFS instance for the requested partition

    Raises:
        ValueError: If partition_index is invalid
        RuntimeError: If partition cannot be opened

    Example:
        >>> partitions = list_ewf_partitions(ewf_paths)
        >>> for part in partitions:
        ...     if part['filesystem_readable']:
        ...         fs = open_ewf_partition(ewf_paths, partition_index=part['index'])
        ...         # Use fs.open_for_read(), fs.iter_paths(), etc.

    Note:
        The partition_index values from list_ewf_partitions() map directly
        to PyEwfTskFS partition_index parameter:
        - 0 = direct filesystem
        - 1+ = specific partition
    """
    if partition_index == -1:
        # Use existing auto-select behavior
        return PyEwfTskFS(ewf_paths, partition_index=-1)

    if partition_index == 0:
        # Direct filesystem (no partition table)
        return PyEwfTskFS(ewf_paths, partition_index=0)

    # For partition_index >= 1, validate it exists
    partitions = list_ewf_partitions(ewf_paths)

    # Find partition by index
    for part in partitions:
        if part['index'] == partition_index:
            if not part['filesystem_readable']:
                raise RuntimeError(
                    f"Partition {partition_index} is not readable: {part['description']}"
                )
            # PyEwfTskFS uses 1-based index into its internal partition list
            # which matches list_ewf_partitions() index (both start at 1)
            return PyEwfTskFS(ewf_paths, partition_index=partition_index)

    raise ValueError(
        f"Partition index {partition_index} not found. "
        f"Available: {[p['index'] for p in partitions]}"
    )


@dataclass
class PathSearch:
    """
    What one search for many patterns found (``EvidenceFS.search_paths``).

    ``paths`` has an entry for every pattern that was given, in the order
    the patterns were given: the paths that ``iter_paths(pattern)`` gives. A
    path that several patterns find is in the list of each of them. The
    paths of a pattern are in the order in which the file system lists its
    folders: for ``PyEwfTskFS`` that is the order of ``iter_paths``; for
    ``MountedFS`` it is the order of the host, which ``iter_paths`` has with
    Python 3.12 (how ``Path.rglob`` orders folders depends on the version).

    ``errors`` has the patterns whose search ended with an error; such a
    pattern has no paths. The errors are kept as they were raised, so a
    result holds what they refer to until it is dropped.

    ``folders_listed`` is the number of folders that the search by folder
    levels opened and listed (0 where ``iter_paths`` did all the searching,
    as in the base class).
    """

    paths: Dict[str, List[str]] = field(default_factory=dict)
    errors: Dict[str, Exception] = field(default_factory=dict)
    folders_listed: int = 0


def _is_level_pattern(pattern: str) -> bool:
    """
    True for a pattern that ``PyEwfTskFS`` and ``MountedFS`` match level by
    level: it has a ``/`` and no ``**``. Any other pattern is matched against
    the whole path.
    """
    return "/" in pattern and "**" not in pattern


def _search_one_by_one(fs: "EvidenceFS", patterns: Iterable[str], search: PathSearch) -> None:
    """
    ``iter_paths`` once for every pattern that ``search`` does not hold yet.

    An error of a search is kept for its pattern; the other patterns are
    still searched.
    """
    for pattern in patterns:
        if pattern in search.paths:
            continue
        try:
            search.paths[pattern] = list(fs.iter_paths(pattern))
        except Exception as error:
            search.paths[pattern] = []
            search.errors[pattern] = error


class _PatternLevel:
    """One folder level of the patterns of a search, with the levels below it."""

    __slots__ = ("text", "name", "below", "ends", "ends_as_folder", "ends_failed", "folders_failed")

    def __init__(self, text: str) -> None:
        self.text = text
        # The name the level stands for; None if it holds a wildcard
        self.name = _unescape_glob_level(text)
        self.below: Dict[str, "_PatternLevel"] = {}
        # Numbers of the searches whose last level this is: every kind of
        # entry counts, or (the pattern ends with "/") folders only
        self.ends: List[int] = []
        self.ends_as_folder: List[int] = []
        # The search of this level failed: for the patterns that end here
        # (``ends``), or for those that need a folder here (``ends_as_folder``
        # and all below)
        self.ends_failed = False
        self.folders_failed = False


# What ``matches`` of ``_LevelSearch.run`` gives for one of its two answers:
# the paths, or the error that ended the lookup
_Matches = Union[List[str], Exception]


class _LevelSearch:
    """
    The patterns of one search, grouped by their folder levels.

    Patterns that have the same levels are one search: empty levels (a
    leading or a doubled ``/``) do not count, as in ``iter_paths``. A level
    that several patterns share is one ``_PatternLevel``, so the file system
    class matches it once for every folder it is looked for in.
    """

    def __init__(self, folders_only_at_slash: bool) -> None:
        # True: a pattern that ends with "/" finds folders only (PyEwfTskFS)
        self._folders_only_at_slash = folders_only_at_slash
        self.root = _PatternLevel("")
        self._number_of: Dict[Tuple[Tuple[str, ...], bool], int] = {}
        self._patterns: List[List[str]] = []
        self.found: List[List[str]] = []
        self.failed: List[Optional[Exception]] = []

    def add(self, pattern: str) -> None:
        levels = tuple(level for level in pattern.split("/") if level)
        as_folder = self._folders_only_at_slash and pattern.endswith("/")
        number = self._number_of.get((levels, as_folder))
        if number is not None:
            if pattern not in self._patterns[number]:
                self._patterns[number].append(pattern)
            return
        number = len(self._patterns)
        self._number_of[(levels, as_folder)] = number
        self._patterns.append([pattern])
        self.found.append([])
        self.failed.append(None)
        node = self.root
        for level in levels:
            below = node.below.get(level)
            if below is None:
                below = node.below[level] = _PatternLevel(level)
            node = below
        (node.ends_as_folder if as_folder else node.ends).append(number)

    @property
    def different(self) -> int:
        """Number of searches the patterns are (patterns with the same levels are one)."""
        return len(self._patterns)

    def _fail(self, numbers: List[int], error: Exception) -> None:
        for number in numbers:
            if self.failed[number] is None:
                self.failed[number] = error

    def _fail_ends(self, level: _PatternLevel, error: Exception) -> None:
        """The lookup of the entries of a level failed: the patterns that end at it have failed."""
        level.ends_failed = True
        self._fail(level.ends, error)

    def _fail_folders(self, level: _PatternLevel, error: Exception) -> None:
        """The lookup of the folders of a level failed: the patterns that end
        at it with ``/`` and all that go on below it have failed."""
        level.folders_failed = True
        self._fail(level.ends_as_folder, error)
        pending = list(level.below.values())
        while pending:
            current = pending.pop()
            current.ends_failed = current.folders_failed = True
            self._fail(current.ends + current.ends_as_folder, error)
            pending.extend(current.below.values())

    def run(
        self,
        matches: Callable[[_PatternLevel, str, bool, bool], Tuple[_Matches, _Matches]],
    ) -> None:
        """
        Go down the folders level by level.

        ``matches(level, folder, want_any, want_folders)`` gives two answers
        about the entries of ``folder`` that the level matches: the paths of
        all of them (for the patterns that end at the level) and the paths of
        those that are folders (for the patterns that go on, or end with
        ``/``); each only if it is asked for. An answer is a list of paths or
        the error that ended its lookup, which ends the patterns the answer
        is for. An error that ``matches`` raises ends both.

        The folders are kept in a list, not on the call stack: a pattern
        built from a path of the evidence can have any number of levels. A
        folder and all below it are finished before the next folder of the
        same level, so every pattern gets its paths in the order of the
        listings.
        """
        pending: List[Tuple[_PatternLevel, str]] = [(self.root, "")]
        while pending:
            node, folder = pending.pop()
            if node.folders_failed:
                continue
            found_below: List[Tuple[_PatternLevel, List[str]]] = []
            for level in node.below.values():
                want_any = bool(level.ends) and not level.ends_failed
                want_folders = bool(level.below or level.ends_as_folder) and not level.folders_failed
                if not (want_any or want_folders):
                    continue
                try:
                    any_paths, folder_paths = matches(level, folder, want_any, want_folders)
                except Exception as error:
                    any_paths = folder_paths = error
                if want_any:
                    if isinstance(any_paths, Exception):
                        self._fail_ends(level, any_paths)
                    else:
                        for number in level.ends:
                            self.found[number].extend(any_paths)
                if want_folders:
                    if isinstance(folder_paths, Exception):
                        self._fail_folders(level, folder_paths)
                        continue
                    for number in level.ends_as_folder:
                        self.found[number].extend(folder_paths)
                    if level.below:
                        found_below.append((level, folder_paths))
            # Last in, first out: the first folder of a level is next
            for level, folder_paths in found_below:
                pending.extend((level, path) for path in reversed(folder_paths))

    def write_to(self, search: PathSearch) -> None:
        """Put what was found, and what failed, into ``search`` for every pattern."""
        for number, patterns in enumerate(self._patterns):
            error = self.failed[number]
            for pattern in patterns:
                if error is not None:
                    search.paths[pattern] = []
                    search.errors[pattern] = error
                else:
                    search.paths[pattern] = list(self.found[number])


def _search_by_levels(
    fs: "EvidenceFS",
    patterns: Iterable[str],
    matches: Callable[[_PatternLevel, str, bool, bool], Tuple[_Matches, _Matches]],
    *,
    folders_only_at_slash: bool,
    root_is_a_path: bool,
    folders_listed: Callable[[], int],
) -> PathSearch:
    """
    ``search_paths`` of a file system class that matches a pattern level by
    level: the patterns of that kind (``_is_level_pattern``) are grouped by
    their levels and answered by ``matches`` (see ``_LevelSearch.run``); any
    other pattern is searched on its own with ``fs.iter_paths``.

    Args:
        folders_only_at_slash: A pattern that ends with ``/`` finds folders only
        root_is_a_path: A pattern without a level (only ``/``) finds the root, as ``""``
        folders_listed: Gives, after the search, the number of folders that were listed
    """
    patterns = list(patterns)
    search = PathSearch()
    levels = _LevelSearch(folders_only_at_slash=folders_only_at_slash)
    others: List[str] = []
    for pattern in patterns:
        if _is_level_pattern(pattern):
            levels.add(pattern)
        else:
            others.append(pattern)

    if root_is_a_path:
        for number in levels.root.ends + levels.root.ends_as_folder:
            levels.found[number].append("")
    levels.run(matches)
    levels.write_to(search)
    search.folders_listed = folders_listed()
    _search_one_by_one(fs, others, search)
    # In the order the patterns were given
    search.paths = {pattern: search.paths[pattern] for pattern in patterns}

    LOGGER.info(
        "%s.search_paths: %d patterns (%d searches by folder levels, %d on their own), "
        "%d folders listed, %d patterns with a result, %d failed",
        type(fs).__name__, len(search.paths), levels.different, len(dict.fromkeys(others)),
        search.folders_listed,
        sum(1 for found in search.paths.values() if found), len(search.errors),
    )
    return search


class EvidenceFS(ABC):
    """Abstract read-only view over an evidence filesystem."""

    @abstractmethod
    def iter_paths(self, glob_pattern: str) -> Iterator[str]:
        """
        Yield normalized paths that match the provided glob pattern.

        A path from the evidence that is part of the pattern is passed
        through ``escape_glob`` first.
        """

    def search_paths(self, patterns: Iterable[str]) -> PathSearch:
        """
        Search for many patterns at once.

        The result holds, for every pattern, the paths that
        ``iter_paths(pattern)`` gives (for their order see ``PathSearch``);
        so it also says which patterns found a path. A caller with many patterns uses this
        in place of one ``iter_paths`` call per pattern: ``PyEwfTskFS`` and
        ``MountedFS`` open and list every folder once for all patterns (#225).

        An error ends only the search of the patterns it concerns; it is
        kept in ``PathSearch.errors`` and not raised.

        This implementation calls ``iter_paths`` once per different pattern.
        """
        search = PathSearch()
        _search_one_by_one(self, patterns, search)
        return search

    @abstractmethod
    def open_for_read(self, path: str) -> BinaryIO:
        """Return a binary file-like object for the specified path."""

    @abstractmethod
    def list_users(self) -> List[str]:
        """Return a list of discovered user profile identifiers."""

    @abstractmethod
    def stat(self, path: str) -> EvidenceFileStat:
        """
        Get file metadata without reading content.

        Args:
            path: Path to file in evidence

        Returns:
            EvidenceFileStat with size, timestamps, and inode

        Raises:
            FileNotFoundError: If path does not exist
        """

    @abstractmethod
    def iter_all_files(self) -> Iterator[str]:
        """
        Yield all file paths in filesystem (full recursive walk).

        Unlike iter_paths(glob), this walks the entire filesystem.
        Used by filesystem_images extractor to find all images.
        Includes cycle detection for NTFS junctions.

        Yields:
            Normalized file paths (directories excluded)
        """

    def iter_all_files_with_stat(self) -> Iterator[tuple[str, EvidenceFileStat]]:
        """
        Yield file paths with stat info (default: iter_all_files + stat).

        Subclasses can override to avoid extra file opens during discovery.
        """
        for path in self.iter_all_files():
            yield path, self.stat(path)

    @abstractmethod
    def open_for_stream(self, path: str, chunk_size: int = 65536) -> Iterator[bytes]:
        """
        Yield file content in chunks without full buffering.

        CRITICAL: Unlike open_for_read() which loads entire file into memory,
        this yields chunks for memory-efficient hash computation.

        Args:
            path: File path in evidence
            chunk_size: Bytes per chunk (default 64KB)

        Yields:
            Chunks of file content

        Raises:
            FileNotFoundError: If path does not exist or is not a file
        """

    def open_listed_for_stream(
        self,
        path: str,
        *,
        metadata_address: Optional[int] = None,
        size: Optional[int] = None,
        chunk_size: int = 65536,
    ) -> Tuple[str, Iterator[bytes]]:
        """
        Read a file of the file list in chunks, and say how it was read.

        The file list gives the metadata address of a file (on NTFS the
        number of its MFT entry). An implementation that can open a file by
        that address does so, because resolving a path reads every folder on
        it (#224); it must first make sure that the entry at the address is
        the listed file, and reads by path when it is not.

        This implementation reads by path.

        Args:
            path: File path in evidence
            metadata_address: Metadata address of the file list row, for the
                partition this file system was opened for; None if the row
                has none or its partition is not known
            size: Size of the file list row in bytes
            chunk_size: Bytes per chunk (default 64KB)

        Returns:
            ``(read_by, chunks)``: ``READ_BY_METADATA_ADDRESS`` or
            ``READ_BY_PATH``, and the chunks of the file content. An error of
            the read by path is raised while the chunks are read, as by
            ``open_for_stream``. An implementation that decompresses a file
            that is stored compressed returns ``ListedChunks``, which says so
            (``listed_stored_as``).
        """
        return READ_BY_PATH, self.open_for_stream(path, chunk_size)

    def stat_listed(
        self,
        path: str,
        *,
        metadata_address: Optional[int] = None,
        size: Optional[int] = None,
    ) -> EvidenceFileStat:
        """
        The metadata of a file of the file list: of the entry that
        ``open_listed_for_stream`` reads for the same row, so that the times
        recorded for a file are those of the file whose content is copied
        (#227).

        This implementation takes the entry of the path (``stat``).

        Args:
            path: File path in evidence
            metadata_address: Metadata address of the file list row, as for
                ``open_listed_for_stream``
            size: Size of the file list row in bytes

        Raises:
            FileNotFoundError: If the file does not exist
        """
        return self.stat(path)

    @property
    def has_fast_stat_walk(self) -> bool:
        """Return True if iter_all_files_with_stat is optimized in this implementation."""
        return False

    def read_file(self, path: str) -> bytes:
        """
        Read entire file content as bytes.

        Convenience wrapper around open_for_read().

        Args:
            path: Path to file in evidence

        Returns:
            Complete file content as bytes
        """
        with self.open_for_read(path) as f:
            return f.read()

    def walk_directory(self, dir_path: str) -> Iterator[str]:
        """
        Walk a specific directory and yield all file paths within it.

        This is more efficient than iter_paths(dir/**/*) when you already
        know the directory exists and just want its contents.

        Default implementation uses iter_paths() with recursive glob.
        Subclasses can override for better performance.

        Args:
            dir_path: Path to directory to walk

        Yields:
            Normalized file paths (files only, not directories)
        """
        # Default fallback - subclasses should override for efficiency
        normalized = dir_path.strip("/")
        pattern = f"{escape_glob(normalized)}/**/*"
        for path in self.iter_paths(pattern):
            yield path


class _TskFolderListing:
    """The entries of one folder of a ``PyEwfTskFS``, read once per search."""

    __slots__ = ("entries", "opened", "complete", "open_error", "read_error", "_lower_names")

    def __init__(self) -> None:
        self._lower_names: Optional[Set[str]] = None
        # (name, name in lower case, short name in lower case, is a folder),
        # in the order of the file system
        self.entries: List[Tuple[str, str, str, bool]] = []
        # False: the folder could not be opened (it is not there)
        self.opened = False
        # False: reading the entries ended early with an IOError or OSError
        self.complete = True
        # An error that is neither of the two, at opening or while reading
        self.open_error: Optional[Exception] = None
        self.read_error: Optional[Exception] = None

    @property
    def error(self) -> Optional[Exception]:
        return self.open_error or self.read_error

    def has_name(self, lower_name: str) -> bool:
        """True if an entry has the name or the short name, compared without case."""
        if self._lower_names is None:
            self._lower_names = {lower for _name, lower, _short, _folder in self.entries}
            self._lower_names.update(short for _name, _lower, short, _folder in self.entries if short)
        return lower_name in self._lower_names


class PyEwfTskFS(EvidenceFS):
    """Evidence filesystem backed by pyewf + pytsk3."""

    def __init__(self, ewf_paths: List[Path], partition_index: int = -1) -> None:
        """
        Initialize PyEwfTskFS to read an E01 image.

        Args:
            ewf_paths: List of E01 segment paths (e.g., [image.E01, image.E02, ...])
            partition_index: Which partition to mount:
                - -1 (default): Auto-detect (use largest NTFS/FAT/ext partition)
                - 0: Try direct filesystem (no partition table)
                - 1+: Specific partition number
        """
        if not ewf_paths:
            raise ValueError("At least one EWF segment must be provided.")
        self.ewf_paths = ewf_paths
        try:
            import pyewf  # type: ignore
            import pytsk3  # type: ignore
        except ModuleNotFoundError as exc:  # pragma: no cover - dependency guard
            raise RuntimeError(
                "PyEwfTskFS requires pyewf and pytsk3 to be installed."
            ) from exc

        self._pyewf = pyewf
        self._pytsk3 = pytsk3
        self._handle = pyewf.handle()
        self._handle.open([str(path) for path in ewf_paths])
        self._img_info = _PyEwfImgInfo(self._handle, pytsk3)

        # Store requested partition index; will be updated by _open_filesystem
        self._partition_index = partition_index

        # Try to open filesystem - handle both direct FS and partitioned disk
        self._fs = self._open_filesystem(partition_index)
        LOGGER.debug("Initialized PyEwfTskFS with %s segments (partition: %s).",
                   len(ewf_paths), self._partition_index)

    def _image_signature_text(self) -> Optional[str]:
        """
        The sentence that names a BitLocker or LUKS signature at the start of
        the image, or None when there is none or the start could not be read
        (detect_volume_encryption at offset 0). Only called when no file
        system could be opened, so it changes nothing of what is opened.
        """
        return _SIGNATURE_IMAGE_TEXT.get(detect_volume_encryption(self._handle, 0))

    def _open_filesystem(self, partition_index: int):
        """
        Open the filesystem, handling both direct filesystems and partitioned disks.

        Returns the pytsk3.FS_Info object for the selected partition.
        """
        # Strategy:
        # 1. If partition_index >= 0, try direct filesystem first
        # 2. If that fails (or partition_index == -1), try partition detection
        # 3. If both fail, raise error

        direct_fs_error = None

        # Try direct filesystem access (no partition table)
        if partition_index >= 0:
            try:
                fs = self._pytsk3.FS_Info(self._img_info)
                # Direct filesystem - use index 0
                self._partition_index = 0
                return fs
            except OSError as exc:
                LOGGER.debug("Direct filesystem access failed: %s", exc)
                direct_fs_error = exc
                if partition_index == 0:
                    # User explicitly requested direct access - don't try partitions.
                    # A volume header at the start of the image takes the place
                    # where a partition table would be: then the signature is
                    # named in place of the hint.
                    cause = self._image_signature_text() or (
                        "The image may contain a partition table. Try auto-detection (partition_index=-1)."
                    )
                    raise RuntimeError(
                        f"Unable to open E01 image as direct filesystem: {exc}\n"
                        f"{cause}"
                    ) from exc

        # Try to open as partitioned disk
        try:
            volume = self._pytsk3.Volume_Info(self._img_info)
        except OSError as volume_exc:
            LOGGER.debug("Partition detection failed: %s", volume_exc)
            # Neither direct FS nor partitioned disk worked
            if direct_fs_error:
                # We tried both - neither worked
                cause = self._image_signature_text() or (
                    "The image may be corrupted or in an unsupported format."
                )
                raise RuntimeError(
                    f"Unable to open E01 image:\n"
                    f"  Direct filesystem: {direct_fs_error}\n"
                    f"  Partition detection: {volume_exc}\n"
                    f"{cause}"
                ) from volume_exc
            else:
                # Only tried partition detection - try direct FS now
                try:
                    fs = self._pytsk3.FS_Info(self._img_info)
                    self._partition_index = 0
                    return fs
                except OSError as fs_exc:
                    signature_text = self._image_signature_text()
                    cause = (
                        f"\n{signature_text}" if signature_text
                        else " It may be corrupted or in an unsupported format."
                    )
                    raise RuntimeError(
                        f"Unable to open E01 image: {fs_exc}\n"
                        "The image is neither a direct filesystem nor a partitioned disk."
                        f"{cause}"
                    ) from fs_exc

        # Find partitions
        partitions = []
        for part in volume:
            # Skip metadata partitions and unallocated space
            if part.flags == self._pytsk3.TSK_VS_PART_FLAG_ALLOC:
                partitions.append(part)
                LOGGER.debug(
                    "Found partition %d: offset=%d, length=%d, desc=%s",
                    part.addr, part.start * volume.info.block_size,
                    part.len * volume.info.block_size, part.desc.decode('utf-8', 'ignore')
                )

        if not partitions:
            raise RuntimeError(
                "No valid partitions found in the E01 image. "
                "The image may be corrupted or unformatted."
            )

        # Select partition
        if partition_index == -1:
            # Auto-select: prefer largest NTFS/FAT/ext partition
            selected = self._auto_select_partition(partitions, volume)
        elif 0 < partition_index <= len(partitions):
            selected = partitions[partition_index - 1]
        else:
            raise ValueError(
                f"Partition index {partition_index} out of range. "
                f"Found {len(partitions)} partition(s)."
            )

        # Store the selected partition index for workers to reuse
        # This is the 1-based index into the partitions list
        self._partition_index = partitions.index(selected) + 1

        # Open filesystem at partition offset
        offset = selected.start * volume.info.block_size
        LOGGER.debug(
            "Opening partition %d at offset %d (desc: %s)",
            selected.addr, offset, selected.desc.decode('utf-8', 'ignore')
        )

        try:
            return self._pytsk3.FS_Info(self._img_info, offset=offset)
        except OSError as exc:
            cause = _SIGNATURE_PARTITION_TEXT.get(
                detect_volume_encryption(self._handle, offset),
                "The partition may be encrypted, corrupted, or in an unsupported format.",
            )
            raise RuntimeError(
                f"Unable to open filesystem on partition {selected.addr} "
                f"at offset {offset}: {exc}\n"
                f"{cause}"
            ) from exc

    @property
    def partition_index(self) -> int:
        """
        Return the partition index that was used to open this filesystem.

        This value can be passed to new PyEwfTskFS instances (e.g., worker threads)
        to avoid re-running partition auto-detection.

        Returns:
            0 for direct filesystem, 1+ for partitioned disks, -1 if unknown
        """
        return getattr(self, "_partition_index", -1)

    @property
    def has_fast_stat_walk(self) -> bool:
        """PyEwfTskFS can yield stats during walk without extra file opens."""
        return True

    @property
    def source_path(self) -> Path:
        """
        Return first E01 segment path for manifest/logging.

        Used by forensic logging to record source evidence file in manifests.
        Week 0 infrastructure requirement for.
        """
        return self.ewf_paths[0]

    @property
    def fs_type(self) -> str:
        """
        Return filesystem type (ntfs, ext4, apfs, fat32).

        Maps pytsk3 filesystem type constants to friendly names.
        Week 0 infrastructure requirement for.

        Returns:
            Filesystem type string or "unknown" if not detectable
        """
        if self._fs is None:
            return "unknown"

        try:
            fs_type_id = self._fs.info.ftype
            # Map common pytsk3 FS_TYPE constants to friendly names
            # See: https://github.com/py4n6/pytsk/blob/master/pytsk3/tsk3.h
            type_map = {
                0x01: "ntfs",       # TSK_FS_TYPE_NTFS
                0x02: "fat12",      # TSK_FS_TYPE_FAT12
                0x03: "fat16",      # TSK_FS_TYPE_FAT16
                0x04: "fat32",      # TSK_FS_TYPE_FAT32
                0x08: "ext",        # TSK_FS_TYPE_EXT (covers ext2/3/4)
                0x10: "hfs",        # TSK_FS_TYPE_HFS
                0x20: "iso9660",    # TSK_FS_TYPE_ISO9660
                0x40: "yaffs2",     # TSK_FS_TYPE_YAFFS2
            }
            fs_name = type_map.get(fs_type_id, f"unknown_0x{fs_type_id:02x}")
            LOGGER.debug("Detected filesystem type: %s (pytsk3 type_id=0x%02x)", fs_name, fs_type_id)
            return fs_name
        except Exception as e:
            LOGGER.warning("Failed to detect filesystem type: %s", e)
            return "unknown"

    def _auto_select_partition(self, partitions, volume):
        """
        Auto-select the most likely Windows system partition.

        Strategy:
        1. Probe each partition to determine actual filesystem type
        2. Among NTFS partitions, prefer ones with a Windows folder (OS partition)
        3. If no Windows folder found, prefer largest NTFS
        4. Then largest FAT
        5. Fallback to largest partition

        When partition descriptions don't indicate filesystem type (e.g., "Basic data partition"),
        probes the actual filesystem to determine type.
        """
        ntfs_parts = []
        fat_parts = []
        other_parts = []

        for part in partitions:
            desc = part.desc.decode('utf-8', 'ignore').lower()
            size = part.len * volume.info.block_size
            offset = part.start * volume.info.block_size

            # First check description for filesystem type hints
            if 'ntfs' in desc or '0x07' in desc:  # NTFS or HPFS/exFAT
                ntfs_parts.append((size, part, offset))
                LOGGER.debug("Partition %d: NTFS (from description)", part.addr)
            elif 'fat' in desc or '0x0b' in desc or '0x0c' in desc:
                fat_parts.append((size, part, offset))
                LOGGER.debug("Partition %d: FAT (from description)", part.addr)
            elif 'basic data' in desc or 'primary' in desc:
                # Generic description - probe actual filesystem type
                try:
                    fs = self._pytsk3.FS_Info(self._img_info, offset=offset)
                    fs_type = fs.info.ftype
                    # TSK_FS_TYPE_NTFS = 0x01, TSK_FS_TYPE_FAT variants = 0x02-0x04
                    if fs_type == 0x01:  # NTFS
                        ntfs_parts.append((size, part, offset))
                        LOGGER.debug("Partition %d: NTFS (probed at offset %d)", part.addr, offset)
                    elif fs_type in (0x02, 0x03, 0x04):  # FAT12/16/32
                        fat_parts.append((size, part, offset))
                        LOGGER.debug("Partition %d: FAT (probed at offset %d)", part.addr, offset)
                    else:
                        other_parts.append((size, part, offset))
                        LOGGER.debug("Partition %d: Other fs_type=0x%02x (probed)", part.addr, fs_type)
                except Exception as e:
                    # Can't probe - add to other
                    other_parts.append((size, part, offset))
                    LOGGER.debug("Partition %d: Failed to probe filesystem: %s", part.addr, e)
            else:
                other_parts.append((size, part, offset))

        # Among NTFS partitions, prefer ones with Windows folder (OS partition)
        if ntfs_parts:
            LOGGER.info("Checking %d NTFS partitions for Windows folder...", len(ntfs_parts))
            windows_parts = []
            for size, part, offset in ntfs_parts:
                try:
                    LOGGER.debug("Checking partition %d at offset %d for Windows folder", part.addr, offset)
                    fs = self._pytsk3.FS_Info(self._img_info, offset=offset)
                    root_dir = fs.open_dir("/")
                    has_windows = False
                    has_users = False
                    entry_count = 0
                    for entry in root_dir:
                        entry_count += 1
                        # Safety limit - don't iterate too many entries
                        if entry_count > 200:
                            LOGGER.debug("Partition %d: Stopping after 200 entries", part.addr)
                            break
                        name = entry.info.name.name
                        if isinstance(name, bytes):
                            name = name.decode('utf-8', 'ignore')
                        name_lower = name.lower()
                        if name_lower == 'windows':
                            has_windows = True
                        elif name_lower == 'users':
                            has_users = True
                        if has_windows and has_users:
                            break

                    if has_windows:
                        windows_parts.append((size, part, offset, has_users))
                        LOGGER.info("Partition %d: Has Windows folder (Users=%s)", part.addr, has_users)
                    else:
                        LOGGER.debug("Partition %d: No Windows folder found (%d entries checked)", part.addr, entry_count)
                except Exception as e:
                    LOGGER.warning("Partition %d: Failed to check for Windows folder: %s", part.addr, e)

            # Prefer partition with both Windows and Users folders
            windows_with_users = [(s, p, o) for s, p, o, u in windows_parts if u]
            if windows_with_users:
                # Pick largest Windows+Users partition
                windows_with_users.sort(reverse=True, key=lambda x: x[0])
                selected = windows_with_users[0][1]
                LOGGER.info("Auto-selected Windows OS partition with Users (addr=%d, size=%.2f GB)",
                           selected.addr, windows_with_users[0][0] / 1024 / 1024 / 1024)
                return selected

            # Otherwise pick any partition with Windows folder
            if windows_parts:
                windows_parts_sorted = sorted(windows_parts, reverse=True, key=lambda x: x[0])
                selected = windows_parts_sorted[0][1]
                LOGGER.info("Auto-selected Windows OS partition (addr=%d, size=%.2f GB)",
                           selected.addr, windows_parts_sorted[0][0] / 1024 / 1024 / 1024)
                return selected

            # No Windows folder found - pick largest NTFS
            ntfs_parts.sort(reverse=True, key=lambda x: x[0])
            selected = ntfs_parts[0][1]
            LOGGER.info("Auto-selected largest NTFS partition (addr=%d, size=%.2f GB)",
                       selected.addr, ntfs_parts[0][0] / 1024 / 1024 / 1024)
            return selected

        # Then largest FAT
        if fat_parts:
            fat_parts.sort(reverse=True, key=lambda x: x[0])
            selected = fat_parts[0][1]
            LOGGER.info("Auto-selected largest FAT partition (addr=%d, size=%.2f GB)",
                       selected.addr, fat_parts[0][0] / 1024 / 1024 / 1024)
            return selected

        # Fallback: largest partition
        all_parts = [(p.len * volume.info.block_size, p) for p in partitions]
        all_parts.sort(reverse=True, key=lambda x: x[0])
        selected = all_parts[0][1]
        LOGGER.info("Auto-selected largest partition (unknown type, addr=%d, size=%.2f GB)",
                   selected.addr, all_parts[0][0] / 1024 / 1024 / 1024)
        return selected

    def iter_paths(self, glob_pattern: str) -> Iterator[str]:
        """
        Yield paths matching glob pattern.

        OPTIMIZATION (Bug Fix #14): For patterns with wildcards in middle segments
        (like "Users/*/AppData/Local/Chrome/*/History"), use targeted traversal
        instead of walking entire filesystem. This reduces search time from
        45+ minutes to seconds on large images (1M+ files).
        """
        LOGGER.debug("PyEwfTskFS.iter_paths(%s)", glob_pattern)
        match_count = 0
        walk_count = 0

        # OPTIMIZATION: Try targeted traversal for patterns like "Users/*/AppData/..."
        # This avoids walking all 1M+ files on large Windows 11 images
        if self._can_use_targeted_search(glob_pattern):
            LOGGER.debug("Using targeted search for pattern: %s", glob_pattern)
            for path in self._targeted_glob(glob_pattern):
                match_count += 1
                walk_count += 1  # Count for consistency
                yield path
            LOGGER.info("PyEwfTskFS.iter_paths(%s) targeted search: matched %d paths",
                       glob_pattern, match_count)
            return

        # FALLBACK: Full filesystem walk (slow but comprehensive)
        LOGGER.debug("Using full walk for pattern: %s", glob_pattern)
        from pathlib import PurePosixPath

        for path in self._walk("/"):
            walk_count += 1
            normalized = path.lstrip("/")

            # Use pathlib's match for ** recursive patterns, fnmatch for simple patterns
            try:
                if '**' in glob_pattern:
                    # pathlib.Path.match() supports ** for recursive matching
                    # Use case-insensitive matching for Windows compatibility
                    if PurePosixPath(normalized.lower()).match(glob_pattern.lower()):
                        match_count += 1
                        yield normalized
                else:
                    # Simple pattern - use fnmatch
                    # Use case-insensitive matching
                    if fnmatch.fnmatch(normalized.lower(), glob_pattern.lower()):
                        match_count += 1
                        yield normalized
            except Exception as e:
                LOGGER.debug("Error matching path %s against pattern %s: %s", normalized, glob_pattern, e)
                continue

        LOGGER.debug("PyEwfTskFS.iter_paths(%s) walked %d paths, matched %d",
                    glob_pattern, walk_count, match_count)

    def search_paths(self, patterns: Iterable[str]) -> PathSearch:
        """
        Search for many patterns at once (see ``EvidenceFS.search_paths``).

        The patterns that ``iter_paths`` searches level by level (a ``/`` and
        no ``**``) are grouped by their levels. Every folder is opened and
        listed once, for all patterns that go through it, and a level that is
        not there ends all patterns below it. Patterns that differ only in a
        leading or a doubled ``/`` are one search. A folder is opened by its
        path, as ``iter_paths`` opens it. A folder counts once per spelling
        of its path: patterns that write a level in different case can list
        it once each.

        A level without a wildcard is opened by its name, as ``iter_paths``
        does, unless the listing of its folder shows that no such name is
        there (no name of it fits, also not in another case or as a short
        name). A name with ``:`` and a name in a listing that could not be
        read completely are always opened.

        Any other pattern is searched on its own with ``iter_paths``.
        """
        listings: Dict[str, _TskFolderListing] = {}
        return _search_by_levels(
            self,
            patterns,
            lambda level, folder, want_any, want_folders: self._level_matches(
                level, folder, want_any, want_folders, listings
            ),
            folders_only_at_slash=True,
            # A pattern without a level (only "/") names the root
            root_is_a_path=True,
            folders_listed=lambda: sum(1 for listing in listings.values() if listing.opened),
        )

    def _folder_listing(
        self, folder: str, listings: Dict[str, "_TskFolderListing"],
    ) -> "_TskFolderListing":
        """
        The listing of a folder, read once per search.

        ``IOError`` and ``OSError`` mean, as in ``iter_paths``, that the
        folder is not there (it could not be opened) or that the listing ends
        early. Any other error is kept in the listing.
        """
        listing = listings.get(folder)
        if listing is not None:
            return listing
        listing = listings[folder] = _TskFolderListing()
        dir_type = self._pytsk3.TSK_FS_META_TYPE_DIR
        try:
            directory = self._fs.open_dir(path="/" + folder if folder else "/")
        except (IOError, OSError) as error:
            LOGGER.debug("Cannot open directory %s: %s", folder, error)
            return listing
        except Exception as error:
            listing.open_error = error
            return listing
        listing.opened = True
        try:
            for entry in directory:
                name_info = entry.info.name
                name = getattr(name_info, "name", b"").decode("utf-8", "ignore")
                short_name = getattr(name_info, "shrt_name", None) or b""
                meta = entry.info.meta
                listing.entries.append((
                    name,
                    name.lower(),
                    short_name.decode("utf-8", "ignore").lower() if isinstance(short_name, bytes) else "",
                    bool(meta and meta.type == dir_type),
                ))
        except (IOError, OSError) as error:
            LOGGER.debug("Listing of directory %s ended early: %s", folder, error)
            listing.complete = False
        except Exception as error:
            listing.read_error = error
        return listing

    def _level_matches(
        self,
        level: _PatternLevel,
        folder: str,
        want_any: bool,
        want_folders: bool,
        listings: Dict[str, "_TskFolderListing"],
    ) -> Tuple[_Matches, _Matches]:
        """
        The entries of ``folder`` that one level of a pattern matches, as
        ``_targeted_glob`` finds them: all of them (the level is the last of
        a pattern) and those that are folders (the pattern goes on, or ends
        with ``/``). See ``_LevelSearch.run`` for the two answers.

        A level with a wildcard reads the listing for both answers, so an
        error of the listing ends both. A level that names one entry looks
        it up once for each answer, as ``_targeted_glob`` does for a pattern
        that ends at the level and for one that goes on; an error of one
        lookup does not end the patterns of the other.
        """
        listing = self._folder_listing(folder, listings)

        if level.name is None:
            if listing.error is not None:
                raise listing.error
            any_paths: List[str] = []
            folder_paths: List[str] = []
            wildcard = level.text.lower()
            for name, lower, _short, is_folder in listing.entries:
                if name in {".", ".."} or not name:
                    continue
                if fnmatch.fnmatch(lower, wildcard):
                    path = f"{folder}/{name}" if folder else name
                    any_paths.append(path)
                    if is_folder:
                        folder_paths.append(path)
            return any_paths, folder_paths

        def lookup(as_folder: bool) -> _Matches:
            try:
                path = self._named_entry(level.name, folder, listing, listings, as_folder=as_folder)
            except Exception as error:
                return error
            return [] if path is None else [path]

        return (
            lookup(False) if want_any else [],
            lookup(True) if want_folders else [],
        )

    def _named_entry(
        self,
        name: str,
        folder: str,
        listing: "_TskFolderListing",
        listings: Dict[str, "_TskFolderListing"],
        *,
        as_folder: bool,
    ) -> Optional[str]:
        """
        The path of the entry ``name`` of ``folder``, or None if there is
        none; with ``as_folder`` only a folder counts.

        The steps are those of ``_targeted_glob``: the name is opened as
        written, and if that fails, the first name of the listing that
        differs only in case is taken. The listing of the folder, which is
        read once, saves the steps for a name that is not there: if no name
        of it fits, nothing is opened. Most levels of the patterns of a
        browser are of that kind.
        """
        written_path = f"{folder}/{name}" if folder else name
        lower_name = name.lower()

        if (
            listing.opened
            and listing.complete
            and listing.error is None
            and name not in {".", ".."}
            and ":" not in name
            and not listing.has_name(lower_name)
        ):
            return None

        # 1. The name as written. A folder that opens is listed here, once:
        # the levels below it use this listing
        if not as_folder:
            try:
                self._fs.open(path="/" + written_path)
                return written_path
            except (IOError, OSError):
                pass
        opened = self._folder_listing(written_path, listings)
        if opened.open_error is not None:
            raise opened.open_error
        if opened.opened:
            return written_path

        # 2. The first name of the listing that differs only in case. An
        # error while the listing was read counts only if no entry read
        # before it has the name
        if listing.open_error is not None:
            raise listing.open_error
        for entry_name, lower, _short, is_folder in listing.entries:
            if lower == lower_name:
                if as_folder and not is_folder:
                    return None
                return f"{folder}/{entry_name}" if folder else entry_name
        if listing.read_error is not None:
            raise listing.read_error
        return None

    def _can_use_targeted_search(self, pattern: str) -> bool:
        """
        Check if pattern can use targeted search optimization.

        Patterns like:
        - "Users/*/AppData/Local/Chrome/*/History" → YES (wildcard in Users)
        - "%USERPROFILE%/AppData/..." → YES (will be expanded first)
        - "**/*.txt" → NO (needs full walk)
        - "*.log" → NO (root level search)
        """
        # Must have wildcards but NOT ** (recursive)
        if '**' in pattern:
            return False

        # Must have at least one directory separator
        if '/' not in pattern:
            return False

        # If we have wildcards (*, ?, [), we can use targeted search
        # If we have no wildcards (exact path), we can ALSO use targeted search (it's just a direct lookup)
        return True

    def _targeted_glob(self, pattern: str) -> Iterator[str]:
        """
        Targeted glob implementation for patterns with wildcards in middle segments.

        Example: "Users/*/AppData/Local/Chrome/*/History"
        1. Split into segments: ["Users", "*", "AppData", "Local", "Chrome", "*", "History"]
        2. Expand first wildcard: ["Users/john", "Users/admin", ...]
        3. For each expansion, navigate directly and expand next wildcard
        4. Yield final matches

        This avoids walking 1M+ files by navigating directly to target directories.
        """
        parts = pattern.split('/')
        LOGGER.info("Starting targeted glob for pattern: %s (segments: %d)", pattern, len(parts))

        # Start with root
        current_paths = [""]

        for i, part in enumerate(parts):
            if not part:  # Skip empty segments
                continue

            is_last_part = (i == len(parts) - 1)
            next_paths = []

            # A level whose wildcard characters are all escaped (a folder
            # name from the evidence, see escape_glob) names one folder: it
            # is looked up by its name like a level without wildcards
            literal_name = _unescape_glob_level(part)
            is_wildcard = literal_name is None
            if not is_wildcard:
                part = literal_name

            for base_path in current_paths:
                if is_wildcard:
                    # Expand wildcard at current level
                    try:
                        dir_path = "/" + base_path if base_path else "/"
                        LOGGER.debug("Expanding wildcard '%s' in directory: %s", part, dir_path)
                        directory = self._fs.open_dir(path=dir_path)

                        for entry in directory:
                            name = getattr(entry.info.name, "name", b"").decode("utf-8", "ignore")
                            if name in {".", ".."} or not name:
                                continue

                            # Check if name matches pattern (simple * wildcard)
                            # Use case-insensitive matching
                            if fnmatch.fnmatch(name.lower(), part.lower()):
                                new_path = f"{base_path}/{name}" if base_path else name

                                # If this is the last part, yield both files and directories
                                if is_last_part:
                                    next_paths.append(new_path)
                                else:
                                    # Not last part - only keep directories for further traversal
                                    if entry.info.meta and entry.info.meta.type == self._pytsk3.TSK_FS_META_TYPE_DIR:
                                        next_paths.append(new_path)
                    except (IOError, OSError) as e:
                        LOGGER.debug("Cannot open directory %s: %s", base_path, e)
                        continue
                else:
                    # Fixed segment - try exact match first (fast), then case-insensitive scan (slow)
                    exact_path = f"{base_path}/{part}" if base_path else part
                    test_path = "/" + exact_path
                    found = False

                    # 1. Try exact match
                    try:
                        if not is_last_part:
                            # Must be directory
                            self._fs.open_dir(path=test_path)
                            next_paths.append(exact_path)
                            found = True
                        else:
                            # Can be file or directory
                            try:
                                self._fs.open(path=test_path)
                                next_paths.append(exact_path)
                                found = True
                            except (IOError, OSError):
                                self._fs.open_dir(path=test_path)
                                next_paths.append(exact_path)
                                found = True
                    except (IOError, OSError):
                        pass

                    if found:
                        continue

                    # 2. Fallback to directory listing (case-insensitive)
                    try:
                        dir_path = "/" + base_path if base_path else "/"
                        directory = self._fs.open_dir(path=dir_path)

                        for entry in directory:
                            name = getattr(entry.info.name, "name", b"").decode("utf-8", "ignore")
                            if name.lower() == part.lower():
                                new_path = f"{base_path}/{name}" if base_path else name
                                if is_last_part:
                                    next_paths.append(new_path)
                                else:
                                    if entry.info.meta and entry.info.meta.type == self._pytsk3.TSK_FS_META_TYPE_DIR:
                                        next_paths.append(new_path)
                                break # Found it, stop scanning this dir
                    except (IOError, OSError):
                        continue

            current_paths = next_paths

            if not current_paths:
                # No matches at this level, stop
                break

        # Yield final paths
        LOGGER.info("Targeted glob complete: found %d matches for pattern %s", len(current_paths), pattern)
        for path in current_paths:
            yield path

    def open_for_read(self, path: str) -> BinaryIO:
        """
        The content of a file, read into memory.

        A path whose last part is ``name:stream`` on NTFS gives the content
        of that named stream, see ``_path_stream``. A file that Windows
        stores compressed (WOF) is decompressed, as by
        ``open_listed_for_stream`` (#237).

        Raises:
            core.wof.WofError: a WOF file whose content cannot be read. The
                zeros of its default data are never given in its place.
        """
        normalized = self._normalize(path)
        file_object = self._fs.open(path=normalized)
        meta = getattr(file_object, "info", None)
        size = getattr(meta.meta, "size", None) if meta and meta.meta else None
        if size is None:
            raise FileNotFoundError(f"Unable to determine size for {path}")
        stream = self._path_stream(file_object, path)
        if stream is not None:
            if stream.size == 0:
                return io.BytesIO(b"")
            return io.BytesIO(file_object.read_random(0, stream.size, stream.type, stream.id))
        wof = self._wof_stream(file_object)
        if wof is not None:
            return io.BytesIO(b"".join(self._wof_entry_chunks(file_object, wof, size)))
        if size == 0:
            return io.BytesIO(b"")
        data = file_object.read_random(0, size)
        return io.BytesIO(data)

    def list_users(self) -> List[str]:
        users: List[str] = []
        try:
            directory = self._fs.open_dir(path="/Users")
        except IOError:
            return users
        for entry in directory:
            name = getattr(entry.info.name, "name", b"").decode("utf-8", "ignore")
            if name in {".", "..", "Public", "Default", "Default User"}:
                continue
            if entry.info.meta and entry.info.meta.type == self._pytsk3.TSK_FS_META_TYPE_DIR:
                users.append(name)
        return sorted(users)

    def stat(self, path: str) -> EvidenceFileStat:
        """
        Get file metadata from pytsk3.

        Maps TSK metadata fields to EvidenceFileStat:
            - size_bytes: meta.size
            - mtime_epoch: meta.mtime (modification time)
            - atime_epoch: meta.atime (access time)
            - ctime_epoch: meta.ctime (metadata change time, NOT creation on Unix)
            - crtime_epoch: meta.crtime (creation time - NTFS $SI, ext4 crtime)
            - inode: meta.addr (MFT entry number / inode)

        For a path whose last part is ``name:stream`` on NTFS, the size is
        that of the named stream (``_path_stream``); the times and the
        address are those of the entry, which a stream has no own.
        """
        normalized = self._normalize(path)
        try:
            file_obj = self._fs.open(path=normalized)
            meta = file_obj.info.meta
            if meta is None:
                raise FileNotFoundError(f"No metadata for {path}")
            return self._entry_stat(meta, self._path_stream(file_obj, path))
        except IOError as e:
            raise FileNotFoundError(f"Cannot stat {path}: {e}") from e

    def _entry_stat(self, meta: Any, stream: Optional[_NamedStream]) -> EvidenceFileStat:
        """The metadata of an opened entry; the size is that of ``stream``
        where the path or the row is of a named stream."""
        size = stream.size if stream is not None else meta.size
        return EvidenceFileStat(
            size_bytes=size if size else 0,
            mtime_epoch=float(meta.mtime) if meta.mtime else None,
            atime_epoch=float(meta.atime) if meta.atime else None,
            ctime_epoch=float(meta.ctime) if meta.ctime else None,
            crtime_epoch=float(meta.crtime) if meta.crtime else None,
            inode=meta.addr if meta.addr else None,
            is_file=(meta.type == self._pytsk3.TSK_FS_META_TYPE_REG),
            is_dir=(meta.type == self._pytsk3.TSK_FS_META_TYPE_DIR),
        )

    def stat_listed(
        self,
        path: str,
        *,
        metadata_address: Optional[int] = None,
        size: Optional[int] = None,
    ) -> EvidenceFileStat:
        """
        The metadata of a file of the file list: of the entry at the
        metadata address of its row where that entry is proven to be the
        listed file (the checks of ``open_listed_for_stream``), else of the
        entry of the path (``stat``).

        Two names of one folder that differ only in case are one entry for a
        path (The Sleuth Kit resolves it without regard to case): ``stat``
        gives the times of one of the two files for both, also for the one
        whose content was read by its address.
        """
        opened = self._open_listed_entry(path, metadata_address, size)
        if opened is None:
            return self.stat(path)
        file_obj, stream = opened
        return self._entry_stat(file_obj.info.meta, stream)

    def iter_all_files(self) -> Iterator[str]:
        """
        Yield all file paths in filesystem (full recursive walk).

        Filters to files only (excludes directories).
        Uses _walk() internally which includes cycle detection.

        Note: Progress is logged every 10,000 paths to help diagnose slow walks.
        """
        yielded_count = 0
        for path, meta in self._walk_entries("/"):
            if meta and meta.type == self._pytsk3.TSK_FS_META_TYPE_REG:
                yielded_count += 1
                if yielded_count % 10000 == 0:
                    LOGGER.debug("iter_all_files progress: %d files found", yielded_count)
                yield path.lstrip("/")

    def iter_all_files_with_stat(self) -> Iterator[tuple[str, EvidenceFileStat]]:
        """
        Yield all file paths with stat info using directory metadata.

        Avoids per-file open calls by reusing metadata from directory entries.
        """
        yielded_count = 0
        for path, meta in self._walk_entries("/"):
            if not meta or meta.type != self._pytsk3.TSK_FS_META_TYPE_REG:
                continue

            yielded_count += 1
            if yielded_count % 10000 == 0:
                LOGGER.debug("iter_all_files_with_stat progress: %d files found", yielded_count)

            yield path.lstrip("/"), EvidenceFileStat(
                size_bytes=meta.size if meta.size else 0,
                mtime_epoch=float(meta.mtime) if meta.mtime else None,
                atime_epoch=float(meta.atime) if meta.atime else None,
                ctime_epoch=float(meta.ctime) if meta.ctime else None,
                crtime_epoch=float(meta.crtime) if meta.crtime else None,
                inode=meta.addr if meta.addr else None,
                is_file=True,
                is_dir=False,
            )

    def open_for_stream(self, path: str, chunk_size: int = 65536) -> Iterator[bytes]:
        """
        Yield file content in chunks (memory-efficient).

        Unlike open_for_read() which loads entire file into memory,
        this reads and yields in chunks for streaming hash computation.

        A path whose last part is ``name:stream`` on NTFS gives the content
        of that named stream, see ``_path_stream``. A file that Windows
        stores compressed (WOF) is decompressed (#237); its chunks have the
        size of the chunks of the compression, not ``chunk_size``.

        Returns:
            ``ListedChunks``, which say how the file was stored
            (``listed_stored_as``). Nothing is read before the first chunk,
            so an error (also ``core.wof.WofError`` for a WOF file whose
            content cannot be read) is raised while the chunks are read.
        """
        return ListedChunks(
            lambda listed: self._listed_path_chunks(listed, path, chunk_size)
        )

    def _open_path_entry(self, path: str) -> Tuple[Any, Optional[_NamedStream], int]:
        """
        The entry of a path, the named stream the path asks for (None for
        the default data, see ``_path_stream``) and the size of what is read.
        """
        normalized = self._normalize(path)
        try:
            file_obj = self._fs.open(path=normalized)
        except IOError as e:
            raise FileNotFoundError(f"Cannot open {path}: {e}") from e

        meta = file_obj.info.meta
        if meta is None or meta.size is None:
            raise FileNotFoundError(f"Unable to determine size for {path}")
        stream = self._path_stream(file_obj, path)
        if stream is not None:
            return file_obj, stream, stream.size
        return file_obj, None, meta.size

    @staticmethod
    def _stream_entry(
        file_obj: Any, size: int, chunk_size: int, stream: Optional[_NamedStream] = None,
    ) -> Iterator[bytes]:
        """Yield the content of an opened file in chunks: its default data,
        or the named stream ``stream``."""
        offset = 0
        while offset < size:
            read_size = min(chunk_size, size - offset)
            if stream is None:
                chunk = file_obj.read_random(offset, read_size)
            else:
                chunk = file_obj.read_random(offset, read_size, stream.type, stream.id)
            if not chunk:
                break
            yield chunk
            offset += len(chunk)

    def _path_stream(self, file_obj: Any, path: str) -> Optional[_NamedStream]:
        """
        The named stream that a path asks for, or None where it asks for the
        default data of the entry (#227).

        The file list has a row of its own for an alternate data stream of an
        NTFS file, with the path ``name:stream`` (``pic.jpg:Zone.Identifier``).
        For such a path The Sleuth Kit opens the entry of ``name``; it cuts
        the last part of the path at its first colon. Read without the
        attribute, that entry gives the default data: the content of the
        file itself, under the path of the stream. So every read by path
        asks here which attribute the path means.

        - Not NTFS, or no colon in the last part: the default data.
        - The last part is one of the ``$FILE_NAME`` names of the entry (a
          name that has a colon itself, as a POSIX name can): the default
          data.
        - Otherwise the ``$DATA`` attribute named by what follows the first
          colon, see ``_find_data_stream``.

        Raises:
            FileNotFoundError: the path names a stream that the entry does
                not have. The default data is never given in its place.
        """
        name = self._normalize(path).rsplit("/", 1)[-1]
        if ":" not in name or not self._is_ntfs():
            return None
        if name in self._ntfs_entry_names(file_obj):
            return None
        stream_name = name.split(":", 1)[1]
        stream = self._find_data_stream(file_obj, stream_name)
        if stream is None:
            raise FileNotFoundError(
                f"Cannot open {path}: the file has no data stream named {stream_name!r}"
            )
        return stream

    @staticmethod
    def _find_data_stream(
        file_obj: Any, stream_name: str, exact_only: bool = False,
    ) -> Optional[_NamedStream]:
        """
        The ``$DATA`` attribute of an entry with the name ``stream_name``,
        or None.

        The name as it is written wins. NTFS compares the names of
        attributes without regard to case, as The Sleuth Kit does when it
        resolves a path, so without ``exact_only`` a name that differs only
        in case is taken too, if exactly one attribute has it.
        """
        if not stream_name:
            return None
        exact: List[_NamedStream] = []
        other_case: List[_NamedStream] = []
        for attribute in file_obj:
            info = attribute.info
            if int(info.type) != _NTFS_ATTRIBUTE_DATA:
                continue
            name = _attribute_name(info)
            if not name:
                continue
            stream = _NamedStream(int(info.type), int(info.id), int(info.size))
            if name == stream_name:
                exact.append(stream)
            elif name.lower() == stream_name.lower():
                other_case.append(stream)
        if len(exact) == 1:
            return exact[0]
        if not exact and not exact_only and len(other_case) == 1:
            return other_case[0]
        return None

    def open_listed_for_stream(
        self,
        path: str,
        *,
        metadata_address: Optional[int] = None,
        size: Optional[int] = None,
        chunk_size: int = 65536,
    ) -> Tuple[str, Iterator[bytes]]:
        """
        Read a file of the file list in chunks, by its metadata address
        where the entry at that address is proven to be the listed file.

        ``open_for_stream`` resolves the path, and for that The Sleuth Kit
        reads every folder on it in full and keeps nothing between two
        calls. A file below a folder with tens of thousands of entries
        (``Windows/WinSxS``) then takes seconds to open (#224). The entry of
        a metadata address is opened without reading a folder.

        The address is used only if all of these hold; otherwise the file is
        read by its path, as ``open_for_stream`` reads it:

        - the address is an integer above 0 (0 is ``$MFT`` on NTFS, #119);
        - the file system is NTFS (another file system keeps no name in the
          entry, so the last check is not possible there);
        - the entry is a regular file and allocated;
        - one of the names in its ``$FILE_NAME`` attributes is the file name
          of ``path``, and the size of the entry is ``size``, the size of
          the file list row;
        - or, for a row of an alternate data stream (``name:stream``, #227):
          ``name`` is one of those names, and the entry has exactly one
          ``$DATA`` attribute named ``stream``, written the same way, whose
          size is ``size``. That stream is read, by the address or by the
          path (``_path_stream``); the content of the file itself is never
          given for it.

        Where the path names exactly one file, both ways read the same data
        of the same entry, so the content is the same. They differ
        where two names of one folder differ only in case (a folder that is
        case sensitive, as WSL makes them) or a name is in a folder twice:
        The Sleuth Kit resolves a path without regard to case and takes the
        first entry, so the read by path gives both rows the content of one
        file; the read by address gives each row the content of its own
        entry.

        An error while the entry is opened or checked leads to the read by
        path too; the first such error of this file system is logged as a
        warning, the others at debug level.

        A file that Windows stores compressed through WOF (#228) has an
        empty default data stream, which reads as zeros; its content is in
        the stream ``WofCompressedData``. On NTFS, both ways (and since #237
        every other read of this class) read such a file from that stream and
        decompress it (``core.wof``), and the chunks say so
        (``ListedChunks.stored_as``). A WOF file whose content cannot be
        read raises ``core.wof.WofError`` while the chunks are read: before
        the first chunk for a fault of the reparse point or a missing stream,
        after the chunks before it for a fault of a chunk.

        Returns:
            ``(read_by, chunks)``, see ``EvidenceFS.open_listed_for_stream``;
            the chunks are ``ListedChunks``.
        """
        opened = self._open_listed_entry(path, metadata_address, size)
        if opened is None:
            return READ_BY_PATH, self.open_for_stream(path, chunk_size)
        file_obj, stream = opened
        return READ_BY_METADATA_ADDRESS, ListedChunks(
            lambda listed: self._listed_entry_chunks(listed, file_obj, size, chunk_size, stream)
        )

    def _listed_path_chunks(
        self, listed: ListedChunks, path: str, chunk_size: int,
    ) -> Iterator[bytes]:
        """The chunks of a file read by its path."""
        file_obj, stream, size = self._open_path_entry(path)
        yield from self._listed_entry_chunks(listed, file_obj, size, chunk_size, stream)

    def _listed_entry_chunks(
        self,
        listed: ListedChunks,
        file_obj: Any,
        size: int,
        chunk_size: int,
        stream: Optional[_NamedStream] = None,
    ) -> Iterator[bytes]:
        """The content of an opened entry: the named stream ``stream`` as it
        is stored; without one, decompressed for a WOF file and the default
        data otherwise."""
        if stream is not None:
            yield from self._stream_entry(file_obj, size, chunk_size, stream)
            return
        wof = self._wof_stream(file_obj)
        if wof is None:
            yield from self._stream_entry(file_obj, size, chunk_size)
            return
        listed.stored_as = wof[0].stored_as
        yield from self._wof_entry_chunks(file_obj, wof, size)

    @staticmethod
    def _wof_entry_chunks(file_obj: Any, wof: Tuple[Any, Any], size: int) -> Iterator[bytes]:
        """The decompressed content of an opened entry that WOF stores
        compressed; ``wof`` is the result of ``_wof_stream``, ``size`` the
        size of the file."""
        algorithm, stream = wof

        def read(offset: int, length: int) -> bytes:
            return file_obj.read_random(offset, length, stream.type, stream.id)

        yield from wof_chunks(read, int(stream.size), size, algorithm)

    def _is_ntfs(self) -> bool:
        """True if this file system is NTFS; False where that cannot be told."""
        try:
            ntfs = getattr(self._pytsk3, "TSK_FS_TYPE_NTFS", None)
            ftype = getattr(getattr(self._fs, "info", None), "ftype", None)
            return ntfs is not None and ftype is not None and int(ftype) == int(ntfs)
        except Exception:
            return False

    def _wof_stream(self, file_obj: Any) -> Optional[Tuple[Any, Any]]:
        """
        ``(algorithm, info of the WofCompressedData attribute)`` for an entry
        that WOF stores compressed; None for every other entry and on a file
        system that is not NTFS.

        Raises:
            core.wof.WofError: the entry has a WOF reparse point, and its
                content cannot be read (see ``core.wof.wof_algorithm``), or
                it has no ``WofCompressedData`` stream.
        """
        if not self._is_ntfs():
            return None
        reparse = None
        stream = None
        for attribute in file_obj:
            info = attribute.info
            attribute_type = int(info.type)
            if attribute_type == _NTFS_ATTRIBUTE_REPARSE_POINT and reparse is None:
                reparse = info
            elif attribute_type == _NTFS_ATTRIBUTE_DATA and _attribute_name(info) == WOF_STREAM_NAME:
                stream = info
        if reparse is None:
            return None
        raw = file_obj.read_random(
            0, min(int(reparse.size), _REPARSE_POINT_MAX_SIZE), reparse.type, reparse.id,
        )
        algorithm = wof_algorithm(raw)
        if algorithm is None:
            return None
        if stream is None:
            raise WofError(f"the file has a WOF reparse point but no {WOF_STREAM_NAME} stream")
        return algorithm, stream

    def _open_listed_entry(
        self, path: str, metadata_address: Optional[int], size: Optional[int],
    ) -> Optional[Tuple[Any, Optional[_NamedStream]]]:
        """
        The entry at a metadata address if it is the listed file, with the
        named stream the row is of (None for the file itself); else None.
        """
        for value in (metadata_address, size):
            if not isinstance(value, int) or isinstance(value, bool):
                return None
        if metadata_address <= 0 or size < 0:
            return None
        name = self._normalize(path).rsplit("/", 1)[-1]
        if not name:
            return None
        try:
            pytsk3 = self._pytsk3
            if int(self._fs.info.ftype) != int(pytsk3.TSK_FS_TYPE_NTFS):
                return None
            file_obj = self._fs.open_meta(inode=metadata_address)
            meta = file_obj.info.meta
            if meta is None:
                return None
            if int(meta.type) != int(pytsk3.TSK_FS_META_TYPE_REG):
                return None
            if not int(meta.flags) & int(pytsk3.TSK_FS_META_FLAG_ALLOC):
                return None
            stream: Optional[_NamedStream] = None
            names = self._ntfs_entry_names(file_obj)
            if name in names:
                if meta.size != size:
                    return None
            else:
                # A row of an alternate data stream: "name:stream"
                base, colon, stream_name = name.partition(":")
                if not colon or base not in names:
                    return None
                stream = self._find_data_stream(file_obj, stream_name, exact_only=True)
                if stream is None or stream.size != size:
                    return None
        except Exception as exc:
            # Not an error of the read: the file is read by its path. The
            # first one is a warning, so that a fault which sends every file
            # to the read by path does not stay unseen.
            log = LOGGER.debug if getattr(self, "_listed_entry_error_logged", False) else LOGGER.warning
            self._listed_entry_error_logged = True
            log(
                "Metadata address %s could not be opened or checked, reading by path: %s",
                metadata_address, exc,
            )
            return None
        return file_obj, stream

    def _ntfs_entry_names(self, file_obj: Any) -> Set[str]:
        """
        The names in the ``$FILE_NAME`` attributes of an NTFS entry.

        An entry has one attribute per name: the long name, the short (8.3)
        name, and one per hard link. The attribute is resident, so reading
        it reads nothing further from the image.

        Layout of the attribute: 64 bytes (parent, times, sizes, flags),
        the length of the name in characters (1 byte), its namespace
        (1 byte), the name in UTF-16LE.
        Source: libfsntfs, "New Technologies File System (NTFS)" format
        specification, the file name attribute; checked against the entries
        of an image made by ``mkntfs`` and ``ntfscp``.
        """
        names: Set[str] = set()
        file_name_type = int(self._pytsk3.TSK_FS_ATTR_TYPE_NTFS_FNAME)
        for attribute in file_obj:
            info = attribute.info
            if int(info.type) != file_name_type:
                continue
            # At most 66 bytes and 255 characters of two bytes
            raw = file_obj.read_random(0, min(info.size, 576), info.type, info.id)
            if len(raw) < 66:
                continue
            encoded = raw[66:66 + 2 * raw[64]]
            if len(encoded) != 2 * raw[64]:
                continue
            try:
                names.add(encoded.decode("utf-16-le"))
            except UnicodeDecodeError:
                continue
        return names

    def _walk(self, path: str) -> Iterator[str]:
        """
        Walk the filesystem starting from path, yielding all file paths.

        Includes cycle detection via inode tracking to prevent infinite loops
        caused by NTFS junctions and symlinks (e.g., Application Data -> AppData).
        Also tracks visited paths as fallback when inode unavailable.
        """
        visited_inodes: set[int] = set()
        visited_paths: set[str] = set()  # Fallback for missing inodes
        queue = [path]

        while queue:
            current = queue.pop()

            # Path-based cycle detection fallback
            normalized_current = current.lower()
            if normalized_current in visited_paths:
                LOGGER.debug("Path loop detected: %s already visited", current)
                continue
            visited_paths.add(normalized_current)

            try:
                directory = self._fs.open_dir(path=current)
            except IOError:
                continue
            for entry in directory:
                name = getattr(entry.info.name, "name", b"").decode("utf-8", "ignore")
                if name in {".", ".."}:
                    continue
                full_path = f"{current.rstrip('/')}/{name}" if current != "/" else f"/{name}"

                # Check if this is a directory and if we should descend
                if entry.info.meta and entry.info.meta.type == self._pytsk3.TSK_FS_META_TYPE_DIR:
                    # Get inode number for cycle detection
                    inode = getattr(entry.info.meta, "addr", None)
                    if inode is not None:
                        if inode in visited_inodes:
                            # Junction loop detected - yield path but don't descend
                            LOGGER.debug(
                                "Junction loop detected: %s (inode %d already visited), skipping descent",
                                full_path, inode
                            )
                            yield full_path
                            continue
                        visited_inodes.add(inode)
                    # Note: if inode is None, path-based detection in next iteration handles it
                    queue.append(full_path)
                yield full_path

    def _walk_entries(self, path: str) -> Iterator[tuple[str, Optional[Any]]]:
        """
        Walk the filesystem yielding (path, meta) for each entry.

        Uses the same cycle detection as _walk(), but exposes entry metadata
        to avoid extra file opens when collecting stats.
        """
        visited_inodes: set[int] = set()
        visited_paths: set[str] = set()
        queue = [path]

        while queue:
            current = queue.pop()
            normalized_current = current.lower()
            if normalized_current in visited_paths:
                LOGGER.debug("Path loop detected: %s already visited", current)
                continue
            visited_paths.add(normalized_current)

            try:
                directory = self._fs.open_dir(path=current)
            except IOError:
                continue

            for entry in directory:
                name = getattr(entry.info.name, "name", b"").decode("utf-8", "ignore")
                if name in {".", ".."}:
                    continue
                full_path = f"{current.rstrip('/')}/{name}" if current != "/" else f"/{name}"
                meta = entry.info.meta

                if meta and meta.type == self._pytsk3.TSK_FS_META_TYPE_DIR:
                    inode = getattr(meta, "addr", None)
                    if inode is not None:
                        if inode in visited_inodes:
                            LOGGER.debug(
                                "Junction loop detected: %s (inode %d already visited), skipping descent",
                                full_path, inode
                            )
                            yield full_path, meta
                            continue
                        visited_inodes.add(inode)
                    queue.append(full_path)

                yield full_path, meta

    def walk_directory(self, dir_path: str) -> Iterator[str]:
        """
        Walk a specific directory efficiently using direct TSK directory operations.

        Much faster than iter_paths(dir/**/*) because it doesn't involve
        pattern matching - just direct directory traversal.

        Args:
            dir_path: Path to directory to walk

        Yields:
            Normalized file paths (files only, not directories)
        """
        normalized = self._normalize(dir_path.strip("/"))
        LOGGER.debug("walk_directory: Starting walk of %s", normalized)

        # Verify directory exists first
        try:
            self._fs.open_dir(path=normalized)
        except IOError:
            LOGGER.debug("walk_directory: Directory not found: %s", dir_path)
            return

        # Use _walk_entries starting from the specific directory
        file_count = 0
        for path, meta in self._walk_entries(normalized):
            if meta and meta.type == self._pytsk3.TSK_FS_META_TYPE_REG:
                file_count += 1
                if file_count % 100 == 0:
                    LOGGER.debug("walk_directory: Found %d files so far in %s", file_count, dir_path)
                yield path.lstrip("/")

        LOGGER.debug("walk_directory: Completed walk of %s, found %d files", dir_path, file_count)

    @staticmethod
    def _normalize(path: str) -> str:
        if not path.startswith("/"):
            return f"/{path}"
        return path

    def close(self) -> None:
        """
        Close the EWF handle and release resources.

        Safe to call multiple times - subsequent calls are no-ops.
        """
        if hasattr(self, "_handle") and self._handle is not None:
            try:
                self._handle.close()
            except Exception:
                pass
            self._handle = None

    def __del__(self) -> None:  # pragma: no cover - defensive cleanup
        self.close()


# Reparse tag of a Windows junction and of a volume mount point
_IO_REPARSE_TAG_MOUNT_POINT = 0xA0000003


def resolved_folder_path(folder: "os.PathLike[str] | str") -> str:
    """
    A folder with every link in its path resolved.

    Only the path is resolved; nothing is read, and a folder that does not
    exist gives no error. Used when a folder is added as evidence and for
    every later run on it, so that the two can be compared.
    """
    return str(Path(os.path.realpath(folder)))


# The mount table of Linux, as the running process sees it
_MOUNT_TABLE = "/proc/mounts"
_MOUNT_TABLE_ESCAPE = re.compile(rb"\\([0-3][0-7]{2})")


def _mount_table_text(field: bytes) -> str:
    """
    One field of a line of ``/proc/mounts`` as text.

    The kernel writes a space, a tab, a line break and a backslash in a
    path of that file as an octal escape (``\\040`` for a space); these are
    decoded. Bytes that are not valid in the file system encoding are
    decoded as ``os.fsdecode`` does it, like the paths of ``os.path``.
    """
    return os.fsdecode(
        _MOUNT_TABLE_ESCAPE.sub(lambda match: bytes([int(match.group(1), 8)]), field)
    )


def on_read_only_file_system(folder: "os.PathLike[str] | str") -> Optional[bool]:
    """
    True if the file system that holds the folder is mounted read-only,
    False if it is not, None if the operating system does not say.

    Asked of the folder itself: a file system that is mounted below it can
    differ. Nothing is read from or written to the folder.
    """
    try:
        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            volume = ctypes.create_unicode_buffer(1024)
            if not kernel32.GetVolumePathNameW(str(folder), volume, len(volume)):
                return None
            flags = wintypes.DWORD(0)
            if not kernel32.GetVolumeInformationW(
                volume.value, None, 0, None, None, ctypes.byref(flags), None, 0
            ):
                return None
            return bool(flags.value & 0x00080000)  # FILE_READ_ONLY_VOLUME
        return bool(os.statvfs(folder).f_flag & os.ST_RDONLY)
    except Exception:
        return None


def _is_link_entry(entry: "os.DirEntry[str]") -> bool:
    """
    True for a directory entry that is a link: a symbolic link or a Windows
    junction (also a volume mount point, which is a junction).

    ``DirEntry.is_junction`` exists from Python 3.12. Before that, a junction
    looks like a folder; there the reparse tag of the entry is compared, as
    ``is_junction`` does it. Other reparse points (for example a folder of a
    cloud drive) are folders in both cases.
    """
    if entry.is_symlink():
        return True
    is_junction = getattr(entry, "is_junction", None)
    if is_junction is not None:
        return bool(is_junction())
    if not entry.is_dir(follow_symlinks=False):
        return False
    # Only Windows reports a reparse tag
    tag = getattr(entry.stat(follow_symlinks=False), "st_reparse_tag", 0)
    return tag == _IO_REPARSE_TAG_MOUNT_POINT


def _entry_stat(entry: "os.DirEntry[str]") -> os.stat_result:
    """
    Metadata of the file itself (no link is followed, no file is opened for
    reading).

    On Windows the size and times of a directory entry come from the
    directory listing, which can be out of date for a file with several
    names or an open file; there the file is asked itself.
    """
    if sys.platform == "win32":
        return os.stat(entry.path, follow_symlinks=False)
    return entry.stat(follow_symlinks=False)


class MountedFS(EvidenceFS):
    """Evidence filesystem wrapper for a locally mounted read-only path."""

    def __init__(self, mount_point: Path) -> None:
        if not mount_point.exists():
            raise FileNotFoundError(f"Mount point {mount_point} does not exist.")
        self.mount_point = mount_point
        self._fs_type: Optional[str] = None
        LOGGER.info("MountedFS bound to %s", mount_point)

    def iter_paths(self, glob_pattern: str) -> Iterator[str]:
        LOGGER.debug("MountedFS iterating for pattern %s", glob_pattern)
        # A leading slash means the root of the mounted evidence, as in
        # ``PyEwfTskFS`` and in ``_resolve_under_mount``: the file list gives
        # every path with it, and patterns are built from those paths
        relative_pattern = glob_pattern.lstrip("/")
        # As in ``PyEwfTskFS``: a pattern with "/" and without "**" is matched
        # level by level, so "*" stays inside one folder name
        # ("Extensions/*/*/manifest.json" does not take a manifest.json
        # further down). Any other pattern is matched against the whole path.
        # The choice is made on the pattern as given: "/V01*.log" has a "/"
        # and names files in the root only.
        levels: Optional[List[str]] = None
        if "/" in glob_pattern and "**" not in glob_pattern:
            levels = [level for level in relative_pattern.split("/") if level]
        for path in self.mount_point.rglob("*"):
            rel = path.relative_to(self.mount_point).as_posix()
            if levels is None:
                if fnmatch.fnmatch(rel, relative_pattern):
                    yield rel
                continue
            names = rel.split("/")
            if len(names) == len(levels) and all(
                fnmatch.fnmatch(name, level) for name, level in zip(names, levels)
            ):
                yield rel

    def search_paths(self, patterns: Iterable[str]) -> PathSearch:
        """
        Search for many patterns at once (see ``EvidenceFS.search_paths``).

        The patterns that ``iter_paths`` matches level by level (a ``/`` and
        no ``**``) are grouped by their levels, and only the folders that a
        pattern leads into are listed, each once; ``iter_paths`` walks the
        whole evidence folder for every pattern. As there, a symbolic link is
        not followed, a folder that cannot be opened holds nothing, an entry
        whose kind cannot be read is no folder, and a name is compared as the
        host compares it. Patterns that differ only in a leading or a doubled
        ``/`` are one search.

        Two differences from ``iter_paths``, which meets every entry of the
        evidence folder for every pattern:

        - An error while the entries of a folder are read ends the patterns
          that go through that folder, with the error; there it is raised
          for every pattern.
        - On Windows a junction is a link like a symbolic link and is not
          followed (``_is_link_entry``, as in ``walk_files``); ``iter_paths``
          goes into one.

        Any other pattern is searched on its own with ``iter_paths``.
        """
        # folder -> its entries, or the error that reading them raised
        listings: Dict[str, Any] = {}

        def matches(level, folder, want_any, want_folders):  # noqa: ARG001
            entries = listings.get(folder)
            if entries is None:
                try:
                    entries = self._folder_entries(folder)
                except Exception as error:
                    entries = error
                listings[folder] = entries
            if isinstance(entries, Exception):
                raise entries
            any_paths: List[str] = []
            folder_paths: List[str] = []
            for name, is_folder in entries:
                if fnmatch.fnmatch(name, level.text):
                    path = f"{folder}/{name}" if folder else name
                    any_paths.append(path)
                    if is_folder:
                        folder_paths.append(path)
            return any_paths, folder_paths

        return _search_by_levels(
            self,
            patterns,
            matches,
            folders_only_at_slash=False,
            # A pattern without a level finds nothing, as in iter_paths
            root_is_a_path=False,
            folders_listed=lambda: len(listings),
        )

    def _folder_entries(self, folder: str) -> List[Tuple[str, bool]]:
        """
        (name, is a folder) of every entry of a folder of the evidence, in
        the order of the host. ``folder`` is a path that a search found:
        relative to the mount point, made of names of entries.

        A link to a folder (a symbolic link, a junction) is not a folder
        here, so the search never leaves the evidence folder through one.
        An entry whose kind cannot be read is not a folder either, and a
        folder that cannot be opened gives no entries, both as in
        ``Path.rglob``. An error while the entries are read is raised.
        """
        host_folder = self.mount_point.joinpath(*folder.split("/")) if folder else self.mount_point
        try:
            listing = os.scandir(host_folder)
        except OSError as error:
            LOGGER.debug("Cannot list directory %s: %s", folder, error)
            return []
        entries: List[Tuple[str, bool]] = []
        with listing:
            for entry in listing:
                try:
                    is_folder = entry.is_dir(follow_symlinks=False) and not _is_link_entry(entry)
                except OSError as error:
                    LOGGER.debug("Kind of %s in directory %s not read: %s", entry.name, folder, error)
                    is_folder = False
                entries.append((entry.name, is_folder))
        return entries

    def open_for_read(self, path: str) -> BinaryIO:
        resolved = self._resolve_under_mount(path)
        if not resolved.is_file():
            raise FileNotFoundError(f"Path {path} not found under mount {self.mount_point}.")
        LOGGER.debug("Opening %s for read (MountedFS)", resolved)
        return resolved.open("rb")

    def list_users(self) -> List[str]:
        users_dir = self.mount_point / "Users"
        if not users_dir.exists():
            return []
        profiles = [
            child.name
            for child in users_dir.iterdir()
            if child.is_dir() and child.name not in {"Public", "Default", "Default User"}
        ]
        LOGGER.debug("Discovered user profiles: %s", profiles)
        return sorted(profiles)

    @property
    def source_path(self) -> Path:
        """
        Return mounted root path for forensic logging.

        Week 0 infrastructure requirement for.
        """
        return self.mount_point

    @property
    def fs_type(self) -> str:
        """
        The type of the file system when the evidence folder is a mount
        point itself, ``mounted_dir`` otherwise.

        On Linux the evidence folder is resolved and compared as text with
        the mount points that ``/proc/mounts`` names; the mount points of the
        table are not resolved or accessed. If the table names the folder more
        than once, the first line counts. On other systems, and when the
        table cannot be read, the value is ``mounted_dir``. The value is
        found at the first call and kept for the life of the object.
        """
        if self._fs_type is None:
            self._fs_type = self._find_fs_type()
        return self._fs_type

    def _find_fs_type(self) -> str:
        try:
            import platform
            if platform.system() == "Linux":
                folder = resolved_folder_path(self.mount_point)
                with open(_MOUNT_TABLE, "rb") as table:
                    for line in table:
                        # The fields are separated by one space each
                        parts = line.rstrip(b"\n").split(b" ")
                        if len(parts) >= 3 and _mount_table_text(parts[1]) == folder:
                            fs_type = _mount_table_text(parts[2])
                            LOGGER.debug("Detected mounted filesystem type: %s", fs_type)
                            return fs_type
        except Exception as e:
            LOGGER.debug("Failed to detect mounted filesystem type: %s", e)

        return "mounted_dir"

    def stat(self, path: str) -> EvidenceFileStat:
        """
        Get file metadata from mounted filesystem.

        Uses os.stat() to retrieve metadata. Note that crtime (birth time)
        is only available on some platforms (e.g., macOS, Windows via NTFS).
        """
        resolved = self._resolve_under_mount(path)
        if not resolved.exists():
            raise FileNotFoundError(f"Path {path} not found under mount {self.mount_point}.")
        st = os.stat(resolved)

        # crtime (birth time) only available on some platforms
        crtime: Optional[float] = None
        if hasattr(st, 'st_birthtime'):
            crtime = st.st_birthtime

        return EvidenceFileStat(
            size_bytes=st.st_size,
            mtime_epoch=st.st_mtime,
            atime_epoch=st.st_atime,
            ctime_epoch=st.st_ctime,
            crtime_epoch=crtime,
            inode=st.st_ino,
            is_file=stat_module.S_ISREG(st.st_mode),
            is_dir=stat_module.S_ISDIR(st.st_mode),
        )

    def _resolve_under_mount(self, path: str) -> Path:
        """
        Resolve a user-provided path and enforce mount root confinement.

        A leading slash means the root of the mounted evidence, as in
        ``PyEwfTskFS``: ``/Users/x`` and ``Users/x`` are the same file. File
        list paths written by ``fls`` have this form.

        This prevents path traversal such as '../..' from escaping the mounted
        evidence root.
        """
        base = self.mount_point.resolve()
        # Joining an absolute path would replace the mount point
        resolved = (self.mount_point / path.lstrip("/")).resolve()
        try:
            resolved.relative_to(base)
        except ValueError as exc:
            raise ValueError(
                f"Path traversal attempt: {path!r} resolves outside mount {self.mount_point}"
            ) from exc
        return resolved

    def iter_all_files(self) -> Iterator[str]:
        """
        Walk mounted filesystem and yield all file paths (files only).

        Normalizes path separators to forward slashes.
        """
        for root, dirs, files in os.walk(self.mount_point):
            for name in files:
                full_path = os.path.join(root, name)
                rel_path = os.path.relpath(full_path, self.mount_point)
                # Normalize separators to forward slashes
                yield rel_path.replace(os.sep, "/")

    def resolved_mount_point(self) -> str:
        """
        The evidence folder with every link in its path resolved.

        A link in the path can be pointed elsewhere; this names the folder
        that is read now. Only the path is resolved, nothing is read.
        """
        return resolved_folder_path(self.mount_point)

    def on_read_only_file_system(self) -> Optional[bool]:
        """
        True if the file system that holds the evidence folder is mounted
        read-only, False if it is not, None if that is not known.

        On a file system that is not read-only, the operating system can
        update access times when folders and files are read.
        """
        return on_read_only_file_system(self.mount_point)

    def walk_files(
        self,
        on_left_out: Optional[Callable[[str, str, str], None]] = None,
        on_folder: Optional[Callable[[str], None]] = None,
    ) -> Iterator[Tuple[str, EvidenceFileStat]]:
        """
        Walk the whole folder and yield every regular file with its metadata.

        This is what the file list of directory evidence is made from. The
        walk only reads directory entries and file metadata; no file is
        opened.

        - No link is followed, neither a symbolic link nor a Windows
          junction, to a file or to a folder: a link can point outside the
          evidence folder, and a link to a folder can make a loop.
        - A file system that is mounted below the folder is walked as a part
          of it.
        - Only regular files are yielded. FIFOs, sockets and device nodes
          are left out.
        - The order is fixed: the files of a folder in name order, then its
          folders in name order, each walked completely before the next.

        Args:
            on_left_out: Called as ``on_left_out(path, kind, detail)`` for
                everything the walk leaves out. ``path`` is relative to the
                evidence folder with ``/`` between the parts; ``kind`` is
                one of ``link``, ``special``, ``unreadable`` (a folder or an
                entry that could not be read; ``detail`` has the error) and
                ``name`` (a name that is not valid text and cannot be stored;
                ``path`` then has the invalid bytes escaped).
            on_folder: Called as ``on_folder(path)`` before a folder is
                read (``""`` for the evidence folder itself). It can raise
                to stop the walk, for example on cancel.

        Yields:
            ``(path, stat)``: the path relative to the evidence folder with
            ``/`` between the parts and no leading ``/``, and the metadata of
            the file itself. ``crtime_epoch`` is None where the platform
            reports no creation time.
        """
        def left_out(path: str, kind: str, detail: str = "") -> None:
            if on_left_out is not None:
                on_left_out(path, kind, detail)

        # (path relative to the evidence folder, folder on the host)
        pending: List[Tuple[str, str]] = [("", os.fspath(self.mount_point))]
        while pending:
            rel_dir, host_dir = pending.pop()
            if on_folder is not None:
                on_folder(rel_dir)
            try:
                with os.scandir(host_dir) as scan:
                    entries = sorted(scan, key=lambda item: item.name)
            except OSError as exc:
                left_out(rel_dir or "/", "unreadable", f"{type(exc).__name__}: {exc.strerror or exc}")
                continue

            folders: List[Tuple[str, str]] = []
            for entry in entries:
                rel = f"{rel_dir}/{entry.name}" if rel_dir else entry.name
                try:
                    rel.encode("utf-8")
                except UnicodeEncodeError:
                    shown = rel.encode("utf-8", "backslashreplace").decode("utf-8")
                    left_out(shown, "name", "the name is not valid UTF-8")
                    continue
                try:
                    if _is_link_entry(entry):
                        left_out(rel, "link")
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        folders.append((rel, entry.path))
                        continue
                    if not entry.is_file(follow_symlinks=False):
                        left_out(rel, "special")
                        continue
                    st = _entry_stat(entry)
                except OSError as exc:
                    left_out(rel, "unreadable", f"{type(exc).__name__}: {exc.strerror or exc}")
                    continue

                yield rel, EvidenceFileStat(
                    size_bytes=st.st_size,
                    mtime_epoch=st.st_mtime,
                    atime_epoch=st.st_atime,
                    ctime_epoch=st.st_ctime,
                    crtime_epoch=getattr(st, "st_birthtime", None),
                    inode=st.st_ino,
                    is_file=True,
                    is_dir=False,
                )

            # Last in, first out: push in reverse so the first folder is next
            pending.extend(reversed(folders))

    def walk_directory(self, dir_path: str) -> Iterator[str]:
        """
        Walk a specific directory and yield all file paths within it.

        Uses os.walk() starting from the specified directory.
        Enforces mount-root confinement via ``_resolve_under_mount``.

        Args:
            dir_path: Path to directory to walk (relative to mount point)

        Yields:
            Normalized file paths (files only, not directories)
        """
        resolved = self._resolve_under_mount(dir_path)
        if not resolved.exists() or not resolved.is_dir():
            LOGGER.debug("walk_directory: Directory not found: %s", dir_path)
            return

        for root, dirs, files in os.walk(resolved):
            for name in files:
                full_path = os.path.join(root, name)
                rel_path = os.path.relpath(full_path, self.mount_point)
                yield rel_path.replace(os.sep, "/")

    def open_for_stream(self, path: str, chunk_size: int = 65536) -> Iterator[bytes]:
        """
        Yield file content in chunks (memory-efficient).

        Opens file and yields in chunks for streaming hash computation.
        Enforces mount-root confinement via ``_resolve_under_mount``.
        """
        resolved = self._resolve_under_mount(path)
        if not resolved.is_file():
            raise FileNotFoundError(f"Path {path} not found under mount {self.mount_point}.")
        with open(resolved, "rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                yield chunk

    @property
    def root(self) -> Path:
        return self.mount_point


class _PyEwfImgInfo:
    def __new__(cls, ewf_handle, pytsk3_module):  # type: ignore[override]
        class ImgInfo(pytsk3_module.Img_Info):  # type: ignore
            def __init__(self, handle):
                self._ewf_handle = handle
                super().__init__(url="", type=pytsk3_module.TSK_IMG_TYPE_EXTERNAL)

            def close(self):  # pragma: no cover - cleanup
                self._ewf_handle.close()

            def read(self, offset: int, size: int) -> bytes:
                self._ewf_handle.seek(offset)
                return self._ewf_handle.read(size)

            def get_size(self) -> int:
                return self._ewf_handle.get_media_size()

        return ImgInfo(ewf_handle)
