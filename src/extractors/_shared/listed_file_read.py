"""
Read a file of the file list: the one way for every extractor (#227).

A read by path can give the content of another file. The Sleuth Kit resolves
a path without regard to case and takes one entry, so two names of a folder
that differ only in case (a case-sensitive folder, as WSL makes them) both
give the content of one of the two files. A file list row has the metadata
address of its file, and ``EvidenceFS.open_listed_for_stream`` (#224) opens
the entry at that address where it is proven to be the listed file, and reads
by path where it is not. The same method reads the row of an alternate data
stream (``name:stream``) as that stream and a file that Windows stores
compressed (WOF, #228) decompressed.

The rule for code under ``src/extractors``:

- Every read of a file of the evidence goes through ``read_listed_file`` (the
  whole content) or ``open_listed_file`` (in chunks). ``fs.read_file``,
  ``fs.open_for_read`` and ``fs.open_for_stream`` are not called, and
  ``fs.open_listed_for_stream`` and ``fs.stat_listed`` only here (and by
  Filesystem Images, #224);
  ``tests/extractors/test_evidence_files_read_through_listed_read.py`` scans
  the source and fails on such a call.
- The row goes with the path: the ``FileListMatch`` itself, or the extractor's
  dict of the file with the keys of ``listed_row(match)`` put in where the
  dict is made from the match. Do not pass ``inode`` yourself: only
  ``FileListMatch.listed_address`` says whether the address may be used.
- A path that the extractor worked out itself (a script that an extension
  manifest names, the ``-wal`` of a database) has no row: it is read without
  one, by its path, or with the row that ``listed_live_rows`` finds for it.
- The file is read from the file system of the partition of its row
  (``open_listed_partition``); the address belongs to that partition.
- The manifest entry of the file takes ``record()`` of the read: ``read_by``
  (``metadata_address`` or ``path``) and, for a file that was stored
  compressed, ``stored_as``.
- The times and the size of a file that an extractor records come from the
  same entry as its content: ``stat_listed_file`` with the same row, not
  ``fs.stat(path)``.

Nothing here depends on the kind of evidence: a folder evidence
(``MountedFS``) reads by path whatever the row says.

Usage::

    # where the dict of the file is made
    file_info = {"logical_path": match.file_path, ..., **listed_row(match)}

    # where it is read
    read = read_listed_file(fs, file_info["logical_path"], file_info)
    dest_path.write_bytes(read.content)
    entry.update(read.record())

    # in chunks
    listed = open_listed_file(fs, path, match)
    with open(dest_path, "wb") as out:
        for chunk in listed.chunks:
            out.write(chunk)
    entry.update(listed.record())
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterator, Mapping, Optional, Tuple

from core.evidence_fs import READ_BY_METADATA_ADDRESS, READ_BY_PATH, listed_stored_as

__all__ = [
    "LISTED_ADDRESS_KEY",
    "LISTED_SIZE_KEY",
    "READ_BY_METADATA_ADDRESS",
    "READ_BY_PATH",
    "ListedFile",
    "ListedRead",
    "listed_row",
    "open_listed_file",
    "read_listed_file",
    "read_record_of",
    "stat_listed_file",
]

# The keys of ``listed_row``: what a read by metadata address needs of a row
LISTED_ADDRESS_KEY = "listed_address"
LISTED_SIZE_KEY = "listed_size"

_CHUNK_SIZE = 65536


def listed_row(match: Any) -> Dict[str, Optional[int]]:
    """
    What a read needs of a file list row, as keys for the extractor's dict of
    the file: ``listed_address`` (``FileListMatch.listed_address``) and
    ``listed_size`` (the size of the row).

    ``listed_size`` is a key of its own because many extractors keep the size
    of their copy under ``size_bytes``.
    """
    return {
        LISTED_ADDRESS_KEY: getattr(match, "listed_address", None),
        LISTED_SIZE_KEY: getattr(match, "size_bytes", None),
    }


def _is_number(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _address_and_size(row: Any) -> Tuple[Optional[int], Optional[int]]:
    """The metadata address and the size of a row, or ``(None, None)`` where
    one of the two is missing: the file is then read by its path."""
    if row is None:
        return None, None
    if isinstance(row, Mapping):
        address, size = row.get(LISTED_ADDRESS_KEY), row.get(LISTED_SIZE_KEY)
    else:
        address, size = getattr(row, "listed_address", None), getattr(row, "size_bytes", None)
    if not _is_number(address) or not _is_number(size):
        return None, None
    return address, size


def _record(read_by: str, stored_as: Optional[str]) -> Dict[str, str]:
    record = {"read_by": read_by}
    if stored_as:
        record["stored_as"] = stored_as
    return record


def read_record_of(entry: Mapping[str, Any]) -> Dict[str, Any]:
    """The keys of ``record()`` that an entry has, for an extractor that
    builds the manifest entry of a file from another dict of it."""
    return {key: entry[key] for key in ("read_by", "stored_as") if key in entry}


@dataclass(frozen=True)
class ListedRead:
    """
    The content of a file of the file list, and how it was read.

    Attributes:
        content: The content of the file
        read_by: ``READ_BY_METADATA_ADDRESS`` or ``READ_BY_PATH``
        stored_as: None for a file read as it is stored; the name of the
            compression its content was decompressed from (``wof_xpress4k``,
            see ``core.wof``)
    """

    content: bytes
    read_by: str
    stored_as: Optional[str] = None

    def record(self) -> Dict[str, str]:
        """The keys for the manifest entry of the file: ``read_by``, and
        ``stored_as`` for a file that was stored compressed."""
        return _record(self.read_by, self.stored_as)


class ListedFile:
    """
    A file of the file list that is read in chunks, and how it is read.

    Nothing is read before the first chunk is asked for, so an error of the
    read by path (a file that is not there) is raised while ``chunks`` is
    read, not by ``open_listed_file``.

    Attributes:
        read_by: ``READ_BY_METADATA_ADDRESS`` or ``READ_BY_PATH``
        chunks: The chunks of the content
    """

    __slots__ = ("read_by", "chunks")

    def __init__(self, read_by: str, chunks: Iterator[bytes]) -> None:
        self.read_by = read_by
        self.chunks = chunks

    @property
    def stored_as(self) -> Optional[str]:
        """See ``ListedRead.stored_as``. Known once the first chunk has been read."""
        return listed_stored_as(self.chunks)

    def record(self) -> Dict[str, str]:
        """The keys for the manifest entry of the file, see
        ``ListedRead.record``. Call it after the chunks have been read."""
        return _record(self.read_by, self.stored_as)


def open_listed_file(fs, path: str, row: Any = None, chunk_size: int = _CHUNK_SIZE) -> ListedFile:
    """
    Read a file of the file list in chunks.

    Args:
        fs: The file system of the partition of the file (an ``EvidenceFS``)
        path: Path of the file in the evidence
        row: The file list row of the file: a ``FileListMatch``, or a dict
            with the keys of ``listed_row``. None, or a row without a usable
            address or size, means a read by path.
        chunk_size: Bytes per chunk

    Returns:
        The chunks and how the file is read. An error of the read (also
        ``core.wof.WofError`` for a compressed file whose content cannot be
        read) is raised while the chunks are read.
    """
    address, size = _address_and_size(row)
    read_by, chunks = fs.open_listed_for_stream(
        path, metadata_address=address, size=size, chunk_size=chunk_size,
    )
    return ListedFile(read_by, chunks)


def read_listed_file(fs, path: str, row: Any = None) -> ListedRead:
    """
    Read the whole content of a file of the file list.

    Args: see ``open_listed_file``.

    Returns:
        The content and how it was read.

    Raises:
        Whatever the read raises: ``FileNotFoundError`` for a path that
        cannot be opened, ``core.wof.WofError`` for a compressed file whose
        content cannot be read.
    """
    listed = open_listed_file(fs, path, row)
    content = b"".join(listed.chunks)
    return ListedRead(content, listed.read_by, listed.stored_as)


def stat_listed_file(fs, path: str, row: Any = None):
    """
    The metadata (size, times) of a file of the file list, of the entry that
    ``read_listed_file`` reads for the same row.

    Args: see ``open_listed_file``.

    Returns:
        ``core.evidence_fs.EvidenceFileStat``

    Raises:
        FileNotFoundError: If the file does not exist
    """
    address, size = _address_and_size(row)
    return fs.stat_listed(path, metadata_address=address, size=size)
