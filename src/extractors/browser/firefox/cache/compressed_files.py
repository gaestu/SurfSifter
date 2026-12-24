"""
Firefox Cache - cache files that Windows stores compressed (WOF, #254)

A file that Windows stores compressed through the Windows Overlay Filter
(``core.wof``) has its content in the stream ``WofCompressedData``; its
default data reads as zeros. SleuthKit ``icat`` reads the default data: it
writes zeros and exits with 0. The file list has a row of its own for the
stream (``<entry>:WofCompressedData``), which tells such a file before it is
read.

A file that is not deleted
    It is read with its file list row (``listed_file_read``), which
    decompresses it, and never with ``icat``. The row of its stream is not
    copied as a file of its own: the content is in the copy of the file.
    The row alone proves nothing: a stream can have this name without the
    reparse point that makes the file a compressed one. When the read did not
    decompress the file (no ``stored_as``), its stream is copied after all,
    and the run ends ``partial``: the copy of the file may be zeros.

A deleted file
    Only ``icat`` reads deleted files (``deleted_files``), and its copy is
    zeros. The row of the stream is copied too: it is the only place that
    still has the data. Both entries have ``stored_compressed``: the copy is
    not the readable content of the file. Nothing is ingested from such a
    copy (``deleted_files.withheld_from_ingestion``). A copy whose content
    check says ``match`` has its content and is not marked.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, Iterable, List, Tuple

from core.wof import WOF_STREAM_NAME

if TYPE_CHECKING:
    # Only for the type hints
    from .strategies.base import DiscoveredFile

# The end of the path of a stream row
STREAM_SUFFIX = f":{WOF_STREAM_NAME}"


def stream_row_patterns(path_patterns: Iterable[str]) -> List[str]:
    """
    The SQL LIKE patterns that find the stream rows of the files that
    ``path_patterns`` name exactly. ``%/cache2/index`` does not match
    ``cache2/index:WofCompressedData``; a pattern that ends with ``%``
    matches the stream rows of its files itself.
    """
    return [f"{pattern}{STREAM_SUFFIX}" for pattern in path_patterns if not pattern.endswith("%")]


def mark_compressed(files: Iterable[DiscoveredFile]) -> List[DiscoveredFile]:
    """
    Tell the files that have a stream row: one that is not deleted takes its
    stream row over (``stream_row``), a deleted one and its stream row get
    ``stored_compressed``.

    A stream row belongs to the file of the same partition, path and inode: a
    path can be in the list more than once. Any other stream row is kept and
    copied as a file of its own.

    Returns:
        The files in their order, without the stream rows taken over.
    """
    files = list(files)
    # The list can have the same row twice, so a key can have several files
    by_key: Dict[Tuple, List[DiscoveredFile]] = {}
    for f in files:
        by_key.setdefault(_file_key(f, f.path), []).append(f)
    kept: List[DiscoveredFile] = []
    for f in files:
        if f.path.endswith(STREAM_SUFFIX):
            owners = by_key.get(_file_key(f, f.path[:-len(STREAM_SUFFIX)]), [])
            if f.deleted:
                f.stored_compressed = True
                for owner in owners:
                    owner.stored_compressed = True
            elif owners and owners[0].stream_row is None:
                for owner in owners:
                    owner.stream_row = f
                continue
        kept.append(f)
    return kept


def _file_key(file: DiscoveredFile, path: str) -> Tuple:
    """What a file and the row of its stream have in common."""
    return (file.partition_index, path, file.inode, file.deleted)


def left_out_note(count: int) -> str:
    """The note of a run that leaves stream rows out."""
    return (
        f"{count} {WOF_STREAM_NAME} stream row(s) of cache files that Windows stores "
        "compressed are not copied as files of their own: the content is in the "
        "decompressed copy of the file (stored_as in its entry), if it could be copied"
    )


def not_compressed_note(count: int) -> str:
    """The note of a run with files that were not decompressed."""
    return (
        f"{count} cache file(s) have a {WOF_STREAM_NAME} stream but no reparse point that "
        "says they are stored compressed: they were copied as they are (no stored_as in "
        "their entries), which may be zeros. The stream is copied as a file of its own"
    )


def deleted_note(count: int) -> str:
    """The note of a run that recovered deleted files stored compressed."""
    return (
        f"{count} recovered deleted cache file(s) were stored compressed by Windows "
        "(stored_compressed in their entries): the copy icat makes of such a file is "
        "zeros, not its content; the compressed data, where it could be read, is in the "
        f"entry of its {WOF_STREAM_NAME} stream"
    )
