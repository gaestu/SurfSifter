"""A real NTFS file system as an E01 image, made in the test (issue #224).

``mkntfs`` makes the file system in a file, ``ntfscp`` copies files into its
root folder (neither needs root or a mount), and ``ewfacquirestream`` acquires
it. Tests that use it carry the marker ``e01`` and are skipped where one of
the three programs is missing (``PROGRAMS_MISSING``).

``ntfscp`` compares names with regard to case, so two names that differ only
in case can be put into one folder, as in a case-sensitive folder of Windows.

``ntfscp`` also writes a named data stream (``-N``) and an attribute of
another type (``-a``): ``wof_files`` are put in as Windows stores a file
compressed through WOF (issue #228), with a default stream of zeros, the
stream ``WofCompressedData`` and a ``$REPARSE_POINT`` attribute. ``streams``
gives a file alternate data streams (issue #227), which ``fls`` lists as rows
of their own (``name:stream``); ``listed_rows`` reads the image as the File
List extractor lists it, and ``add_listed_rows`` writes those rows to an
evidence database.
"""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Optional


def find_program(name: str) -> Optional[str]:
    """mkntfs and ntfscp are in an sbin folder, which is not on every search path."""
    return shutil.which(name) or shutil.which(name, path="/usr/sbin:/sbin:/usr/local/sbin")


MKNTFS, NTFSCP, EWFACQUIRESTREAM = find_program("mkntfs"), find_program("ntfscp"), find_program("ewfacquirestream")
PROGRAMS_MISSING = not (MKNTFS and NTFSCP and EWFACQUIRESTREAM)
PROGRAMS_MISSING_REASON = "mkntfs, ntfscp (ntfs-3g) or ewfacquirestream (libewf-tools) is missing"


def make_ntfs_e01(
    folder: Path,
    files: dict[str, bytes],
    megabytes: int = 8,
    wof_files: Optional[dict[str, tuple[int, bytes, bytes]]] = None,
    streams: Optional[dict[str, dict[str, bytes]]] = None,
) -> Path:
    """An E01 image of an NTFS file system with ``files`` (name -> content) in its root folder.

    ``wof_files``: name -> (size of the file, ``WofCompressedData`` stream,
    reparse point), see ``tests/fixtures/wof_data.py``.

    ``streams``: name of a file of ``files`` -> (name of the stream ->
    content): its alternate data streams.
    """
    raw = folder / "ntfs.raw"
    with open(raw, "wb") as handle:
        handle.truncate(megabytes * 1024 * 1024)
    subprocess.run([MKNTFS, "-F", "-f", "-q", str(raw)], check=True, capture_output=True)
    source = folder / "source.bin"
    for name, content in files.items():
        source.write_bytes(content)
        subprocess.run([NTFSCP, "-q", str(raw), str(source), name], check=True, capture_output=True)
    for name, named in (streams or {}).items():
        for stream_name, content in named.items():
            source.write_bytes(content)
            subprocess.run(
                [NTFSCP, "-q", "-N", stream_name, str(raw), str(source), name],
                check=True, capture_output=True,
            )
    for name, (size, stream, reparse) in (wof_files or {}).items():
        for content, arguments in (
            (bytes(size), []),
            (stream, ["-N", "WofCompressedData"]),
            (reparse, ["-a", "0xC0"]),
        ):
            source.write_bytes(content)
            subprocess.run(
                [NTFSCP, "-q", *arguments, str(raw), str(source), name], check=True, capture_output=True,
            )
    return acquire_e01(folder, raw)


def acquire_e01(folder: Path, raw: Path) -> Path:
    """Acquire a file that holds a file system as ``disk.E01`` in ``folder`` (no partition table)."""
    subprocess.run(
        [EWFACQUIRESTREAM, "-q", "-t", str(folder / "disk"), "-C", "CASE-1", "-E", "EV-1"],
        input=raw.read_bytes(), check=True, capture_output=True,
    )
    return folder / "disk.E01"


def root_addresses(evidence_fs) -> dict[str, int]:
    """Name -> metadata address of the entries of the root folder of a ``PyEwfTskFS``."""
    return {
        entry.info.name.name.decode("utf-8"): entry.info.meta.addr
        for entry in evidence_fs._fs.open_dir(path="/")
        if entry.info.meta is not None
    }


def add_listed_rows(
    conn, evidence_id: int, evidence_fs, paths=None, *,
    import_source: str = "fls", partition_index: int = 0,
) -> dict[str, tuple[int, int]]:
    """Write file list rows of the image to a real evidence database, as the
    File List extractor writes them (``listed_rows``): ``/<path>``, the
    partition, the metadata address in the NTFS form of ``fls`` and the size.

    ``paths``: the rows to write (default: all). ``import_source`` other
    than ``fls`` makes rows that are read by their path, as rows of a CSV
    import of an older case. Returns ``listed_rows``.
    """
    from tests.fixtures.file_list_discovery import add_to_file_list

    rows = listed_rows(evidence_fs)
    for path in rows if paths is None else paths:
        address, size = rows[path]
        # <MFT entry>-<attribute type>-<attribute id>; only the entry is used
        add_to_file_list(
            conn, evidence_id, f"/{path}", partition_index,
            inode=f"{address}-128-2", import_source=import_source, size_bytes=size,
        )
    return rows


def listed_rows(evidence_fs) -> dict[str, tuple[int, int]]:
    """Path -> (metadata address, size) of the files of the root folder and of
    their alternate data streams, as ``fls`` lists them: a stream is a row of
    its own with the path ``name:stream``, the address of the file and the
    size of the stream."""
    rows: dict[str, tuple[int, int]] = {}
    for entry in evidence_fs._fs.open_dir(path="/"):
        meta = entry.info.meta
        name = entry.info.name.name.decode("utf-8")
        if meta is None or name in (".", "..") or name.startswith("$"):
            continue
        if int(meta.type) != 1:  # TSK_FS_META_TYPE_REG
            continue
        rows[name] = (int(meta.addr), int(meta.size))
        for attribute in evidence_fs._fs.open_meta(inode=meta.addr):
            info = attribute.info
            if int(info.type) == 0x80 and info.name:
                rows[f"{name}:{info.name.decode('utf-8')}"] = (int(meta.addr), int(info.size))
    return rows
