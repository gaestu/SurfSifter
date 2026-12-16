"""Every extractor reads a file of the evidence through ``listed_file_read`` (#227).

A read by path can give the content of another file: The Sleuth Kit resolves
a path without regard to case, so two names of a folder that differ only in
case both give one file. ``read_listed_file`` and ``open_listed_file``
(``extractors/_shared/listed_file_read.py``) read by the metadata address of
the file list row where the entry there is proven to be the listed file, and
record how each file was read.

This scan fails on a call of a read method of an evidence file system
anywhere else under ``src/extractors``: ``read_file``, ``open_for_read`` and
``open_for_stream``, on any object and also as a reference without a call
(``reader = fs.read_file``) or through ``getattr(fs, "read_file")``.

``open_listed_for_stream`` and ``stat_listed`` are the methods the helper is
built on. They take the metadata address as an argument, so a caller could
hand in the ``inode`` of a row that must not be read by it (the rule is
``core.evidence_fs.listed_metadata_address``): they are called only by the
helper and by Filesystem Images, which works the address out by that rule
(#224). Every other use fails the scan too.

What the scan cannot see: a method reached through a name that is put
together at run time, and a file system handed to code outside
``src/extractors`` that reads it there.
"""
from __future__ import annotations

import ast
from pathlib import Path
from typing import List

SRC = Path(__file__).resolve().parents[2] / "src"
EXTRACTORS = SRC / "extractors"

# The read methods of ``core.evidence_fs.EvidenceFS`` that read by path, and
# the two that take a metadata address from their caller
READS_BY_PATH = {
    "read_file", "open_for_read", "open_for_stream",
    "open_listed_for_stream", "stat_listed",
}

# Where such a name is allowed: file (relative to ``src/extractors``) ->
# names, each with the reason
ALLOWED: dict[str, set[str]] = {
    # The helper itself
    "_shared/listed_file_read.py": {"open_listed_for_stream", "stat_listed"},
    # Filesystem Images reads with the helper of #224 directly; its address
    # is that of core.evidence_fs.listed_metadata_address
    "media/filesystem_images/extractor.py": {"open_listed_for_stream"},
    "media/filesystem_images/parallel_extractor.py": {"open_listed_for_stream"},
}


def reads_by_path(tree: ast.AST) -> List[tuple[int, str]]:
    """``(line, name)`` of every use of a read method that reads by path."""
    found: List[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in READS_BY_PATH:
            found.append((node.lineno, node.attr))
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in ("getattr", "hasattr")
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value in READS_BY_PATH
        ):
            found.append((node.lineno, str(node.args[1].value)))
    return sorted(found)


def offences() -> List[str]:
    lines: List[str] = []
    for path in sorted(EXTRACTORS.rglob("*.py")):
        relative = path.relative_to(EXTRACTORS).as_posix()
        allowed = ALLOWED.get(relative, set())
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for line, name in reads_by_path(tree):
            if name not in allowed:
                lines.append(f"src/extractors/{relative}:{line}: {name}")
    return lines


def test_no_extractor_reads_an_evidence_file_by_its_path():
    found = offences()

    assert not found, (
        "Read a file of the evidence with read_listed_file or open_listed_file "
        "(extractors/_shared/listed_file_read.py), with the file list row of the file:\n"
        + "\n".join(found)
    )


def test_the_scan_finds_a_read_by_path():
    code = (
        "data = fs.read_file(path)\n"
        "with evidence_fs.open_for_read(path) as src:\n"
        "    pass\n"
        "chunks = worker_fs.open_for_stream(path)\n"
        "reader = fs.read_file\n"
        "other = getattr(fs, 'open_for_read')(path)\n"
        "fine = read_listed_file(fs, path, row).content\n"
        "own_address = fs.open_listed_for_stream(path, metadata_address=match.inode)\n"
        "times = fs.stat_listed(path, metadata_address=match.inode)\n"
        "also_fine = stat_listed_file(fs, path, row)\n"
    )

    assert reads_by_path(ast.parse(code)) == [
        (1, "read_file"), (2, "open_for_read"), (4, "open_for_stream"),
        (5, "read_file"), (6, "open_for_read"),
        (8, "open_listed_for_stream"), (9, "stat_listed"),
    ]


def test_every_allowed_name_is_still_used():
    """An entry of ``ALLOWED`` that names nothing would hide a later read."""
    for relative, names in ALLOWED.items():
        tree = ast.parse((EXTRACTORS / relative).read_text(encoding="utf-8"))
        used = {name for _, name in reads_by_path(tree)}
        assert names <= used, f"{relative}: {sorted(names - used)} is not used there any more"
