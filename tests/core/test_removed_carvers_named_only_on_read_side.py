"""The removed carvers are named only where a case of an earlier version is read (#242).

Foremost Carver, Scalpel and Browser Carver were removed, with the programs
only they started (foremost, scalpel, ewfmount, fusermount). The source, the
install script and the packaging name them only on the read side: the places
that show the pictures such an extractor wrote into a case (output folder,
name in a report, icon of the source). Each of these places says so in a
comment. The scan fails on any other place.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import List

REPO = Path(__file__).resolve().parents[2]
SCANNED = ("src", "scripts", "packaging")
NAMES = re.compile(r"foremost|scalpel|browser.?carver|ewfmount|fusermount", re.IGNORECASE)

# The read side: the only files that may name a removed extractor
READ_SIDE = {
    "src/core/image_paths.py",
    "src/reports/image_sources.py",
    "src/app/features/images/tab.py",
    "src/app/common/dialogs/image_preview.py",
}
# The comment of a read-side place, at most this many lines above the name
COMMENT = "issue #242"
COMMENT_REACH = 4


def _files(root: Path):
    for path in sorted(root.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts and path.suffix not in {".pyc", ".png", ".ico"}:
            yield path


def places(repo: Path) -> List[str]:
    """Lines that name a removed extractor or program and are no commented read-side place."""
    found = []
    for folder in SCANNED:
        for path in _files(repo / folder):
            try:
                lines = path.read_text(encoding="utf-8").splitlines()
            except UnicodeDecodeError:
                continue
            where = path.relative_to(repo).as_posix()
            for number, line in enumerate(lines, start=1):
                if not NAMES.search(line):
                    continue
                if where not in READ_SIDE or not _commented(lines, number - 1):
                    found.append(f"{where}:{number} {line.strip()}")
    return found


def _is_comment(line: str) -> bool:
    return line.lstrip().startswith("#")


def _commented(lines: List[str], index: int) -> bool:
    """The line is part of a comment that names the issue, or such a comment
    ends at most ``COMMENT_REACH`` lines above it."""
    if _is_comment(lines[index]):
        start = end = index
        while start > 0 and _is_comment(lines[start - 1]):
            start -= 1
        while end + 1 < len(lines) and _is_comment(lines[end + 1]):
            end += 1
        return any(COMMENT in text for text in lines[start:end + 1])
    above = lines[max(0, index - COMMENT_REACH):index]
    return any(_is_comment(text) and COMMENT in text for text in above)


def test_the_source_names_the_removed_carvers_only_on_the_read_side():
    assert places(REPO) == []


def test_every_read_side_file_still_names_them():
    """A file that no longer names them leaves the list."""
    for where in sorted(READ_SIDE):
        assert NAMES.search((REPO / where).read_text(encoding="utf-8")), where


def test_the_scan_finds_what_it_looks_for(tmp_path):
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "install.sh").write_text('echo "foremost Scalpel"\n')
    (tmp_path / "packaging").mkdir()
    (tmp_path / "src" / "core").mkdir(parents=True)
    (tmp_path / "src" / "core" / "image_paths.py").write_text(
        "MAP = {\n"
        "    # Read side for a case of an earlier version: Foremost Carver and\n"
        "    # Scalpel were removed (issue #242)\n"
        '    "foremost_carver": "foremost_carver",\n'
        '    "scalpel": "scalpel",\n'
        "}\n"
        "\n\n\n\n"
        'TOOLS = ["ewfmount"]\n'
    )
    (tmp_path / "src" / "core" / "other.py").write_text(
        "# Read side (issue #242)\n"
        'NAME = "BrowserCarverExtractor"\n'
        'cmd = ["/usr/bin/fusermount3", "-u"]\n'
    )

    assert places(tmp_path) == [
        'src/core/image_paths.py:11 TOOLS = ["ewfmount"]',
        'src/core/other.py:2 NAME = "BrowserCarverExtractor"',
        'src/core/other.py:3 cmd = ["/usr/bin/fusermount3", "-u"]',
        'scripts/install.sh:1 echo "foremost Scalpel"',
    ]
