"""A stand-in for SleuthKit ``fls`` for tests of the file list generation.

``FakeFls`` writes a small shell script that answers like ``fls``:

- ``fls -V`` prints a version line;
- a listing call (``fls -r -p -m / [-d] [-b N] [-o SECTOR] image``) prints the
  bodyfile lines configured for the sector offset and the pass (allocated, or
  deleted with ``-d``), or fails with the configured exit code and error text.

Every listing call is recorded, so a test can check which partitions ``fls``
was run on. No image is opened and the real ``fls`` is never called.
"""
from __future__ import annotations

import stat
from pathlib import Path
from typing import Dict, Iterable, List, Optional

FAKE_FLS_VERSION = "The Sleuth Kit ver 9.9.9-fake"

_SCRIPT = """#!/bin/sh
dir="$(dirname "$0")"
if [ "$1" = "-V" ]; then
  if [ -f "$dir/version" ]; then cat "$dir/version"; fi
  exit 0
fi
printf '%s\\n' "$@" >> "$dir/calls.log"
printf '%s\\n' '--end--' >> "$dir/calls.log"
offset=0
kind=allocated
while [ $# -gt 1 ]; do
  case "$1" in
    -o) offset="$2"; shift ;;
    -d) kind=deleted ;;
    -m|-b) shift ;;
  esac
  shift
done
if [ -f "$dir/delay" ]; then sleep "$(cat "$dir/delay")"; fi
if [ -f "$dir/exit_$offset" ]; then
  if [ -f "$dir/stderr_$offset" ]; then cat "$dir/stderr_$offset" >&2; fi
  exit "$(cat "$dir/exit_$offset")"
fi
if [ -f "$dir/${kind}_$offset" ]; then cat "$dir/${kind}_$offset"; fi
exit 0
"""


def bodyfile_line(path: str, inode: str = "64-128-1", size: int = 10, deleted: bool = False) -> str:
    """One line as ``fls -m /`` prints it for a regular file."""
    name = f"{path} (deleted)" if deleted else path
    return f"0|{name}|{inode}|r/rrwxrwxrwx|0|0|{size}|1609459200|1609459200|1609459200|1609459200"


class FakeFls:
    """A fake ``fls`` executable in ``folder``; ``path`` is what the code under test runs."""

    def __init__(self, folder: Path, version: Optional[str] = FAKE_FLS_VERSION) -> None:
        self.folder = folder
        folder.mkdir(parents=True, exist_ok=True)
        self.path = folder / "fls"
        self.path.write_text(_SCRIPT)
        self.path.chmod(self.path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        if version is not None:
            (folder / "version").write_text(version + "\n")

    def set_listing(
        self,
        sector: int,
        allocated: Iterable[str] = (),
        deleted: Iterable[str] = (),
    ) -> None:
        """Files that ``fls`` lists at the partition that starts at ``sector``."""
        (self.folder / f"allocated_{sector}").write_text(
            "".join(bodyfile_line(path) + "\n" for path in allocated)
        )
        (self.folder / f"deleted_{sector}").write_text(
            "".join(bodyfile_line(path, deleted=True) + "\n" for path in deleted)
        )

    def set_failure(self, sector: int, exit_code: int = 1, stderr: str = "") -> None:
        """Both passes at ``sector`` fail with ``exit_code`` and ``stderr``."""
        (self.folder / f"exit_{sector}").write_text(f"{exit_code}\n")
        if stderr:
            (self.folder / f"stderr_{sector}").write_text(stderr + "\n")

    def set_delay(self, seconds: float) -> None:
        """Every listing call takes at least ``seconds``."""
        (self.folder / "delay").write_text(f"{seconds}\n")

    def calls(self) -> List[List[str]]:
        """Arguments of every listing call, in call order."""
        log = self.folder / "calls.log"
        if not log.exists():
            return []
        calls: List[List[str]] = []
        current: List[str] = []
        for line in log.read_text().splitlines():
            if line == "--end--":
                calls.append(current)
                current = []
            else:
                current.append(line)
        return calls

    def sectors_listed(self) -> List[int]:
        """Sector offset of every listing call (0 when ``-o`` was not passed)."""
        sectors = []
        for args in self.calls():
            sectors.append(int(args[args.index("-o") + 1]) if "-o" in args else 0)
        return sectors


def partition(
    index: int,
    sector: int,
    description: str = "Basic data partition",
    readable: bool = True,
    block_size: int = 512,
    length_sectors: int = 2048,
    encryption_type: str = "none",
) -> Dict[str, object]:
    """One entry as ``core.evidence_fs.list_ewf_partitions`` returns it."""
    return {
        "index": index,
        "addr": index + 3,
        "offset": sector * block_size,
        "length": length_sectors * block_size,
        "block_size": block_size,
        "description": description,
        "filesystem_readable": readable,
        "encryption_type": encryption_type,
        "root_file_count": 3 if readable else None,
    }
