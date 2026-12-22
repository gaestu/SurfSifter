"""An evidence of two partitions with Firefox profiles, for the tests of #6 and #4."""
from __future__ import annotations

from pathlib import Path

from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    patch_open_ewf_partition,
    write_file,
)

ROAMING = "Users/alice/AppData/Roaming/Mozilla/Firefox"


def ini_text(*paths: str, relative: bool = False) -> bytes:
    """A profiles.ini that names ``paths``, as Firefox writes it."""
    return "\r\n".join(
        f"[Profile{number}]\r\nName=p{number}\r\nIsRelative={int(relative)}\r\nPath={path}\r\n"
        for number, path in enumerate(paths)
    ).encode()


class FirefoxEvidence:
    """Partitions as folders, with a file list; partition 1 is the open one."""

    def __init__(self, conn, evidence_id: int, tmp_path: Path, monkeypatch) -> None:
        self.conn = conn
        self.evidence_id = evidence_id
        self.roots = {index: tmp_path / f"partition{index}" for index in (1, 2)}
        for root in self.roots.values():
            root.mkdir()
        patch_open_ewf_partition(monkeypatch, self.roots)
        self.fs = PartitionFS(self.roots[1], 1, EWF_PATHS)

    def add(self, path: str, content: bytes = b"x" * 64, partition: int = 1, *, slash: bool = True, **row) -> None:
        write_file(self.roots[partition], path, content)
        add_to_file_list(self.conn, self.evidence_id, f"/{path}" if slash else path, partition, **row)
