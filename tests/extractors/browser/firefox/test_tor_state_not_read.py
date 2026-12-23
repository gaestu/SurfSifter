"""Tor State: a file that cannot be read is an error, not ``ok`` (#233)."""
from __future__ import annotations

from pathlib import Path

import pytest

from extractors.browser.firefox.tor_state import FirefoxTorStateExtractor
from tests.fixtures.files_not_read import not_read_run  # noqa: F401 - not_read_run is a fixture

DATA = "/Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Tor"
TORRC, STATE, CERTS = f"{DATA}/torrc", f"{DATA}/state", f"{DATA}/cached-certs"
FILES = {TORRC: ("torrc", b"SocksPort 9150\n"), STATE: ("state", b"TorVersion Tor 0.4.8\nDormant 0\n"),
         CERTS: ("cached", b"dir-key-certificate-version 3\n")}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxTorStateExtractor())

    def files(**contents):
        entries = []
        for path, (file_type, content) in FILES.items():
            copy = run.output_dir / Path(path).name
            copy.write_bytes(contents.get(file_type, content))
            entries.append({"extracted_path": copy.name, "logical_path": path, "file_type": file_type, "browser": "tor"})
        run.manifest(*entries)

    run.files = files
    return run


def _counts(run) -> tuple:
    return tuple(run.rows(f"SELECT COUNT(*) FROM {table}")[0][0] for table in ("browser_config", "tor_state"))


def test_files_without_a_fault(run):
    run.files()
    run.ingest()
    assert run.statuses == ("success", "success") and run.result.counts["failed_files"] == 0
    assert run.run_log_warnings == [] and run.log.errors == [] and run.processing_log == []
    assert {status for status, _ in run.inventory.values()} == {"ok"}
    assert _counts(run) == (1, 2)


@pytest.mark.parametrize("path, counts", [(TORRC, (0, 2)), (STATE, (1, 0)), (CERTS, (1, 2))])
def test_a_copy_that_cannot_be_read(run, monkeypatch, path, counts):
    """Up to v0.5.1-beta the inventory row said ``ok`` for the first two."""
    run.files()
    name = Path(path).name

    def refuse(read):
        def method(self, *args, **kwargs):
            if self.name == name:
                raise OSError("input/output error")
            return read(self, *args, **kwargs)
        return method

    monkeypatch.setattr(Path, "read_text", refuse(Path.read_text))
    monkeypatch.setattr(Path, "read_bytes", refuse(Path.read_bytes))
    run.ingest()
    [error] = run.log.errors
    assert path in error and name in error and "input/output error" in error
    assert run.inventory[path] == ("error", "input/output error")
    assert [status for other, (status, _) in run.inventory.items() if other != path] == ["ok", "ok"]
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert _counts(run) == counts


def test_a_write_that_fails_takes_back_the_rows_of_its_file(run):
    run.files()
    run.evidence_db.execute(
        "CREATE TEMP TRIGGER fail BEFORE INSERT ON main.tor_state WHEN NEW.state_key = 'Dormant' "
        "BEGIN SELECT RAISE(ABORT, 'rejected by test'); END"
    )
    run.ingest()
    assert _counts(run) == (1, 0)
    assert run.inventory[STATE] == ("error", "rejected by test")


def test_a_state_file_of_zero_bytes_is_no_fault(run):
    """It stays as it is: what the file held is not there any more."""
    run.files(state=b"\x00" * 100)
    run.ingest()
    assert run.statuses == ("success", "success")
    assert run.inventory[STATE][0] == "ok"


def test_a_line_of_blanks_is_read_in_a_moment(run):
    """Looking for the comment took hours: the time grew with the square of the blanks."""
    run.files(torrc=b"SocksPort 1" + b" " * 3_000_000 + b"x#y\nControlPort 2  \t # a comment\n")
    run.ingest()
    assert run.inventory[TORRC][0] == "ok"
    assert run.rows("SELECT config_value FROM browser_config WHERE config_key = 'ControlPort'") == [("2",)]


def test_a_small_file_does_not_give_millions_of_rows(run):
    run.files(state=b"a\n" * 500_000)
    run.ingest()
    status, note = run.inventory[STATE]
    assert status == "partial"
    assert note.startswith("state entries: ") and "line(s) not read, the first: ValueError: " in note
    # What there is to say about the file stays in the note
    assert '"entry_count": 1' in note
    assert run.result.counts["failed_files"] == 1
