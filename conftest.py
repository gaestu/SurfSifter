import os
import shutil
import tempfile
from pathlib import Path

import pytest

from core.database import init_db
from core.database import DatabaseManager

# Free space the memory-backed folder must have to be used for temporary files.
# A run of all tests needs far less (the folder of a passed test is removed at
# once, see tmp_path_retention_policy in pytest.ini); a container often has
# only 64 MB there.
_MEMORY_TEMP_MIN_FREE = 2 * 1024**3


def _use_memory_backed_temp_folder() -> None:
    """
    Put the temporary files of a test run on ``/dev/shm`` where that is possible.

    Most tests create SQLite databases in a temporary folder, and SQLite waits
    for the disk after every transaction: creating one evidence database takes
    about 1 s on a disk and 0.07 s in memory, and with parallel workers the
    disk is what the run waits for. ``TMPDIR`` covers ``tmp_path`` and the
    ``tempfile`` module, also in worker processes and in programs a test
    starts.

    Nothing is changed when ``TMPDIR`` or ``PYTEST_DEBUG_TEMPROOT`` is set
    (set ``TMPDIR=/tmp`` to run on the disk), where ``/dev/shm`` does not
    exist (Windows, macOS), where it has too little free space or where no
    program may be started from it (mounted ``noexec``).
    """
    if os.environ.get("TMPDIR") or os.environ.get("PYTEST_DEBUG_TEMPROOT"):
        return
    shm = Path("/dev/shm")
    try:
        if not shm.is_dir() or shutil.disk_usage(shm).free < _MEMORY_TEMP_MIN_FREE:
            return
        if os.statvfs(shm).f_flag & os.ST_NOEXEC:
            return  # some tests start a script they wrote to their temporary folder
        folder = shm / f"surfsifter-tests-{os.getuid()}"
        folder.mkdir(mode=0o700, exist_ok=True)
        if folder.is_symlink() or folder.stat().st_uid != os.getuid():
            return
    except OSError:
        return
    os.environ["TMPDIR"] = str(folder)
    tempfile.tempdir = None  # read TMPDIR again


_use_memory_backed_temp_folder()


@pytest.fixture(scope="session")
def e01_path() -> Path:
    """Provide the E01 path for tests that need real evidence."""
    env_path = os.environ.get("E01_PATH")
    path = Path(env_path) if env_path else Path("images/hackcase/4Dell Latitude CPi.E01")
    if not path.exists():
        pytest.skip(f"E01 evidence not found at {path}")
    return path


@pytest.fixture()
def case_folder(tmp_path: Path) -> Path:
    """Create a minimal case folder with case/evidence databases."""
    case_dir = tmp_path / "case_workspace"
    case_dir.mkdir(parents=True, exist_ok=True)

    case_db_path = case_dir / "CASE_TEST_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)

    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_TEST", "Test Case", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            """
            INSERT INTO evidences (case_id, label, source_path, added_at_utc)
            VALUES (?, ?, ?, ?)
            """,
            (1, "Test Evidence", "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    evidence_conn = manager.get_evidence_conn(1, label="Test Evidence")
    evidence_conn.close()
    manager.close_all()
    case_conn.close()

    return case_dir
