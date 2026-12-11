"""
Image Carving Worker - Extraction Logic

Handles actual carving using foremost/scalpel tools.
Reuses logic from src/workers/carving_worker.py with extractor adaptations.
"""

from __future__ import annotations

import errno
import os
import shutil
import tempfile
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Any, Generator, Tuple

from extractors.callbacks import ExtractorCallbacks
from core.tool_registry import find_tool, tool_version
from core.logging import get_logger
from core.subprocess_env import clean_subprocess_env
from ..tool_calls import ERROR, ToolCallLog

LOGGER = get_logger("extractors._shared.carving.worker")

# ewfmount ends once the image is mounted (FUSE goes on in the background);
# one that has not ended by then is stopped, and the E01 is read directly
EWFMOUNT_TIMEOUT = 300  # seconds
FUSERMOUNT_TIMEOUT = 60  # seconds


@dataclass(slots=True)
class CarvedFile:
    """Metadata for a carved file."""
    path: Path
    md5: Optional[str] = None
    sha256: Optional[str] = None


@dataclass(slots=True)
class CarvingRunResult:
    """Result metadata for a carving run."""

    carved_files: List[Path]
    stdout: str
    stderr: str
    returncode: int
    command: List[str]
    input_source: str
    input_type: str
    audit_path: Optional[Path] = None
    # Every external program call of the run (ewfmount, the carver,
    # fusermount): ToolCall.record, in the order of the calls (#126)
    tool_calls: List[Dict[str, Any]] = field(default_factory=list)
    # Why a process_log row of a call could not be written
    notes: List[str] = field(default_factory=list)


def _text(value: Any) -> Optional[str]:
    """Output of a program as text (None when it wrote nothing)."""
    if value is None:
        return None
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return value or None


def _remove_mount_dir(
    fusermount_path: Optional[str], mount_dir: Path, tool_calls: ToolCallLog, *, unmounted: bool,
) -> None:
    """Remove the temporary mount folder. A folder that is still a mount
    (EBUSY), or the mount of a FUSE process that is gone (ENOTCONN, which
    ``os.path.ismount`` does not see), is unmounted first, unless that was
    just tried."""
    try:
        mount_dir.rmdir()
        return
    except OSError as exc:
        if unmounted or exc.errno not in (errno.EBUSY, errno.ENOTCONN):
            return
    _unmount(fusermount_path, mount_dir, tool_calls)
    try:
        mount_dir.rmdir()
    except OSError:
        pass


def _mount_e01(
    ewfmount_path: str, image: str, mount_dir: Path, tool_calls: ToolCallLog,
) -> bool:
    """Mount the E01 with ewfmount; True when ewfmount exited 0."""
    cmd = [ewfmount_path, str(image), str(mount_dir)]
    LOGGER.info("Mounting E01 for carving with %s: %s -> %s", ewfmount_path, image, mount_dir)
    call = tool_calls.start(
        "ewfmount", cmd, path=ewfmount_path, version=tool_version("ewfmount", ewfmount_path),
    )
    try:
        completed = subprocess.run(
            cmd,
            capture_output=True,
            check=False,
            timeout=EWFMOUNT_TIMEOUT,
            env=clean_subprocess_env(),
        )
    except subprocess.TimeoutExpired as exc:
        call.finish(
            exit_code=None, stderr=_text(exc.stderr), status=ERROR,
            details={"stopped": f"did not end within {EWFMOUNT_TIMEOUT} s and was stopped"},
        )
        LOGGER.error(
            "%s did not end within %d s; the E01 is read directly", ewfmount_path, EWFMOUNT_TIMEOUT,
        )
        return False
    except OSError as exc:
        # A custom path can be a folder or a file that cannot be executed:
        # the E01 is read directly, as after a failed mount
        call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
        LOGGER.error("ewfmount could not be started (%s): %s", ewfmount_path, exc)
        return False
    stderr = _text(completed.stderr)
    call.finish(exit_code=completed.returncode, stderr=stderr)
    if completed.returncode != 0:
        LOGGER.error(
            "Failed to mount E01 with %s (exit code %d): %s",
            ewfmount_path, completed.returncode, stderr or "",
        )
        return False
    return True


def _unmount(fusermount_path: Optional[str], mount_dir: Path, tool_calls: ToolCallLog) -> None:
    """Unmount ``mount_dir`` with fusermount; a failure is logged and recorded."""
    if not fusermount_path:
        LOGGER.warning("fusermount3 or fusermount not found; %s stays mounted", mount_dir)
        return
    cmd = [fusermount_path, "-u", str(mount_dir)]
    call = tool_calls.start(
        "fusermount", cmd, path=fusermount_path,
        version=tool_version("fusermount", fusermount_path),
    )
    try:
        completed = subprocess.run(
            cmd,
            capture_output=True,
            check=False,
            timeout=FUSERMOUNT_TIMEOUT,
            env=clean_subprocess_env(),
        )
    except subprocess.TimeoutExpired as exc:
        call.finish(
            exit_code=None, stderr=_text(exc.stderr), status=ERROR,
            details={"stopped": f"did not end within {FUSERMOUNT_TIMEOUT} s and was stopped"},
        )
        LOGGER.warning(
            "%s did not end within %d s; %s can stay mounted",
            fusermount_path, FUSERMOUNT_TIMEOUT, mount_dir,
        )
        return
    except OSError as exc:
        call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
        LOGGER.warning("%s could not be started (%s); %s stays mounted", fusermount_path, exc, mount_dir)
        return
    stderr = _text(completed.stderr)
    call.finish(exit_code=completed.returncode, stderr=stderr)
    if completed.returncode != 0:
        LOGGER.warning(
            "Unmounting %s with %s failed (exit code %d): %s; it stays mounted",
            mount_dir, fusermount_path, completed.returncode, stderr or "",
        )


@contextmanager
def _resolve_input_source(
    evidence_fs, tool_calls: Optional[ToolCallLog] = None,
) -> Generator[Tuple[str, str], None, None]:
    """
    Resolve the input source for carving, mounting E01s if necessary.

    An E01 is mounted with ewfmount and unmounted with fusermount when the
    caller is done; both calls are recorded by ``tool_calls`` (#126). When
    the mount fails, the E01 is read directly. An exception the caller
    raises is passed on as it is, after the unmount.

    Yields:
        (input_path, input_type)
    """
    if tool_calls is None:
        tool_calls = ToolCallLog.records_only()

    # Try mount point first (MountedFS)
    mount_root = getattr(evidence_fs, "mount_point", None)
    if isinstance(mount_root, (str, Path)) and Path(mount_root).exists():
        yield str(mount_root), "mount"
        return

    # Try E01 segments (PyEwfTskFS)
    ewf_paths = getattr(evidence_fs, "ewf_paths", None)
    if ewf_paths and isinstance(ewf_paths, (list, tuple)) and ewf_paths:
        # ewfmount and fusermount: the custom path of the Tools tab if it is
        # an absolute path that exists, else PATH (fusermount3 first)
        ewfmount_path = find_tool("ewfmount")
        if not ewfmount_path:
            LOGGER.warning("ewfmount not found. Foremost may fail on E01 files.")
            yield str(ewf_paths[0]), "ewf"
            return

        fusermount_path = find_tool("fusermount")
        temp_mount = Path(tempfile.mkdtemp(prefix="waba_ewf_"))
        if not _mount_e01(ewfmount_path, ewf_paths[0], temp_mount, tool_calls):
            # Nothing is unmounted unless an ewfmount that was stopped left
            # a mount behind
            unmounted = False
            if os.path.ismount(temp_mount):
                _unmount(fusermount_path, temp_mount, tool_calls)
                unmounted = True
            _remove_mount_dir(fusermount_path, temp_mount, tool_calls, unmounted=unmounted)
            # Fallback to direct E01; outside any handler, so an exception
            # the caller raises here is not taken for a failed mount
            yield str(ewf_paths[0]), "ewf"
            return

        try:
            # Find raw image (usually 'ewf1')
            raw_files = list(temp_mount.iterdir())
            if not raw_files:
                raise RuntimeError("ewfmount created empty directory")
            # Prefer 'ewf1' if present, else first file
            ewf1 = temp_mount / "ewf1"
            input_path = str(ewf1) if ewf1.exists() else str(raw_files[0])
            LOGGER.info("Using mounted raw image: %s", input_path)
            yield input_path, "ewf_mount"
        finally:
            _unmount(fusermount_path, temp_mount, tool_calls)
            _remove_mount_dir(fusermount_path, temp_mount, tool_calls, unmounted=True)
        return

    # Error if no source found
    fs_type = type(evidence_fs).__name__
    available_attrs = [attr for attr in dir(evidence_fs) if not attr.startswith('_')]
    LOGGER.error(
        "No valid input source for carving. Evidence filesystem type: %s, available attributes: %s",
        fs_type, available_attrs
    )
    raise ValueError(
        f"No valid input source for carving (evidence type: {fs_type}). "
        "Expected 'mount_point' (MountedFS) or 'ewf_paths' (PyEwfTskFS)."
    )


def _generate_config_file(path: Path, file_types: Dict[str, Any], tool: str):
    """Generate carving configuration file from file_types dict."""
    lines = []
    # Default size if not specified (10MB)
    default_size = "10000000"

    for name, conf in file_types.items():
        if not conf.get("enabled", True):
            continue

        ext = conf.get("extension", name)
        case = "y"
        size = str(conf.get("max_size", default_size))
        header = conf.get("header", "")
        footer = conf.get("footer", "")

        # Format: extension  case_sensitive  size  header  footer
        lines.append(f"{ext}\t{case}\t{size}\t{header}\t{footer}")

    path.write_text("\n".join(lines), encoding="utf-8")


# Default timeout: 12 hours (carving large forensic images can take many hours)
DEFAULT_CARVING_TIMEOUT = 12 * 60 * 60  # 43200 seconds


def run_carving_extraction(
    evidence_fs,
    output_dir: Path,
    carving_tool: str,
    tool_path: Path,
    callbacks: ExtractorCallbacks,
    config_file: Optional[Path] = None,
    file_types: Optional[Dict[str, Any]] = None,
    timeout: Optional[int] = None,
    tool_calls: Optional[ToolCallLog] = None,
    carver_version: Optional[str] = None,
) -> CarvingRunResult:
    """
    Run forensic carving tool on evidence image.

    Every external program call (ewfmount, the carver, fusermount) gets a
    process_log row through ``tool_calls`` (#126); the result has the
    records of the calls.

    Args:
        evidence_fs: Mounted evidence filesystem (PyEwfTskFS or MountedFS)
        output_dir: Directory to write carved files
        carving_tool: Tool name ("foremost" or "scalpel")
        tool_path: Path to carving tool executable
        callbacks: Progress callbacks
        config_file: Path to existing config file (optional)
        file_types: Dict of file type configs to generate config (optional)
        timeout: Timeout in seconds (default: 12 hours)
        tool_calls: The log of the run's program calls; None records them
            only in the result
        carver_version: Version of the carving tool, for its record

    Returns:
        CarvingRunResult with carved file paths and process metadata
    """
    if timeout is None:
        timeout = DEFAULT_CARVING_TIMEOUT
    if tool_calls is None:
        tool_calls = ToolCallLog.records_only()
    callbacks.on_step(f"Configuring {carving_tool}")

    with _resolve_input_source(evidence_fs, tool_calls) as (input_source, input_type):
        # Create output subdirectory for carved files
        carved_dir = output_dir / "carved"

        # Scalpel requires an empty output directory for forensic soundness
        # Clean existing carved directory if it exists
        if carved_dir.exists():
            LOGGER.info("Cleaning existing carved directory: %s", carved_dir)
            shutil.rmtree(carved_dir)
        carved_dir.mkdir(parents=True, exist_ok=True)

        # Prepare config file
        final_config_path = output_dir / "carver.conf"

        if config_file:
            import shutil
            shutil.copy2(config_file, final_config_path)
            LOGGER.info("Copied carving config from %s to %s", config_file, final_config_path)
        elif file_types:
            _generate_config_file(final_config_path, file_types, carving_tool)
            LOGGER.info("Generated carving config at %s", final_config_path)
        else:
            # Fallback to default if nothing provided (though caller should provide one)
            LOGGER.warning("No config provided, using tool defaults")
            final_config_path = None

        # Build command
        cmd = [str(tool_path)]

        # Add verbose flag for foremost
        if carving_tool == "foremost":
            cmd.append("-v")
            cmd.append("-q")  # Enable quick mode (sector alignment) to reduce false positives

        cmd.extend(["-o", str(carved_dir)])

        if final_config_path:
            cmd += ["-c", str(final_config_path)]
        cmd.append(input_source)

        timeout_hours = timeout / 3600
        callbacks.on_step(f"Running {carving_tool} (this may take several hours, timeout: {timeout_hours:.1f}h)")
        LOGGER.info("Running carving command: %s (timeout: %ds)", " ".join(cmd), timeout)

        # Execute carving tool; its row is written before it starts (#126)
        call = tool_calls.start(carving_tool, cmd, path=str(tool_path), version=carver_version)
        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",  # Handle non-utf8 output from tools
                check=False,
                timeout=timeout,
                env=clean_subprocess_env(),
            )

            if completed.returncode != 0:
                LOGGER.warning("Carving tool exited with code %d: %s", completed.returncode, completed.stderr)
                # Don't fail - some tools return non-zero even on partial success

            LOGGER.info("Carving complete (exit code %d)", completed.returncode)

        except subprocess.TimeoutExpired as exc:
            call.finish(
                exit_code=None, stderr=_text(exc.stderr), status=ERROR,
                details={"stopped": f"did not end within {timeout} s and was stopped"},
            )
            callbacks.on_error(f"Carving operation timed out after {timeout_hours:.1f} hours")
            raise RuntimeError(f"Carving operation timed out after {timeout_hours:.1f} hours")
        except OSError as exc:
            call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
            callbacks.on_error(f"Failed to execute {carving_tool}: {exc}")
            raise
        call.finish(exit_code=completed.returncode, stderr=completed.stderr or None)

        # Collect carved files
        callbacks.on_step("Collecting carved files")
        carved_files = _collect_carved_files(carved_dir)

        LOGGER.info("Collected %d carved files", len(carved_files))
        audit_path = carved_dir / "audit.txt"
        result = CarvingRunResult(
            carved_files=carved_files,
            stdout=completed.stdout or "",
            stderr=completed.stderr or "",
            returncode=completed.returncode,
            command=cmd,
            input_source=input_source,
            input_type=input_type,
            audit_path=audit_path if audit_path.exists() else None,
        )

    # After the unmount: the records include the fusermount call
    result.tool_calls = tool_calls.records()
    result.notes = list(tool_calls.notes)
    return result


def _collect_carved_files(carved_dir: Path) -> List[Path]:
    """
    Recursively collect all carved image files from output directory.

    Args:
        carved_dir: Directory where carver wrote output

    Returns:
        List of paths to carved files
    """
    files: List[Path] = []

    # Carving tools create subdirectories per file type (e.g., jpg/, png/)
    for path in carved_dir.rglob("*"):
        if path.is_file() and path.suffix.lower() in {".jpg", ".jpeg", ".png", ".gif", ".bmp", ".tiff", ".tif"}:
            files.append(path)

    return sorted(files)  # Deterministic ordering


def parse_foremost_audit(audit_path: Path) -> List[Dict[str, Any]]:
    """
    Parse foremost audit.txt entries (format).

    Format:
        <num>: <name(bs=512)> <size> <offset> <comment?>
    """
    import re

    if not audit_path.exists():
        return []

    entries: List[Dict[str, Any]] = []
    line_re = re.compile(r"^\s*(\d+):\s+(\S+)\s+(\d+)\s+(\d+)")

    for line in audit_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        match = line_re.match(line)
        if not match:
            continue
        _, name, size, offset = match.groups()
        entries.append(
            {
                "name": name,
                "size": int(size),
                "offset": int(offset),
                "comment": None,
            }
        )

    return entries
