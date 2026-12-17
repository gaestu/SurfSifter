"""
File List extractor module.

Generates the file list of the evidence and writes it to the evidence
database: with SleuthKit (fls) for an E01 image, and by walking the folder
for directory evidence. There is no other source; for an image SleuthKit is
required.
"""

import json
from pathlib import Path
from typing import Dict, Any, Optional
from PySide6.QtWidgets import QWidget

from ...base import BaseExtractor, ExtractorMetadata
from ...callbacks import ExtractorCallbacks
from .sleuthkit_utils import (
    SLEUTHKIT_REQUIRED_DETAILS,
    SLEUTHKIT_REQUIRED_TITLE,
    first_error_line,
    get_sleuthkit_bin,
)
from ..._shared.log_text import log_safe
from .run_status import (
    FOLDER_SOURCE,
    incomplete_text,
    left_out_text,
    partitions_with_missing_entries,
)
from .ui import FileListStatusWidget
from ..._shared.run_id import run_id_for
from ..._shared.tool_calls import ToolCallLog
from core.logging import get_logger

LOGGER = get_logger("extractors.system.file_list.extractor")

UNSUPPORTED_EVIDENCE_TITLE = "No file list is available for this evidence"
UNSUPPORTED_EVIDENCE_DETAILS = (
    "The file list is generated with SleuthKit fls from an E01 image, "
    "or by walking a folder. This evidence is neither."
)

# Entries of a kind named in the run log; manifest.json names up to
# folder_generator.MAX_LEFT_OUT_EXAMPLES, and counts all
_MAX_LEFT_OUT_IN_LOG = 20

# Note of manifest.json after an exception from the generation (#229): the
# generator handed over no record of the run
GENERATION_EXCEPTION_NOTE = (
    "The generation ended on an exception and handed over no record of the run: "
    "what was listed and how many entries this run added are not known. "
    "The entries written before the exception stay in the file list."
)


def generation_exception_text(exc: BaseException) -> str:
    """The reason of a run that ended on an exception: its type and its text."""
    text = str(exc)
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


def _is_ewf_evidence(evidence_fs) -> bool:
    """True when the evidence is an EWF image that fls can read."""
    from core.evidence_fs import PyEwfTskFS
    return isinstance(evidence_fs, PyEwfTskFS)


def _is_folder_evidence(evidence_fs) -> bool:
    """True when the evidence is a folder (directory evidence)."""
    from core.evidence_fs import MountedFS
    return isinstance(evidence_fs, MountedFS)


class SystemFileListExtractor(BaseExtractor):
    """
    File List - generate the file list of the evidence.

    E01 image:

    - Requires SleuthKit fls
    - Uses SleuthKitFileListGenerator (writes directly to the database)
    - Runs fls on every partition of the image and keeps partition_index/inode
      per row, which the other extractors use to read a file
    - A partition without entries is named in the run log and in
      manifest.json, with the reason
    - An fls error ends the run as partial, except on a partition that
      pytsk3 could not open and that has no entries (run_status)
    - The automatic generation when an image is added runs this extractor,
      so both leave the same records (process_log, run log, manifest.json)

    Directory evidence (a folder; issue #146):

    - fls reads a disk image, not a folder: the folder is walked instead
      (FolderFileListGenerator), and every regular file becomes a row
      without a partition number (-1), which the other extractors read from
      the folder itself
    - No link is followed, special files are not listed, and there are no
      deleted files and no inodes
    - The file times are stored only when the folder was added with the
      statement that they are the original times (folder_evidence_options),
      and the accessed time only for a folder on a read-only file system
    - A folder or entry that cannot be read, or a name that cannot be
      stored, ends the run as partial
    """

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="file_list",
            display_name="File List",
            description="Generate the file list: with SleuthKit (fls) for an E01 image, by a folder walk for a folder",
            category="system",
            requires_tools=[],  # fls is resolved by sleuthkit_utils (bundled or PATH)
            can_extract=True,   # written directly to the database
            can_ingest=False    # nothing to ingest after the extraction
        )

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance (may be None in tests)."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.instance()
        except Exception:
            return None

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """
        The file list is generated from an E01 image with fls, or from a
        folder by walking it.

        Evidence of another kind is refused here, so a batch run lists File
        List as skipped with the reason. Evidence that is not mounted yet
        and a missing fls are reported by run_extraction as errors.
        """
        if (
            evidence_fs is not None
            and not _is_ewf_evidence(evidence_fs)
            and not _is_folder_evidence(evidence_fs)
        ):
            return False, f"{UNSUPPORTED_EVIDENCE_TITLE}. {UNSUPPORTED_EVIDENCE_DETAILS}"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """There is no ingestion phase: the generation writes to the database."""
        return False, "File List writes to the database during extraction"

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """File List has no configuration options."""
        return None

    def get_status_widget(
        self,
        parent: QWidget,
        output_dir: Path,
        evidence_conn,
        evidence_id: int
    ) -> QWidget:
        """Return status widget showing the file list in the database."""
        return FileListStatusWidget(
            parent,
            output_dir,
            evidence_conn,
            evidence_id
        )

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """
        Return output directory for the file list manifest.

        Convention: {case_root}/evidences/{evidence_label}/file_list/
        """
        return case_root / "evidences" / evidence_label / "file_list"

    def has_existing_output(self, output_dir: Path) -> bool:
        """
        Check if output already exists.

        Always False because:
        1. The file list is written to the database, not to output files
        2. The UI must not prompt for overwrite (which deletes the directory)
        3. The generators ignore rows that are already in the database
        """
        return False

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Generate the file list: with SleuthKit fls for an E01 image, by a
        folder walk for directory evidence (_run_folder_walk).

        For an image, uses SleuthKitFileListGenerator to enumerate the files
        of every partition and writes them directly to the file_list table.
        Requires fls (bundled or PATH).

        manifest.json is written for every generation that got as far as
        the generator: status "ok", "partial", "error" or "cancelled". After
        a cancellation or an error that the generator reports it names every
        partition, also the ones that were not listed completely. An
        exception from the generator that is not a cancel ends the run as a
        failed generation (#229): manifest.json with status "error" and the
        type and text of the exception, without partition records (which
        partitions were listed is not known), the error through on_error,
        statistics "failed"; the rows written before it stay.

        A run in which fls failed on a partition that can hold entries ends
        as "partial" (statistics and manifest.json) and returns True: the
        file list exists, but entries of that partition can be missing. An
        fls error on a partition that pytsk3 could not open and that has no
        entries (e.g. Microsoft reserved) does not count; it stays a warning.

        Args:
            evidence_fs: Evidence filesystem (PyEwfTskFS or MountedFS)
            output_dir: Output directory for manifest.json
            config: Configuration dict (evidence context from the application)
            callbacks: Progress/log callbacks

        Returns:
            True if the file list was generated (also partial), False otherwise
        """
        from .sleuthkit_generator import SleuthKitFileListGenerator

        # Statistics tracking
        collector = self._get_statistics_collector()
        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id")
        evidence_label = config.get("evidence_label", "")

        if evidence_fs is None:
            callbacks.on_error(
                "No evidence mounted",
                "Evidence filesystem not available. Load evidence before running."
            )
            return False

        is_folder = _is_folder_evidence(evidence_fs)
        callbacks.on_step("Preparing the folder walk" if is_folder else "Checking fls availability")

        # Start statistics tracking
        if collector and evidence_id:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not is_folder and not _is_ewf_evidence(evidence_fs):
            callbacks.on_error(UNSUPPORTED_EVIDENCE_TITLE, UNSUPPORTED_EVIDENCE_DETAILS)
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "failed")
            return False

        if not is_folder and not get_sleuthkit_bin("fls"):
            callbacks.on_error(SLEUTHKIT_REQUIRED_TITLE, SLEUTHKIT_REQUIRED_DETAILS)
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "failed")
            return False

        # Get evidence connection from config or create one
        evidence_conn = config.get("evidence_conn")
        own_conn = False  # Track if we created the connection

        if not evidence_conn:
            # Try to get db_manager from config to create connection
            db_manager = config.get("db_manager")
            if db_manager and evidence_id and evidence_label:
                try:
                    evidence_conn = db_manager.get_evidence_conn(evidence_id, evidence_label)
                    own_conn = True
                    callbacks.on_log("Created database connection for the file list generation", "debug")
                except Exception as e:
                    callbacks.on_error(
                        "Database connection failed",
                        f"Could not connect to evidence database: {e}"
                    )
                    if collector and evidence_id:
                        collector.complete_run(self.metadata.name, evidence_id, "failed")
                    return False

        if not evidence_conn or not evidence_id:
            callbacks.on_error(
                "Missing context",
                "Evidence connection not provided by application.\n"
                "Ensure db_manager is available in config."
            )
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "failed")
            return False

        if is_folder:
            try:
                return self._run_folder_walk(
                    evidence_fs, output_dir, run_id, evidence_conn, evidence_id,
                    collector, callbacks,
                )
            finally:
                if own_conn and evidence_conn:
                    evidence_conn.close()

        # Create generator
        callbacks.on_log(f"Creating SleuthKit generator with {len(evidence_fs.ewf_paths)} EWF paths", "info")
        # One process_log row per fls call (#126), on the connection of the run
        tool_calls = ToolCallLog(
            lambda: (evidence_conn, False),
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            run_dir=output_dir,
        )
        generator = SleuthKitFileListGenerator(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            ewf_paths=evidence_fs.ewf_paths,
            tool_calls=tool_calls,
            # fls is ended on a cancel also while it writes nothing (#190)
            is_cancelled=callbacks.is_cancelled,
        )

        callbacks.on_log("Starting file list generation...", "info")
        callbacks.on_step("Generating file list from E01")

        def progress_cb(files: int, part_idx: int, msg: str):
            if callbacks.is_cancelled():
                raise InterruptedError("Generation cancelled by user")
            callbacks.on_step(f"Partition {part_idx}: {files:,} files")

        try:
            result = generator.generate(
                progress_callback=progress_cb,
                log_callback=callbacks.on_log,
            )
        except InterruptedError as exc:
            callbacks.on_log("Generation cancelled by user", "warning")
            # The rows written so far stay in the file list: record how far
            # the generation got, so the manifest belongs to this run
            partial = getattr(exc, "result", None)
            if partial is not None:
                self._log_warnings(partial, callbacks)
                self._write_manifest(output_dir, run_id, partial, "cancelled")
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "cancelled")
            if own_conn and evidence_conn:
                evidence_conn.close()
            return False
        except Exception as exc:
            # Not a cancel: the run ends as a failed generation ends (#229).
            # The rows written so far stay in the file list.
            # As abort_extraction (#153): the error is reported first, and
            # the statistics end and the connection is closed also when the
            # manifest cannot be written; an error of that write passes on.
            reason = generation_exception_text(exc)
            callbacks.on_error("Generation failed", reason)
            LOGGER.error("File list generation failed: %s", reason, exc_info=True)
            try:
                self._write_exception_manifest(output_dir, run_id, "fls_generation", reason)
            finally:
                if collector and evidence_id:
                    collector.complete_run(self.metadata.name, evidence_id, "failed")
                if own_conn and evidence_conn:
                    evidence_conn.close()
            return False

        # fls errors and partitions without entries, whatever the outcome
        self._log_warnings(result, callbacks)

        if not result.success:
            self._write_manifest(output_dir, run_id, result, "error")
            callbacks.on_error("Generation failed", result.error_message or "Unknown error")
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "failed")
            if own_conn and evidence_conn:
                evidence_conn.close()
            return False

        listed = sum(1 for part in result.partitions if part.get("listed"))
        callbacks.on_log(
            f"Added {result.total_files:,} entries in {result.duration_seconds:.1f}s; "
            f"{listed} of {result.partitions_processed} partition(s) are in the file list",
            "info"
        )

        incomplete = partitions_with_missing_entries(result.fls_errors, result.partitions)
        self._write_manifest(
            output_dir, run_id, result, "partial" if incomplete else "ok", incomplete
        )
        if incomplete:
            callbacks.on_log(
                "The file list is incomplete, entries can be missing: fls failed on "
                + incomplete_text(incomplete, result.partitions, result.fls_errors),
                "warning"
            )

        # Report completion with file count (fls writes directly to DB, so this is both discovered and ingested)
        if collector and evidence_id:
            collector.complete_run(
                self.metadata.name, evidence_id, "partial" if incomplete else "success",
                discovered={"files": result.total_files},
                ingested={"records": result.total_files}
            )

        # Close connection if we created it
        if own_conn and evidence_conn:
            evidence_conn.close()

        return True

    def _run_folder_walk(
        self,
        evidence_fs,
        output_dir: Path,
        run_id: str,
        evidence_conn,
        evidence_id: int,
        collector,
        callbacks: ExtractorCallbacks,
    ) -> bool:
        """
        Generate the file list of directory evidence by walking the folder.

        The outcomes are those of the fls generation: manifest.json with
        status "ok", "partial", "error" or "cancelled", and the same statistics
        status; also after an exception from the walk that is not a cancel.
        A run is partial when a folder or entry could not be read or a name
        could not be stored: files can then be missing from the list.
        Links that were not followed and special files are named, and do not
        change the status.

        Returns:
            True if the file list was generated (also partial), False otherwise
        """
        from .folder_generator import FolderFileListGenerator

        options = self._folder_options(evidence_conn, evidence_id, callbacks)
        store_file_times = bool(options and options.get("store_file_times"))
        folder = str(getattr(evidence_fs, "mount_point", ""))
        folder_info = self._folder_info(evidence_fs, folder, options, callbacks)
        store_accessed_time = False
        if store_file_times:
            store_accessed_time, reason = self._folder_accessed_time(evidence_fs, options)
            folder_info["accessed_time_reason"] = reason
            if not store_accessed_time:
                callbacks.on_log(
                    f"The accessed time is not stored: {reason}. "
                    "Reading updates the accessed time on such a file system.",
                    "info"
                )
        generator = FolderFileListGenerator(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            evidence_fs=evidence_fs,
            store_file_times=store_file_times,
            store_accessed_time=store_accessed_time,
        )

        callbacks.on_log("Starting file list generation...", "info")
        callbacks.on_step("Generating file list from the folder")

        def progress_cb(files: int, msg: str):
            if callbacks.is_cancelled():
                raise InterruptedError("Generation cancelled by user")
            callbacks.on_step(f"Folder: {files:,} files")

        try:
            result = generator.generate(
                progress_callback=progress_cb,
                log_callback=callbacks.on_log,
            )
        except InterruptedError as exc:
            callbacks.on_log("Generation cancelled by user", "warning")
            partial = getattr(exc, "result", None)
            if partial is not None:
                self._log_left_out(partial, callbacks)
                self._write_folder_manifest(output_dir, run_id, folder_info, partial, "cancelled")
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "cancelled")
            return False
        except Exception as exc:
            # Not a cancel: the run ends as a failed walk ends (#229). The
            # rows written so far stay in the file list.
            # As abort_extraction (#153): the error is reported first, and
            # the statistics end also when the manifest cannot be written; an
            # error of that write passes on. run_extraction closes the
            # connection it opened.
            reason = generation_exception_text(exc)
            callbacks.on_error("Generation failed", reason)
            LOGGER.error("File list generation failed: %s", reason, exc_info=True)
            try:
                self._write_exception_manifest(
                    output_dir, run_id, FOLDER_SOURCE, reason,
                    {
                        "accessed_time_reason": None,
                        **folder_info,
                        # As the generator records them (folder_generator)
                        "file_times": "stored" if store_file_times else "not_stored",
                        "accessed_time": (
                            "stored" if store_file_times and store_accessed_time else "not_stored"
                        ),
                        "links_followed": False,
                    },
                )
            finally:
                if collector and evidence_id:
                    collector.complete_run(self.metadata.name, evidence_id, "failed")
            return False

        self._log_left_out(result, callbacks)

        if not result.success:
            self._write_folder_manifest(output_dir, run_id, folder_info, result, "error")
            callbacks.on_error("Generation failed", result.error_message or "Unknown error")
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "failed")
            return False

        callbacks.on_log(
            f"Added {result.total_files:,} entries in {result.duration_seconds:.1f}s; "
            f"the file list has {result.entries:,} entries of the folder",
            "info"
        )

        incomplete = result.incomplete_kinds
        self._write_folder_manifest(
            output_dir, run_id, folder_info, result, "partial" if incomplete else "ok"
        )
        if incomplete:
            callbacks.on_log(
                "The file list is incomplete, entries can be missing: "
                + left_out_text(result.left_out, incomplete),
                "warning"
            )

        if collector and evidence_id:
            collector.complete_run(
                self.metadata.name, evidence_id, "partial" if incomplete else "success",
                discovered={"files": result.total_files},
                ingested={"records": result.total_files}
            )
        return True

    def _folder_options(
        self, evidence_conn, evidence_id: int, callbacks: ExtractorCallbacks
    ) -> Optional[dict]:
        """
        The record of how the folder was added (folder_evidence_options).

        It says whether the file times of the folder go into the file list.
        A folder without that record is listed without times: the times of
        a copied folder can be those of the copy.
        """
        from core.database.helpers.folder_evidence import get_folder_evidence_options

        try:
            options = get_folder_evidence_options(evidence_conn, evidence_id)
        except Exception as exc:
            callbacks.on_log(
                f"The options of the folder could not be read ({type(exc).__name__}); "
                "file times are not stored",
                "warning"
            )
            return None
        if options is None:
            callbacks.on_log(
                "The folder has no record of how it was added; file times are not stored",
                "info"
            )
        return options

    @staticmethod
    def _folder_accessed_time(evidence_fs, options: Optional[dict]) -> tuple[bool, str]:
        """
        Whether the accessed time of the files goes into the file list, and why.

        Only for a folder whose file times are stored, and only when the
        folder was on a read-only file system when it was added and is on
        one now. On any other file system the operating system updates the
        accessed time when a file or folder is read (also by SurfSifter),
        so the value found can be the time of that reading.

        Returns:
            (store, reason); the reason goes to the run log and manifest.json
        """
        if (options or {}).get("writable_when_added") is not False:
            return False, "the folder was not on a read-only file system when it was added"
        try:
            read_only = evidence_fs.on_read_only_file_system()
        except Exception:
            read_only = None
        if read_only is True:
            return True, "the folder is on a read-only file system, as it was when it was added"
        if read_only is False:
            return False, "the folder is not on a read-only file system"
        return False, "it is not known whether the folder is on a read-only file system"

    def _folder_info(
        self, evidence_fs, folder: str, options: Optional[dict], callbacks: ExtractorCallbacks
    ) -> Dict[str, Any]:
        """
        The folder of this run for manifest.json: the path of the evidence,
        the folder it resolves to now, and the one it resolved to when it
        was added.

        A link in the path of the evidence can be pointed elsewhere after
        the folder was added. The run then reads another folder; a warning
        in the run log says so, and manifest.json has both.
        """
        try:
            resolved = evidence_fs.resolved_mount_point()
        except Exception:
            resolved = ""
        when_added = (options or {}).get("resolved_folder")
        info: Dict[str, Any] = {
            "folder": folder,
            "folder_resolved": resolved or None,
            "folder_resolved_when_added": when_added,
            "folder_differs_from_added": bool(when_added and resolved and when_added != resolved),
        }
        if resolved and resolved != folder:
            callbacks.on_log(f"The folder resolves to {log_safe(resolved, limit=500)}", "info")
        if info["folder_differs_from_added"]:
            callbacks.on_log(
                "The folder of this evidence is not the folder that was added: it resolves to "
                f"{log_safe(resolved, limit=500)} now, and resolved to "
                f"{log_safe(when_added, limit=500)} when it was added",
                "warning"
            )
        return info

    def _log_left_out(self, result, callbacks: ExtractorCallbacks) -> None:
        """
        Write what the folder walk left out to the run log.

        One line per kind with its count, and the first entries of a kind by
        name. Paths and error texts come from the folder; they are escaped
        with log_safe() (manifest.json has them unchanged).
        """
        for kind in ("unreadable", "name", "link", "special"):
            record = (result.left_out or {}).get(kind) or {}
            count = record.get("count", 0)
            if not count:
                continue
            level = "warning" if kind in ("unreadable", "name") else "info"
            callbacks.on_log(
                "Folder walk: " + left_out_text(result.left_out, [kind], examples=0), level
            )
            examples = record.get("examples") or []
            for example in examples[:_MAX_LEFT_OUT_IN_LOG]:
                detail = log_safe(example.get("detail") or "", limit=200)
                callbacks.on_log(
                    f"  not listed ({kind}): {log_safe(example.get('path') or '', limit=300)}"
                    + (f" - {detail}" if detail else ""),
                    level
                )
            if count > min(len(examples), _MAX_LEFT_OUT_IN_LOG):
                callbacks.on_log(
                    f"  ... and {count - min(len(examples), _MAX_LEFT_OUT_IN_LOG):,} more; "
                    "see manifest.json",
                    level
                )

    def _write_folder_manifest(
        self,
        output_dir: Path,
        run_id: str,
        folder_info: Dict[str, Any],
        result,
        status: str,
    ) -> None:
        """
        Write manifest.json of a folder walk.

        Records the folder (as given, as it resolves now and as it resolved
        when it was added), whether the file times and the accessed time were
        stored (accessed_time_reason says why, when the file times are), the rows the
        run added (record_count is what a batch run puts into the
        process_log row), the entries of the folder in the file list, and
        what the walk left out, per kind with a count and the first entries.
        incomplete_kinds names the kinds that make the run partial.
        """
        output_dir.mkdir(parents=True, exist_ok=True)
        manifest = {
            "source": FOLDER_SOURCE,
            "run_id": run_id,
            "status": status,
            "error": result.error_message,
            "record_count": result.total_files,
            "total_files": result.total_files,
            "entries": result.entries,
            "files_seen": result.files_seen,
            "already_listed": result.already_listed,
            "duration_seconds": result.duration_seconds,
            "accessed_time_reason": None,
            **folder_info,
            "file_times": result.file_times,
            "accessed_time": result.accessed_time,
            "links_followed": False,
            "left_out": result.left_out,
            "incomplete_kinds": result.incomplete_kinds,
        }
        (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

    def _log_warnings(self, result, callbacks: ExtractorCallbacks) -> None:
        """
        Write the fls errors and the partitions without entries to the run log.

        Partition descriptions and fls error text come from the evidence;
        they are escaped with log_safe() (manifest.json has them unchanged).
        """
        for err in result.fls_errors:
            # First line of the error text of fls, if it wrote one
            error_line = first_error_line(err.get("stderr"))
            detail = f": {error_line}" if error_line else ""
            callbacks.on_log(
                f"fls warning: partition {err['partition']} ({err['pass_type']}) "
                f"exit code {err['exit_code']}{detail}",
                "warning"
            )

        for part in result.partitions:
            completed = part.get("completed", True)
            if part.get("listed") and completed:
                continue
            description = log_safe(part.get("description") or "no description", limit=80)
            if completed:
                what = "has no entries in the file list"
            else:
                what = f"is not listed completely ({part.get('entries', 0):,} entries)"
            callbacks.on_log(
                f"Partition {part['index']} ({description}) {what}: "
                f"{part.get('reason') or 'unknown reason'}",
                "warning"
            )

    def _write_manifest(
        self,
        output_dir: Path,
        run_id: str,
        result,
        status: str,
        incomplete_partitions: Optional[list] = None,
    ) -> None:
        """
        Write manifest.json: what the generation did, per partition.

        Records the fls that ran (path and version), every fls call (command,
        exit code, stderr and the id of its process_log row, #126), how the
        partitions were detected, and for every partition its entries, or
        the reason it has none or was not listed completely. incomplete_partitions names the
        partitions that make a run partial (fls failed, entries can be
        missing). record_count (the rows this run added) is what a batch run
        puts into the process_log row.
        """
        output_dir.mkdir(parents=True, exist_ok=True)
        manifest = {
            "source": "fls_generation",
            "run_id": run_id,
            "status": status,
            "error": result.error_message,
            "record_count": result.total_files,
            "total_files": result.total_files,
            "partitions_processed": result.partitions_processed,
            "duration_seconds": result.duration_seconds,
            "partition_stats": result.partition_stats,
            "fls_errors": result.fls_errors,
            "incomplete_partitions": list(incomplete_partitions or []),
            "tools": result.tools,
            "fls_calls": result.fls_calls,
            "partition_detection": result.partition_detection,
            "partitions": result.partitions,
            "notes": result.notes,
        }
        (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

    def _write_exception_manifest(
        self,
        output_dir: Path,
        run_id: str,
        source: str,
        reason: str,
        known: Optional[Dict[str, Any]] = None,
    ) -> None:
        """
        Write manifest.json of a generation that ended on an exception (#229).

        The generator handed over no result, so the manifest has the status
        "error", the reason (type and text of the exception) and a note that
        says what is not known. It has no partition records, no counts and
        no record of what a folder walk left out. ``known``: what the
        extractor knows of the run without the generator (for a folder: the
        folder and whether the file times are stored).
        """
        output_dir.mkdir(parents=True, exist_ok=True)
        manifest = {
            "source": source,
            "run_id": run_id,
            "status": "error",
            "error": reason,
            **(known or {}),
            "notes": [GENERATION_EXCEPTION_NOTE],
        }
        (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        No ingestion phase: the generation writes to the database during
        extraction. Present because BaseExtractor requires the method.
        """
        callbacks.on_log(
            "File List has no ingestion phase; run the extraction to generate the file list",
            "info"
        )
        return {}
