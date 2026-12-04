"""
File List extractor module.

Generates the file list of an E01 image with SleuthKit (fls) and writes it
to the evidence database. SleuthKit is required; there is no other source.
"""

import json
import uuid
from datetime import datetime, timezone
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
from .run_status import incomplete_text, partitions_with_missing_entries
from .ui import FileListStatusWidget

DIRECTORY_EVIDENCE_TITLE = "No file list is available for directory evidence"
DIRECTORY_EVIDENCE_DETAILS = (
    "The file list is generated with SleuthKit fls from an E01 image. "
    "fls reads a disk image, not a folder."
)


def _is_ewf_evidence(evidence_fs) -> bool:
    """True when the evidence is an EWF image that fls can read."""
    from core.evidence_fs import PyEwfTskFS
    return isinstance(evidence_fs, PyEwfTskFS)


class SystemFileListExtractor(BaseExtractor):
    """
    File List - generate the file list of an E01 image with SleuthKit fls.

    - Requires EWF evidence and SleuthKit fls
    - Uses SleuthKitFileListGenerator (writes directly to the database)
    - Runs fls on every partition of the image and keeps partition_index/inode
      per row, which the other extractors use to read a file
    - A partition without entries is named in the run log and in
      manifest.json, with the reason
    - An fls error ends the run as partial, except on a partition that
      pytsk3 could not open and that has no entries (run_status)
    - The automatic generation when an image is added runs this extractor,
      so both leave the same records (process_log, run log, manifest.json)
    - Directory evidence has no file list: fls reads a disk image, not a folder
    """

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="file_list",
            display_name="File List",
            description="Generate the file list of an E01 image with SleuthKit (fls)",
            category="system",
            requires_tools=[],  # fls is resolved by sleuthkit_utils (bundled or PATH)
            can_extract=True,   # fls generation, written directly to the database
            can_ingest=False    # nothing to ingest after the extraction
        )

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance (may be None in tests)."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.instance()
        except Exception:
            return None

    def _generate_run_id(self) -> str:
        """Generate run ID: {timestamp}_{uuid4}."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        unique_id = str(uuid.uuid4())[:8]
        return f"{timestamp}_{unique_id}"

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """
        The file list is generated from an E01 image with fls.

        Directory evidence is refused here, so a batch run lists File List
        as skipped with the reason. Evidence that is not mounted yet and a
        missing fls are reported by run_extraction as errors.
        """
        if evidence_fs is not None and not _is_ewf_evidence(evidence_fs):
            return False, f"{DIRECTORY_EVIDENCE_TITLE}. {DIRECTORY_EVIDENCE_DETAILS}"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """There is no ingestion phase: fls generation writes to the database."""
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
        3. The generator ignores rows that are already in the database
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
        Generate the file list with SleuthKit fls.

        Uses SleuthKitFileListGenerator to enumerate the files of every
        partition and writes them directly to the file_list table.
        Requires PyEwfTskFS evidence and fls (bundled or PATH).

        manifest.json is written for every generation that got as far as
        the generator: status "ok", "partial", "error" or "cancelled". After
        a cancellation or an error it names every partition, also the ones
        that were not listed completely.

        A run in which fls failed on a partition that can hold entries ends
        as "partial" (statistics and manifest.json) and returns True: the
        file list exists, but entries of that partition can be missing. An
        fls error on a partition that pytsk3 could not open and that has no
        entries (e.g. Microsoft reserved) does not count; it stays a warning.

        Args:
            evidence_fs: Evidence filesystem (PyEwfTskFS)
            output_dir: Output directory for manifest.json
            config: Configuration dict (evidence context from the application)
            callbacks: Progress/log callbacks

        Returns:
            True if the file list was generated (also partial), False otherwise
        """
        from .sleuthkit_generator import SleuthKitFileListGenerator

        # Statistics tracking
        collector = self._get_statistics_collector()
        run_id = self._generate_run_id()
        evidence_id = config.get("evidence_id")
        evidence_label = config.get("evidence_label", "")

        if evidence_fs is None:
            callbacks.on_error(
                "No evidence mounted",
                "Evidence filesystem not available. Load evidence before running."
            )
            return False

        callbacks.on_step("Checking fls availability")

        # Start statistics tracking
        if collector and evidence_id:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        if not _is_ewf_evidence(evidence_fs):
            callbacks.on_error(DIRECTORY_EVIDENCE_TITLE, DIRECTORY_EVIDENCE_DETAILS)
            if collector and evidence_id:
                collector.complete_run(self.metadata.name, evidence_id, "failed")
            return False

        if not get_sleuthkit_bin("fls"):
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
                    callbacks.on_log("Created database connection for fls generation", "debug")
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

        # Create generator
        callbacks.on_log(f"Creating SleuthKit generator with {len(evidence_fs.ewf_paths)} EWF paths", "info")
        generator = SleuthKitFileListGenerator(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            ewf_paths=evidence_fs.ewf_paths,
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

        Records the fls that ran (path and version), how the partitions were
        detected, and for every partition its entries, or the reason it has
        none or was not listed completely. incomplete_partitions names the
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
            "partition_detection": result.partition_detection,
            "partitions": result.partitions,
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
        No ingestion phase: fls generation writes to the database during
        extraction. Present because BaseExtractor requires the method.
        """
        callbacks.on_log(
            "File List has no ingestion phase; run the extraction to generate the file list",
            "info"
        )
        return {}
