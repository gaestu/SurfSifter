"""bulk_extractor modular extractor implementation."""

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, Optional, List
from urllib.parse import urlparse
import os

from PySide6.QtWidgets import QWidget

from ...base import BaseExtractor, ExtractorMetadata, ExtractorCallbacks
from core.tool_discovery import discover_tools
from core.logging import get_logger
from core.database import TABLE_SCHEMAS, insert_rows
from core.database.helpers import write_transaction
from core.manifest import validate_image_carving_manifest, ManifestValidationError
from extractors._shared.carving.processor import ParallelImageProcessor, report_given_up
from extractors._shared.carving.enrichment import ingest_with_enrichment
from extractors._shared.extracted_files_audit import record_carved_files
from extractors._shared.extracted_paths import stored_path
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import mark_run_cancelled, write_error_manifest
from extractors._shared.run_id import is_run_id, run_id_for
from extractors._shared.carving.common import (
    image_manifest_tool_fields,
    read_extraction_info,
    write_extraction_info,
)
from extractors._shared.tool_calls import ToolCallLog, run_streamed

LOGGER = get_logger("extractors.bulk_extractor")

# Default scanners - all enabled by default to match config widget UI
DEFAULT_SCANNERS = ["email", "accts"]  # email produces url.txt, accts produces telephone.txt etc.
DEFAULT_CARVE_IMAGES = True  # Enable jpeg_carve by default

# Mapping of bulk_extractor output files to artifact types
BULK_EXTRACTOR_OUTPUT_FILES = {
    "url.txt": "url",
    "email.txt": "email",
    "domain.txt": "domain",
    "ip.txt": "ip",
    "telephone.txt": "telephone",
    "ccn.txt": "ccn",
    "bitcoin.txt": "bitcoin",
    "ether.txt": "ether",
}


class BulkExtractorExtractor(BaseExtractor):
    """
    bulk_extractor forensic tool extractor.

    Dual-phase workflow:
    1. Extraction: Run bulk_extractor subprocess (slow, can run overnight)
       - Produces url.txt, email.txt, ip.txt, etc.
       - No database writes, just file generation

    2. Ingestion: Parse output files and load into database (fast, selective)
       - User can choose which artifacts to import
       - Can be re-run with different filters without re-extracting

    Configuration:
        - scanners: List of scanner names (default: ["email"] for URLs-only)
        - num_threads: Thread count (default: auto-detect)
        - output_reuse_policy: "overwrite" | "reuse" | "skip"
    """

    has_configuration = True

    # Tables the ingestion can write; its earlier rows there are replaced
    # (#155). ``extracted_files``: the list of the carved pictures is written
    # by the ingestion (with a new run id each time), so it is replaced too.
    ingestion_tables = (
        "bitcoin_addresses",
        "domains",
        "emails",
        "ethereum_addresses",
        "ip_addresses",
        "telephone_numbers",
        "urls",
        "image_discoveries",
        "extracted_files",
    )

    # The table of each artifact type an ingestion can be set to import
    _TABLE_OF_ARTIFACT_TYPE = {
        "url": "urls",
        "email": "emails",
        "domain": "domains",
        "ip": "ip_addresses",
        "bitcoin": "bitcoin_addresses",
        "ether": "ethereum_addresses",
        "telephone": "telephone_numbers",
    }

    def ingestion_tables_for(self, config: Dict[str, Any]) -> tuple:
        """Only what this ingestion is set to import is replaced.

        The earlier rows of an artifact type that is not imported this time
        stay, and so do the earlier pictures when pictures are not imported.
        """
        tables = [
            self._TABLE_OF_ARTIFACT_TYPE[artifact_type]
            for artifact_type in config.get("artifact_types", ["url"])
            if artifact_type in self._TABLE_OF_ARTIFACT_TYPE
        ]
        if config.get("carve_images", DEFAULT_CARVE_IMAGES):
            tables += ["image_discoveries", "extracted_files"]
        return tuple(dict.fromkeys(tables))

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="bulk_extractor",
            display_name="bulk_extractor (URLs, Emails, IPs)",
            description="Forensic bulk data extraction using bulk_extractor tool",
            category="forensic",
            requires_tools=["bulk_extractor"],
            can_extract=True,   # Run bulk_extractor subprocess
            can_ingest=True     # Parse output files into database
        )

    def can_run_extraction(self, evidence_source_path: Path) -> tuple[bool, str]:
        """
        Check if bulk_extractor tool is available and evidence source exists.

        Args:
            evidence_source_path: Path to E01/EWF file or evidence source

        Returns:
            (can_run, reason) tuple
        """
        # Check if tool is available first (allows tests to run without evidence)
        tools = discover_tools()
        tool = tools.get("bulk_extractor")

        if not tool or not tool.available:
            return False, "bulk_extractor not installed or not in PATH"

        # Check if evidence source exists (None is acceptable for tests)
        if evidence_source_path is None:
            return False, "No evidence source specified"

        if not evidence_source_path.exists():
            return False, f"Evidence source not found: {evidence_source_path}"

        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if bulk_extractor output files exist."""
        if not output_dir.exists():
            return False, "Output directory does not exist"

        # Check for at least one recognizable output file
        output_files = list(output_dir.glob("*.txt"))
        recognized = [f for f in output_files if f.name in BULK_EXTRACTOR_OUTPUT_FILES]

        if not recognized:
            return False, "No bulk_extractor output files found (e.g., url.txt, email.txt)"

        return True, ""

    def output_run_id(self, output_dir: Path) -> Optional[str]:
        """The run id in ``extraction_info.json`` (issue #168); None for
        output of an earlier version, which wrote none."""
        run_id = read_extraction_info(output_dir).get("run_id")
        return run_id if is_run_id(run_id) else None

    def has_existing_output(self, output_dir: Path) -> bool:
        """
        Check if output directory has existing bulk_extractor output files.

        Args:
            output_dir: Output directory to check

        Returns:
            True if output files exist, False otherwise
        """
        if not output_dir.exists():
            return False

        output_files = list(output_dir.glob("*.txt"))
        recognized = [f for f in output_files if f.name in BULK_EXTRACTOR_OUTPUT_FILES]

        return len(recognized) > 0

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """Return config widget for scanner selection and thread count."""
        from .config_widget import BulkExtractorConfigWidget
        return BulkExtractorConfigWidget(parent)

    def get_output_dir(self, case_root: Path, evidence_label: str, config: Optional[Dict[str, Any]] = None) -> Path:
        """
        Return output directory for bulk_extractor files.

        Convention: {case_root}/evidences/{evidence_label}/bulk_extractor/
        """
        return case_root / "evidences" / evidence_label / "bulk_extractor"

    def run_extraction(
        self,
        evidence_source_path: Path,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Run bulk_extractor subprocess to generate output files.

        This is the "extraction" phase - runs the tool, no database writes.
        Can take hours for large images.

        Args:
            evidence_source_path: Path to E01/EWF file or evidence source
            output_dir: Output directory for bulk_extractor files
            config: Configuration dict with:
                - scanners: List[str] (default: ["email"])
                - num_threads: int (default: auto-detect)
                - output_reuse_policy: str (default: "reuse")
            callbacks: Progress/log callbacks

        Returns:
            True if successful, False otherwise
        """
        callbacks.on_step("Preparing bulk_extractor extraction")

        # Start statistics tracking (may be None in tests)
        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        run_id = run_id_for(config)
        config["run_id"] = run_id
        stats = StatisticsCollector.instance()
        if stats:
            stats.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Get config
        scanners = config.get("scanners", DEFAULT_SCANNERS)
        carve_images = config.get("carve_images", DEFAULT_CARVE_IMAGES)
        num_threads = config.get("num_threads")
        reuse_policy = config.get("output_reuse_policy", "reuse")

        # Auto-detect threading
        if num_threads is None:
            cpu_count = os.cpu_count() or 4
            num_threads = max(1, min(cpu_count - 2, 16))

        callbacks.on_log(f"Configuration: {num_threads} threads, scanners: {', '.join(scanners)}", "info")

        # Check output reuse policy
        if output_dir.exists() and reuse_policy == "reuse":
            # Check for existing output
            output_files = list(output_dir.glob("*.txt"))
            recognized = [f for f in output_files if f.name in BULK_EXTRACTOR_OUTPUT_FILES]

            if recognized:
                callbacks.on_log(
                    f"✓ Reusing existing bulk_extractor output ({len(recognized)} files found)",
                    "info"
                )
                callbacks.on_step("Using existing output (reuse policy)")
                if stats:
                    stats.complete_run(self.metadata.name, evidence_id, "skipped")
                return True

        # Prepare output directory — bulk_extractor creates the leaf directory
        # itself and refuses to run if it already exists.
        if output_dir.exists():
            if reuse_policy == "overwrite":
                callbacks.on_log("Removing existing output directory", "warning")
            else:
                callbacks.on_log("Removing stale output directory (no reusable output found)", "info")
            import shutil
            shutil.rmtree(output_dir)

        # Create parent directories only; let bulk_extractor create the leaf
        output_dir.parent.mkdir(parents=True, exist_ok=True)

        # Get tool (fresh probe: the version recorded is the one that runs)
        tools = discover_tools(refresh=True)
        tool = tools.get("bulk_extractor")
        if not tool or not tool.available:
            callbacks.on_error("bulk_extractor not available", "Tool not found in PATH")
            if stats:
                stats.complete_run(self.metadata.name, evidence_id, "failed", error="Tool not available")
            return False

        # Use evidence source path directly (bulk_extractor can read E01 files)
        input_path = str(evidence_source_path)
        callbacks.on_log(f"Input: {input_path}", "info")

        # Build scanner args
        scanner_args = []
        if scanners:
            scanner_args.append("-x")
            scanner_args.append("all")
            for scanner in scanners:
                scanner_args.extend(["-e", scanner])
        if carve_images:
            # bulk_extractor 2.1.1 doesn’t have a dedicated jpeg scanner; use exif + jpeg_carve_mode.
            if "exif" not in scanners:
                scanners.append("exif")
                scanner_args.extend(["-e", "exif"])
            scanner_args.extend(["-S", "jpeg_carve_mode=2"])

        cmd = [
            str(tool.path),
            "-j", str(num_threads),
            "-o", str(output_dir),
            *scanner_args,
            input_path,
        ]
        callbacks.on_log(f"Running: {' '.join(cmd)}", "info")
        callbacks.on_step(f"Running bulk_extractor ({num_threads} threads)")

        # The process_log row of the call, written before it starts (#126)
        tool_calls = ToolCallLog.for_run(
            config,
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            run_dir=output_dir,
        )
        call = tool_calls.start(
            "bulk_extractor", cmd, path=str(tool.path), version=tool.version,
        )
        started_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()

        def record_call() -> None:
            """extraction_info.json: the run id of this output (#168) and the
            record of the call (#126), for every outcome of the call, so that
            output left by a failed or cancelled call is not taken for
            output of an earlier version"""
            write_extraction_info(output_dir, {
                "run_id": run_id,
                "extractor": self.metadata.name,
                "started_at": started_at,
                "finished_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
                "tool_call": call.record(),
                "notes": list(tool_calls.notes),
            })

        def write_cancelled_manifest() -> None:
            """manifest.json of a call ended after Cancel (#190): its output
            is incomplete, so it is neither reused nor ingested.
            run_streamed has waited for the program, so it writes no more
            files after this. The record of the call is in
            extraction_info.json. A failure is logged; the worker then marks
            the output itself."""
            try:
                mark_run_cancelled(
                    output_dir,
                    "bulk_extractor was ended after Cancel; its output files are incomplete",
                    extractor_name=self.metadata.name,
                    run_id=run_id,
                )
            except OSError as exc:
                LOGGER.warning("Failed to write the manifest of the cancelled run: %s", exc)
                callbacks.on_log(f"The manifest of the cancelled run could not be written: {exc}", "warning")

        def write_failed_manifest(reason: str) -> None:
            """manifest.json of a call that failed (#190): what it wrote is
            incomplete, so it is neither reused nor ingested. A failure is
            logged."""
            try:
                write_error_manifest(
                    output_dir, reason, extractor_name=self.metadata.name, run_id=run_id,
                )
            except OSError as exc:
                LOGGER.warning("Failed to write the manifest of the failed run: %s", exc)
                callbacks.on_log(f"The manifest of the failed run could not be written: {exc}", "warning")

        def on_line(line: str) -> None:
            if "Offset" in line and "%" in line:
                import re
                match = re.search(r'Offset\\s+(\\d+)([KMG]?B)\\s+\\((\\d+(?:\\.\\d+)?)%\\)', line)
                if match:
                    percent = float(match.group(3))
                    callbacks.on_progress(int(percent), 100, f"Processing... {percent:.1f}%")
            callbacks.on_log(line.strip(), "debug")

        # Set once the outcome of the call is decided (cancelled, failed or
        # complete): an error after that, for example of the statistics,
        # leaves the manifest of the call as it is (#190)
        call_outcome_known = False
        try:
            try:
                ended = run_streamed(call, on_line=on_line, is_cancelled=callbacks.is_cancelled)
            except Exception:
                if call.exit_code is not None or output_dir.exists():
                    record_call()
                raise
            record_call()
            if ended.cancelled:
                call_outcome_known = True
                callbacks.on_log("bulk_extractor cancelled by user", "warning")
                write_cancelled_manifest()
                if stats:
                    stats.complete_run(self.metadata.name, evidence_id, "cancelled")
                return False
            exit_code = ended.exit_code
            stderr_str = ended.stderr
            duration = ended.duration_seconds
            if exit_code != 0:
                log_path = output_dir / "bulk_extractor_stderr.log"
                try:
                    log_path.write_text(stderr_str or "", encoding="utf-8")
                except Exception:
                    pass
                callbacks.on_error(
                    f"bulk_extractor failed with exit code {exit_code}",
                    stderr_str
                )
                call_outcome_known = True
                write_failed_manifest(f"bulk_extractor failed with exit code {exit_code}")
                if stats:
                    stats.complete_run(self.metadata.name, evidence_id, "failed", error=f"Exit code {exit_code}")
                return False
            call_outcome_known = True
            callbacks.on_log(
                f"✓ bulk_extractor completed in {duration:.1f}s",
                "info"
            )
            output_files = list(output_dir.glob("*.txt"))
            recognized = [f for f in output_files if f.name in BULK_EXTRACTOR_OUTPUT_FILES]
            callbacks.on_log(f"Generated {len(recognized)} artifact files", "info")

            # Report discovered files and complete extraction phase
            # Ingestion will continue_run() to add ingested counts
            if stats:
                stats.complete_run(
                    self.metadata.name,
                    evidence_id,
                    "success",
                    discovered={"files": len(recognized)}
                )
            return True
        except Exception as e:
            callbacks.on_error(f"Extraction failed: {e}", str(e))
            if output_dir.exists() and not call_outcome_known:
                # What the call left is incomplete (#190)
                write_failed_manifest(f"Extraction failed: {type(e).__name__}: {e}")
            if stats:
                stats.complete_run(self.metadata.name, evidence_id, "failed", error=str(e))
            return False

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        Parse bulk_extractor output files and load into database.

        This is the "ingestion" phase - reads files, writes to DB.
        Fast and can be re-run with different filters.

        Args:
            output_dir: Output directory with bulk_extractor files
            evidence_conn: SQLite connection to evidence database
            evidence_id: Evidence ID
            config: Configuration dict with:
                - artifact_types: List[str] (which artifacts to import)
            callbacks: Progress/log callbacks

        The rows of earlier ingestions of the extractor are deleted by the
        ingestion frame before this runs (#155), whatever artifact types
        they had.

        Returns:
            Dict with counts per artifact type: {"urls": 123, "emails": 45, ...}
        """
        callbacks.on_step("Checking existing data")

        # Continue statistics tracking from extraction phase (unified card)
        # This continues the same run started during extraction, preserving discovered counts
        evidence_label = config.get("evidence_label", "")
        run_id = run_id_for(config)
        config["run_id"] = run_id
        stats = StatisticsCollector.instance()
        if stats:
            # Use continue_run to preserve extraction stats in the same card
            stats.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        # Get artifact types to import from config
        artifact_types = config.get("artifact_types", ["url"])  # Default: URLs only

        # Determine total phases for progress
        carve_images = config.get("carve_images", DEFAULT_CARVE_IMAGES)
        has_carved_images = bool(self._detect_carved_images(output_dir))
        total_phases = 2 + (1 if carve_images and has_carved_images else 0)

        callbacks.on_step(f"Phase 1/{total_phases}: Parsing bulk_extractor output files")
        callbacks.on_log(f"Importing artifact types: {', '.join(artifact_types)}", "info")

        results = {}

        # Import each artifact type
        for artifact_type in artifact_types:
            if callbacks.is_cancelled():
                callbacks.on_log("Ingestion cancelled by user", "warning")
                return results

            # Find corresponding output file
            output_file = None
            for filename, file_type in BULK_EXTRACTOR_OUTPUT_FILES.items():
                if file_type == artifact_type:
                    output_file = output_dir / filename
                    break

            if not output_file or not output_file.exists():
                callbacks.on_log(f"⚠️ No output file for {artifact_type}", "warning")
                continue

            callbacks.on_step(f"Phase 1/{total_phases}: Importing {artifact_type} from {output_file.name}")
            callbacks.on_log(f"📄 Reading {output_file.name} ({output_file.stat().st_size:,} bytes)", "info")

            # Parse file and import
            count = self._import_artifact_file(
                output_file,
                artifact_type,
                evidence_conn,
                evidence_id,
                run_id,
                callbacks
            )

            results[artifact_type] = count
            callbacks.on_log(f"✅ Successfully imported {count:,} {artifact_type} entries to database", "info")

        callbacks.on_step(f"Phase 2/{total_phases}: Finalizing artifacts")
        callbacks.on_log(f"Artifact ingestion complete: {sum(results.values()):,} total", "info")

        # Phase 3: Ingest carved images (if enabled and available)
        if carve_images and has_carved_images:
            callbacks.on_step(f"Phase 3/{total_phases}: Processing carved images")
            image_stats = self._ingest_carved_images(
                output_dir, evidence_conn, evidence_id, config, callbacks
            )
            results["images"] = image_stats
        elif carve_images and not has_carved_images:
            callbacks.on_log("No carved images found (jpeg_carved/ directory missing or empty)", "info")

        total_records = sum(v if isinstance(v, int) else v.get('inserted', 0) for v in results.values())
        callbacks.on_log(f"🎉 Ingestion complete! Total artifacts: {total_records:,}", "info")

        # Report detailed ingestion stats to unified card
        if stats:
            # Build ingested counts dict with breakdown by artifact type
            ingested_counts = {}
            for artifact_type, count in results.items():
                if isinstance(count, int):
                    ingested_counts[artifact_type] = count
                elif isinstance(count, dict):
                    # Image stats come as dict with 'inserted', 'enriched', etc.
                    ingested_counts["images"] = count.get("inserted", 0)

            stats.complete_run(
                self.metadata.name,
                evidence_id,
                "success",
                ingested=ingested_counts
            )
        return results

    def _detect_carved_images(self, output_dir: Path) -> List[Path]:
        """
        Detect carved images from bulk_extractor output.

        Checks for jpeg_carved/, jpeg/, or images/ subdirectories and returns
        all image files found.

        Args:
            output_dir: bulk_extractor output directory

        Returns:
            Sorted list of image file paths
        """
        candidates = []
        for name in ("jpeg_carved", "jpeg", "images"):
            root = output_dir / name
            if root.exists():
                candidates.extend(
                    p for p in root.rglob("*")
                    if p.is_file() and p.suffix.lower() in {".jpg", ".jpeg", ".png", ".gif", ".webp"}
                )
        return sorted(candidates)

    def _ingest_carved_images(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, int]:
        """
        Ingest carved images from bulk_extractor jpeg_carve output.

        Processes images with ParallelImageProcessor (phash, EXIF, size) and
        ingests via ingest_with_enrichment for SHA256 deduplication.

        Args:
            output_dir: bulk_extractor output directory
            evidence_conn: Evidence database connection
            evidence_id: Evidence ID
            config: Extractor configuration
            callbacks: Progress callbacks

        Returns:
            Dict with ingestion stats: {"inserted": N, "enriched": M, "errors": E}
        """
        image_files = self._detect_carved_images(output_dir)
        if not image_files:
            callbacks.on_log("No carved images found", "info")
            return {"inserted": 0, "enriched": 0, "errors": 0}

        callbacks.on_log(f"Processing {len(image_files)} carved images", "info")

        enable_parallel = config.get("enable_parallel", True)
        processor = ParallelImageProcessor(enable_parallel=enable_parallel)
        results = processor.process_images(image_files, output_dir)
        report_given_up(results, callbacks)

        run_id = run_id_for(config)
        config["run_id"] = run_id
        discovered_by = "bulk_extractor"
        extractor_version = self.metadata.version

        inserted = 0
        enriched = 0
        error_count = 0
        failed: List[str] = []

        from extractors._shared.file_unit import file_unit

        for i, result in enumerate(results):
            if callbacks.is_cancelled():
                callbacks.on_log("Image ingestion cancelled by user", "warning")
                return {"inserted": inserted, "enriched": enriched, "errors": error_count}

            # Progress update
            if (i + 1) % 100 == 0 or i == len(results) - 1:
                callbacks.on_progress(i + 1, len(results), f"Image {i+1}/{len(results)}")

            if result.error is not None:
                error_count += 1
                failed.append(f"{result.path.name} ({result.error})")
                LOGGER.warning("Skipping failed image %s: %s", result.path, result.error)
                continue

            try:
                record = result.to_db_record(discovered_by)
                record["run_id"] = run_id

                # Get relative path for carved_tool_output
                carved_tool_output = str(result.path.relative_to(output_dir))

                # Each picture is one unit: a failed write takes back the
                # picture and its find only
                with file_unit(evidence_conn) as conn:
                    image_id, was_inserted = ingest_with_enrichment(
                        conn=conn,
                        evidence_id=evidence_id,
                        image_data=record,
                        discovered_by=discovered_by,
                        run_id=run_id,
                        extractor_version=extractor_version,
                        carved_tool_output=carved_tool_output,
                    )

                if was_inserted:
                    inserted += 1
                else:
                    enriched += 1

            except Exception as e:
                error_count += 1
                failed.append(f"{result.path.name} ({e})")
                LOGGER.warning("Error ingesting %s: %s", result.path, e)

        if failed:
            shown = "; ".join(failed[:20])
            if len(failed) > 20:
                shown += f"; and {len(failed) - 20} more"
            callbacks.on_error(f"{len(failed)} carved image(s) could not be ingested", shown)

        # Write manifest
        manifest = self._build_image_manifest(
            run_id, output_dir, image_files, inserted, error_count, enriched,
            tool_call=read_extraction_info(output_dir).get("tool_call"),
        )
        manifest_path = output_dir / "bulk_extractor_images_manifest.json"
        try:
            validate_image_carving_manifest(manifest)
        except ManifestValidationError as exc:
            callbacks.on_log(f"Manifest validation warnings: {exc}", "warning")

        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

        # Record carved files to extracted_files audit table
        record_carved_files(
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            manifest_data=manifest,
            callbacks=callbacks,
            files_key="carved_files",
        )

        callbacks.on_log(f"✅ Image ingestion complete (inserted={inserted}, enriched={enriched}, errors={error_count})", "info")
        return {"inserted": inserted, "enriched": enriched, "errors": error_count}

    def _build_image_manifest(
        self,
        run_id: str,
        output_dir: Path,
        files: List[Path],
        inserted: int,
        errors: int,
        enriched: int,
        tool_call: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Build manifest for carved image ingestion.

        ``tool`` and ``process`` come from the record of the bulk_extractor
        call in ``extraction_info.json`` (#126); output of an earlier
        version has none, and the manifest then says so in ``notes``.
        """
        tool, recorded, notes = image_manifest_tool_fields("bulk_extractor", tool_call)
        manifest: Dict[str, Any] = {
            "schema_version": "1.0.0",
            "run_id": run_id,
            "extractor": "bulk_extractor",
            "tool": tool,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "input": {
                "source": "bulk_extractor_output",
                "source_type": "path",
                "evidence_id": None,
                "context": {},
            },
            # Relative to the output folder: the case folder can be moved (#174)
            "output": {
                "root": ".",
                "carved_dir": ".",
                "manifest_path": stored_path(output_dir / "bulk_extractor_images_manifest.json", output_dir),
            },
            "file_types": None,
            "stats": {
                "carved_total": len(files),
                "zero_byte": 0,
                "failed_validation": errors,
                "by_type": {},
            },
            "warnings": [],
            "notes": notes,
            "carved_files": [
                {
                    "rel_path": stored_path(f, output_dir) if output_dir in f.parents else f.name,
                    "size": f.stat().st_size,
                    "md5": None,
                    "sha256": None,
                    "file_type": f.suffix.lstrip(".").lower(),
                    "offset": None,
                    "warnings": [],
                    "errors": [],
                }
                for f in files
            ],
            "ingestion": {
                "inserted": inserted,
                "errors": errors,
                "enriched": enriched,
                "skipped_duplicates": enriched,
            },
        }
        manifest.update(recorded)
        return manifest

    def _import_artifact_file(
        self,
        file_path: Path,
        artifact_type: str,
        evidence_conn,
        evidence_id: int,
        run_id: str,
        callbacks: ExtractorCallbacks
    ) -> int:
        """
        Import a single bulk_extractor output file into database.

        bulk_extractor format (tab-separated):
            offset<tab>feature<tab>context

        Example:
            17940236<tab>http://example.com/path<tab><binary context>

        Routes artifacts to appropriate tables:
            - url → urls table
            - email → emails table
            - domain → domains table
            - ip → ip_addresses table
            - bitcoin → bitcoin_addresses table
            - ether → ethereum_addresses table

        Returns count of imported records.
        """
        callbacks.on_log(f"Parsing {file_path.name}...", "info")

        artifacts_batch = []
        batch_size = 1000  # Insert every 1000 items
        total_imported = 0
        line_count = 0
        skipped_count = 0

        try:
            # The rows of one file are written together: a failed write
            # takes back the whole file
            with write_transaction(evidence_conn):
                with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
                    for line in f:
                        if callbacks.is_cancelled():
                            callbacks.on_log("Import cancelled by user", "warning")
                            return total_imported

                        line_count += 1

                        # Progress update every 10000 lines
                        if line_count % 10000 == 0:
                            callbacks.on_log(
                                f"  Processed {line_count:,} lines, imported {total_imported:,} {artifact_type} records...",
                                "info"
                            )

                        # Skip comments and empty lines
                        line = line.strip()
                        if not line or line.startswith('#'):
                            skipped_count += 1
                            continue

                        # Parse bulk_extractor line format
                        parsed = self._parse_bulk_extractor_line(line, artifact_type, file_path.name)
                        if not parsed:
                            skipped_count += 1
                            continue

                        # Build record for appropriate table
                        record = self._build_artifact_record(parsed, artifact_type, file_path.name)
                        if record:
                            artifacts_batch.append(record)
                        else:
                            skipped_count += 1

                        # Batch insert
                        if len(artifacts_batch) >= batch_size:
                            callbacks.on_log(
                                f"  Inserting batch of {len(artifacts_batch)} {artifact_type} records...",
                                "info"
                            )
                            inserted = self._insert_artifact_batch(
                                evidence_conn, evidence_id, artifact_type, artifacts_batch, run_id
                            )
                            total_imported += inserted
                            if inserted < len(artifacts_batch):
                                callbacks.on_log(
                                    f"    Skipped {len(artifacts_batch) - inserted} duplicate {artifact_type} records (already in database)",
                                    "info"
                                )
                            artifacts_batch.clear()

                            # Report progress (use 0 for unknown total)
                            callbacks.on_progress(line_count, 0, "")

                # Insert remaining batch
                if artifacts_batch:
                    callbacks.on_log(
                        f"  Inserting final batch of {len(artifacts_batch)} {artifact_type} records...",
                        "info"
                    )
                    inserted = self._insert_artifact_batch(
                        evidence_conn, evidence_id, artifact_type, artifacts_batch, run_id
                    )
                    total_imported += inserted
                    if inserted < len(artifacts_batch):
                        callbacks.on_log(
                            f"    Skipped {len(artifacts_batch) - inserted} duplicate {artifact_type} records (already in database)",
                            "info"
                        )

            callbacks.on_log(
                f"✓ Processed {line_count:,} lines from {file_path.name}",
                "info"
            )
            callbacks.on_log(
                f"  Imported: {total_imported:,} {artifact_type} records",
                "info"
            )
            if skipped_count > 0:
                callbacks.on_log(
                    f"  Skipped: {skipped_count:,} lines (comments, empty, invalid)",
                    "info"
                )
            callbacks.on_log(f"✓ Processed {line_count:,} lines, imported {total_imported:,} {artifact_type} items", "info")
            return total_imported

        except Exception as e:
            callbacks.on_error(f"Could not import {file_path.name}", str(e))
            LOGGER.exception(f"Import error for {file_path}")
            return 0


    def _build_artifact_record(
        self,
        parsed: Dict[str, Any],
        artifact_type: str,
        source_filename: str
    ) -> Optional[Dict[str, Any]]:
        """
        Build a database record for the parsed artifact.

        Different artifact types require different record structures.

        Note: context column exists in schema but insert functions don't use it yet.
        TODO(post-beta): Update insert functions to include context parameter.
        See docs/developer/DEFERRED_FEATURES.md
        """
        base_record = {
            "discovered_by": f"bulk_extractor:{artifact_type}",
            "first_seen_utc": None,
            "last_seen_utc": None,
            "source_path": f"{source_filename}:{parsed['offset']}",
            "tags": None,
            "notes": None,
            # "context": parsed["context"],  # TODO(post-beta): Add when insert functions support it
        }

        if artifact_type == "url":
            return {
                **base_record,
                "url": parsed["value"],
                "domain": parsed["domain"],
                "scheme": parsed["scheme"],
                "context": parsed["context"],  # URLs table insert function DOES support context
            }

        elif artifact_type == "email":
            return {
                **base_record,
                "email": parsed["value"],
                "domain": parsed["domain"],
            }

        elif artifact_type == "domain":
            return {
                **base_record,
                "domain": parsed["value"],
            }

        elif artifact_type == "ip":
            return {
                **base_record,
                "ip_address": parsed["value"],
                "ip_version": "IPv4",  # bulk_extractor doesn't distinguish, assume IPv4
            }

        elif artifact_type == "bitcoin":
            return {
                **base_record,
                "address": parsed["value"],
            }

        elif artifact_type == "ether":
            return {
                **base_record,
                "address": parsed["value"],
            }

        elif artifact_type == "telephone":
            return {
                **base_record,
                "phone_number": parsed["value"],
                "country_code": None,  # bulk_extractor doesn't parse country code separately
            }

        elif artifact_type == "ccn":
            # CCNs are detected but not stored for PII reasons
            return None

        else:
            # Unknown artifact type
            LOGGER.warning(f"Unknown artifact type: {artifact_type}")
            return None


    def _insert_artifact_batch(
        self,
        evidence_conn,
        evidence_id: int,
        artifact_type: str,
        artifacts_batch: list,
        run_id: str
    ) -> int:
        """
        Insert a batch of artifacts into the appropriate table.

        Maps artifact types to database tables:
        - url → urls
        - email → emails
        - domain → domains
        - ip → ip_addresses
        - bitcoin → bitcoin_addresses
        - ether → ethereum_addresses
        - telephone → telephone_numbers
        """
        if not artifacts_batch:
            return 0

        before_changes = evidence_conn.total_changes  # Track actual inserts (INSERT OR IGNORE safe)

        # Table per artifact type
        table_map = {
            "url": "urls",
            "email": "emails",
            "domain": "domains",
            "ip": "ip_addresses",
            "bitcoin": "bitcoin_addresses",
            "ether": "ethereum_addresses",
            "telephone": "telephone_numbers",
        }

        table_name = table_map.get(artifact_type)
        if table_name is None:
            LOGGER.warning(f"No insert function for artifact type: {artifact_type}")
            return 0
        LOGGER.debug(f"Inserting {len(artifacts_batch)} {artifact_type} records into {table_name} table")

        # Written without a commit: the caller writes a whole file as one unit
        records = [{**record, "run_id": run_id} for record in artifacts_batch] if run_id else artifacts_batch
        try:
            insert_rows(evidence_conn, TABLE_SCHEMAS[table_name], evidence_id, records, commit=False)
        except Exception as e:
            LOGGER.error(f"Error inserting {artifact_type} batch: {e}")
            raise

        return evidence_conn.total_changes - before_changes


    def _parse_bulk_extractor_line(
        self,
        line: str,
        artifact_type: str,
        source_filename: str
    ) -> Optional[Dict[str, Any]]:
        """
        Parse a single bulk_extractor output line.

        Format: offset<tab>feature<tab>context

        Returns dict with:
            - offset: File offset (int)
            - value: The extracted value (URL, email, domain, IP, etc.)
            - domain: Extracted domain (for URLs and emails)
            - scheme: URL scheme (for URLs)
            - context: Binary context (optional)

        Returns None if line cannot be parsed.
        """
        try:
            # Split on tab
            parts = line.split('\t', 2)  # Max 3 parts: offset, feature, context

            if len(parts) < 2:
                return None  # Invalid format

            offset_str = parts[0].strip()
            feature = parts[1].strip()
            context = parts[2] if len(parts) > 2 else ""

            # Parse offset
            try:
                offset = int(offset_str)
            except ValueError:
                return None  # Invalid offset

            # Normalize the feature based on artifact type
            value = self._normalize_feature(feature, artifact_type)
            if not value:
                return None

            # Extract domain and scheme (for URLs and emails)
            domain = None
            scheme = None

            if artifact_type == "url":
                try:
                    parsed_url = urlparse(value)
                    scheme = parsed_url.scheme or None
                    domain = parsed_url.netloc or None
                except Exception:
                    pass

            elif artifact_type == "email":
                # Extract domain from email address
                if "@" in value:
                    domain = value.split("@", 1)[1]

            return {
                "offset": offset,
                "value": value,
                "domain": domain,
                "scheme": scheme,
                "context": context[:500] if context else None,  # Limit context size
            }

        except Exception as e:
            LOGGER.debug(f"Failed to parse line from {source_filename}: {e}")
            return None


    def _normalize_feature(self, feature: str, artifact_type: str) -> Optional[str]:
        """
        Normalize a bulk_extractor feature based on artifact type.

        Args:
            feature: Raw feature string from bulk_extractor
            artifact_type: Type of artifact (url, email, domain, etc.)

        Returns:
            Normalized feature string, or None if invalid
        """
        if not feature:
            return None

        feature = feature.strip()

        # Handle different artifact types
        if artifact_type == "url":
            # Already a URL, just validate it looks reasonable
            if not any(feature.startswith(prefix) for prefix in ["http://", "https://", "ftp://", "file://"]):
                # Try to add http:// if it looks like a URL without scheme
                if "." in feature and " " not in feature:
                    feature = "http://" + feature
                else:
                    return None  # Not a valid URL
            return feature

        elif artifact_type == "email":
            # Return plain email address (not mailto: URL)
            if "@" in feature and " " not in feature:
                # Strip mailto: prefix if present
                if feature.startswith("mailto:"):
                    return feature[7:]  # Remove "mailto:"
                return feature
            return None

        elif artifact_type == "domain":
            # Return plain domain (not as http:// URL)
            if "." in feature and " " not in feature:
                # Strip any protocol prefix
                for prefix in ["http://", "https://", "ftp://"]:
                    if feature.startswith(prefix):
                        feature = feature[len(prefix):]
                return feature
            return None

        elif artifact_type == "ip":
            # Return plain IP address
            return feature

        elif artifact_type in ["bitcoin", "ether", "telephone", "ccn"]:
            # Return as-is for other types
            return feature

        else:
            # Unknown type, return as-is
            return feature
