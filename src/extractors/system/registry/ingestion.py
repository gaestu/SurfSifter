"""
Registry ingestion logic.

Performs analysis of local registry hives using rules and loads findings into the database.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Dict, Any
from datetime import datetime, timezone

from core.logging import get_logger
from ...callbacks import ExtractorCallbacks
from ..._shared.extracted_paths import resolve_stored_path, stored_path
from ..._shared.transaction_state import REGISTRY_HIVE, report_read_state
from .local_time import ExportedHive, add_utc_to_local_times
from .parser import HiveOpenError, process_hive_file
from .rules_util import load_registry_rules

LOGGER = get_logger("extractors.system.registry.ingestion")


def save_ingestion_summary(output_dir: Path, summary: Dict[str, Any]) -> None:
    """Save ingestion summary to JSON file."""
    try:
        summary_path = output_dir / "ingestion_registry.json"
        with open(summary_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)
    except Exception as e:
        LOGGER.error("Failed to save ingestion summary: %s", e)


def run_registry_ingestion(
    manifest_data: Dict[str, Any],
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    callbacks: ExtractorCallbacks,
    output_dir: Path = None,
    config: Dict[str, Any] = None,
    extractor_name: str = "system_registry",
) -> Dict[str, int]:
    """
    Analyze local registry hives and insert findings into database.

    Args:
        manifest_data: Manifest JSON data containing list of exported hives
        evidence_conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        callbacks: Progress callbacks
        output_dir: Directory containing the manifest and hives
        config: Ingestion configuration
        extractor_name: Name of the extractor, for the rows of its warnings

    Returns:
        Dict with inserted count and errors count
    """
    extracted_hives = manifest_data.get("extracted_hives", [])
    config = config or {}
    run_id = config.get("run_id") or manifest_data.get("run_id")

    summary = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "hives_processed": 0,
        "hives_total": len(extracted_hives),
        "rules_matched": 0,
        "findings_count": 0,
        "errors": [],
        "processed_hives": []
    }

    if not extracted_hives:
        callbacks.on_log("No extracted hives to process", "info")
        if output_dir:
            save_ingestion_summary(output_dir, summary)
        return {"inserted": 0, "errors": 0}

    if not output_dir:
        callbacks.on_error("Output directory required for ingestion")
        return {"inserted": 0, "errors": 1}

    callbacks.on_step(f"Processing {len(extracted_hives)} registry hives")

    # Load rules from Python module
    compiled_rules = load_registry_rules()

    # All targets are registry targets (no filtering needed)
    registry_targets = compiled_rules.targets

    callbacks.on_log(f"Loaded {len(registry_targets)} registry analysis targets", "info")
    LOGGER.info("Loaded %d registry analysis targets", len(registry_targets))

    all_findings = []
    # The hives read, for the time zone of each system (#187)
    exported_hives: list = []
    # Hives, or targets of a hive, that could not be analysed
    hive_errors = 0

    # Process each hive against all targets; a cancel stops the analysis,
    # and nothing is written (#190): the ingestion frame ends it cancelled.
    # "is True", as the frame asks: an ingestion that writes nothing while
    # the frame does not see a cancel would replace the earlier findings
    cancelled = False
    for hive_info in extracted_hives:
        if callbacks.is_cancelled() is True:
            cancelled = True
            break
        local_path = hive_info.get("local_path")
        if not local_path or hive_info.get("copy_status", "ok") != "ok":
            # A hive that could not be copied (it is listed in the manifest
            # with its error)
            continue
        # Partition the hive was read from; None in a manifest written before
        # the partition was recorded (#93)
        hive_partition = hive_info.get("partition_index")

        # The stored path is relative to the output folder; one of an
        # earlier version is absolute and is mapped to it (#174)
        hive_full_path = resolve_stored_path(local_path, output_dir)
        if not hive_full_path.exists():
            LOGGER.warning("Hive file not found: %s", hive_full_path)
            summary["errors"].append(f"Hive file not found: {local_path}")
            callbacks.on_error("Hive file not found", str(local_path))
            hive_errors += 1
            continue

        callbacks.on_step(f"Analyzing {hive_info.get('filename', 'hive')}")
        summary["hives_processed"] += 1

        # The parser must open the exported case-workspace copy, but
        # persisted provenance must identify the hive path and the partition
        # inside the source evidence.
        source_hive_path = (
            hive_info.get("original_path")
            or hive_info.get("source_path")
            or stored_path(hive_full_path, output_dir)
        )
        exported_hives.append(
            ExportedHive(source_hive_path, hive_partition, hive_full_path)
        )

        # A hive in a dirty state: what follows is read from the primary
        # file only, and the log and the Audit tab say so (#176)
        report_read_state(
            hive_full_path, REGISTRY_HIVE,
            source_path=source_hive_path, partition_index=hive_partition,
            callbacks=callbacks, evidence_conn=evidence_conn, evidence_id=evidence_id,
            run_id=run_id, extractor_name=extractor_name, artifact_type="registry_hive",
        )

        hive_summary = {
            "filename": hive_info.get("filename"),
            "original_path": hive_info.get("original_path"),
            "partition_index": hive_partition,
            "matched_rules": [],
            "findings": 0,
            # False when regipy could not open the hive (#216)
            "opened": True,
        }

        # We need to match the hive to the target based on the original path
        # But since we don't have the original path structure locally, we rely on the filename or just try all targets?
        # The parser logic in worker.py was iterating targets and finding paths.
        # Here we have the file, we need to know which target applies.
        # A simple heuristic: check if the original path matches the target pattern.

        original_path = hive_info.get("original_path", "")
        # Normalize path separators for matching
        original_path_normalized = original_path.replace("\\", "/")

        # The hive as reports name it, and what was reported of it: several
        # rules pass the same key, and the same problem is reported once per
        # hive (#216)
        where = source_hive_path
        if hive_partition is not None:
            where = f"{where} (partition {hive_partition})"
        reported_of_hive: set = set()

        for target in registry_targets:
            if callbacks.is_cancelled() is True:
                cancelled = True
                break
            # Check if this hive matches any path in the target
            matches_target = False
            for path_pattern in target.get("paths", []):
                # Use pathlib-style glob matching (supports **)
                # Case-insensitive comparison for Windows compatibility
                from pathlib import PurePosixPath

                pattern_lower = path_pattern.lower()
                path_lower = original_path_normalized.lower()

                # Handle ** prefix (recursive glob)
                # pathlib.PurePosixPath.match() doesn't support ** prefix, so we strip it
                if pattern_lower.startswith("**/"):
                    pattern_lower = pattern_lower[3:]  # Remove "**/

                # Now use PurePosixPath.match() which supports * wildcards
                if PurePosixPath(path_lower).match(pattern_lower):
                    matches_target = True
                    LOGGER.debug("Path %s matched pattern %s", original_path, path_pattern)
                    break

            if matches_target:
                callbacks.on_log(f"Hive {hive_info.get('filename')} matches target '{target.get('name')}'", "info")
                try:
                    # What is in the hive and could not be read: a key, a
                    # list of subkeys or of values, a value (#19, #216)
                    problems: list = []
                    findings = process_hive_file(hive_full_path, target, problems=problems)
                    for problem in problems:
                        # Reported as an error: the findings that could be
                        # read are stored, others may be missing and the
                        # ingestion ends partial
                        message = f"{problem.subject} of {where}: {problem.detail}"
                        if message in reported_of_hive:
                            continue
                        reported_of_hive.add(message)
                        callbacks.on_error(message)
                        summary["errors"].append(message)
                        hive_errors += 1
                    if findings:
                        for finding in findings:
                            finding.hive = source_hive_path
                            all_findings.append((finding, hive_partition))
                        summary["rules_matched"] += 1
                        hive_summary["matched_rules"].append(target.get("name"))
                        hive_summary["findings"] += len(findings)
                        callbacks.on_log(f"  -> Found {len(findings)} indicators for '{target.get('name')}'", "info")
                    else:
                        callbacks.on_log(f"  -> No indicators found for '{target.get('name')}'", "info")

                except HiveOpenError as e:
                    # None of its keys can be read: reported once, not as
                    # "No indicators found", and no other rule is tried on
                    # it (#216). The ingestion ends partial, or error when
                    # no hive gave a finding
                    message = (
                        f"Hive {where} could not be opened ({e}); none of its keys "
                        f"were read"
                    )
                    callbacks.on_error(message)
                    summary["errors"].append(message)
                    hive_summary["opened"] = False
                    hive_errors += 1
                    break

                except Exception as e:
                    LOGGER.error("Error processing hive %s with target %s: %s",
                               hive_info.get("filename"), target.get("name"), e)
                    # Reported as an error: the findings of this hive for
                    # this target are missing, the ingestion ends partial
                    callbacks.on_error(
                        f"Error processing {hive_info.get('filename')} for '{target.get('name')}'", str(e)
                    )
                    summary["errors"].append(f"Error processing {hive_info.get('filename')}: {str(e)}")
                    hive_errors += 1

        summary["processed_hives"].append(hive_summary)
        if cancelled:
            break

    if cancelled or callbacks.is_cancelled() is True:
        callbacks.on_log("Registry ingestion cancelled: no findings were written", "warning")
        summary["cancelled"] = True
        save_ingestion_summary(output_dir, summary)
        return {"inserted": 0, "errors": hive_errors}

    # Times Windows wrote in the local time of the system get their UTC
    # from the time zone rules of the same system (#187)
    try:
        add_utc_to_local_times(all_findings, exported_hives)
    except Exception as e:
        # The findings keep their local time, marked "time zone unknown"
        LOGGER.warning("Time zones of the local times not worked out: %s", e)

    inserted = 0
    errors = hive_errors

    if all_findings:
        callbacks.on_log(f"Total findings to insert: {len(all_findings)}", "info")
    else:
        callbacks.on_log("No findings generated from analysis", "warning")

    # The earlier findings of Registry Reader are deleted by the ingestion
    # frame before this runs (extractors._shared.ingestion_frame)

    # Prepare batch insert
    records = []
    for finding, hive_partition in all_findings:
        try:
            # Use semantic type from finding name (e.g. system:os_version)
            # Fallback to "registry" if not semantic
            indicator_type = finding.name if ":" in finding.name else "registry"

            record = {
                "type": indicator_type,
                "name": finding.name,
                "value": finding.value,
                "path": finding.path,
                "hive": finding.hive,
                "confidence": finding.confidence,
                "provenance": finding.provenance,
                "extra_json": finding.extra_json,
                "run_id": run_id,
                "partition_index": hive_partition,
            }
            records.append(record)
        except Exception as e:
            LOGGER.warning("Error preparing finding for insert: %s", e)
            errors += 1

    # Batch insert
    if records:
        try:
            from core.database import insert_os_indicators
            insert_os_indicators(evidence_conn, evidence_id, records)
            inserted = len(records)
            callbacks.on_step(f"Inserted {inserted} findings")
        except Exception as e:
            # No finding is in the database: the frame rolls the ingestion
            # back and the findings of an earlier ingestion stay
            LOGGER.exception("Failed to insert registry findings: %s", e)
            callbacks.on_error(f"Database insert failed: {e}")
            evidence_conn.rollback()
            errors += len(records)
            summary["errors"].append(f"Database insert failed: {e}")

    summary["findings_count"] = inserted
    save_ingestion_summary(output_dir, summary)

    return {"inserted": inserted, "errors": errors}
