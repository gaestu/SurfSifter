"""Ingestion handler for Safari cache extraction runs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from core.database import (
    insert_browser_inventory,
    insert_image_with_discovery,
    insert_urls,
    update_inventory_ingestion_status,
)
from core.logging import get_logger
from extractors._shared.output_reuse import run_manifests_by_time
from extractors._shared.file_unit import file_unit
from extractors._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
)
from extractors._shared.extraction_warnings import (
    CATEGORY_BINARY,
    SEVERITY_INFO,
    ExtractionWarningCollector,
)

from ._blob_parser import parse_request_object, parse_response_object
from ._image_carver import CarvedImage, carve_image_from_cache_entry, carve_orphan_images
from ._parser import get_cache_db_columns, get_cache_db_tables, parse_cache_db
from ._record_parser import (
    WebKitCacheRecord,
    get_blob_path,
    parse_webkit_cache_dir,
)
from ._schemas import (
    KNOWN_COLUMNS_BLOB_DATA,
    KNOWN_COLUMNS_RECEIVER_DATA,
    KNOWN_COLUMNS_RESPONSE,
    KNOWN_CONTENT_TYPES,
    KNOWN_HTTP_REQUEST_METHODS,
    KNOWN_HTTP_RESPONSE_HEADERS,
    KNOWN_STORAGE_POLICIES,
    KNOWN_TABLES,
)

LOGGER = get_logger("extractors.browser.safari.cache.ingestion")


class CacheIngestionHandler:
    """Handles Load + Transform phases for Safari cache ingestion."""

    def __init__(self, extractor_name: str, extractor_version: str):
        self.extractor_name = extractor_name
        self.extractor_version = extractor_version

    def run(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks,
    ) -> Dict[str, Any]:
        stats = {
            "entries_parsed": 0,
            "urls_inserted": 0,
            "images_inserted": 0,
            "inventory_entries": 0,
            "webkit_records_parsed": 0,
            "errors": [],
        }

        manifest_path = self._find_latest_manifest(output_dir)
        if not manifest_path:
            stats["errors"].append("No extraction manifests found")
            return stats

        manifest = json.loads(manifest_path.read_text())
        run_dir = manifest_path.parent
        run_id = manifest.get("run_id", "")
        if not run_id:
            stats["errors"].append("Manifest missing run_id")
            return stats

        # The copied files of a partial run are ingested (#79)
        if manifest.get("status", "ok") not in ("ok", "partial"):
            stats["errors"].append(f"Extraction status is {manifest.get('status')!r}, cannot ingest")
            return stats

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        missing = missing_files(
            (f.get("local_path") for f in manifest.get("files", [])), output_dir
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.extractor_name, evidence_id=evidence_id,
                evidence_label=config.get("evidence_label", ""), run_id=run_id,
            )
            return stats

        callbacks.on_step("Initializing Safari cache ingestion")
        warning_collector = ExtractionWarningCollector(
            extractor_name=self.extractor_name,
            run_id=run_id,
            evidence_id=evidence_id,
        )

        files = manifest.get("files", [])
        cache_db_entries = [f for f in files if f.get("artifact_type") == "cache_db" and _is_cache_db_file(f)]

        for file_entry in cache_db_entries:
            if callbacks.is_cancelled():
                return stats
            local_path = _resolve_local_path(file_entry, output_dir)
            if not local_path or not local_path.exists():
                continue

            source_path = file_entry.get("source_path", "")
            # Without an evidence path, the copy below the evidence folder (#174)
            source_label = source_path or inventory_path(local_path, output_dir)
            profile = file_entry.get("user") or "Default"
            inventory_id = insert_browser_inventory(
                evidence_conn,
                evidence_id=evidence_id,
                browser="safari",
                artifact_type="cache_safari",
                run_id=run_id,
                extracted_path=inventory_path(local_path, output_dir),
                extraction_status="ok",
                extraction_timestamp_utc=manifest.get("extraction_timestamp_utc", ""),
                logical_path=source_label,
                profile=profile,
                partition_index=file_entry.get("partition_index"),
                fs_type=file_entry.get("fs_type"),
                forensic_path=source_label,
                extraction_tool=f"{self.extractor_name}:{self.extractor_version}",
                file_size_bytes=file_entry.get("size_bytes"),
                file_md5=file_entry.get("md5"),
                file_sha256=file_entry.get("sha256"),
            )
            stats["inventory_entries"] += 1
            counts_before = _counts_of(stats)

            try:
                # A file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    callbacks.on_step(f"Parsing {local_path.name}")
                    self._collect_schema_warnings(local_path, source_label, warning_collector)

                    entries = parse_cache_db(local_path)
                    stats["entries_parsed"] += len(entries)

                    cache_group_dir = local_path.parent
                    fscached_dir = cache_group_dir / "fsCachedData"
                    known_entry_ids = set()
                    url_records: List[Dict[str, Any]] = []

                    for entry in entries:
                        known_entry_ids.add(entry.entry_id)

                        response_meta = parse_response_object(entry.response_blob or b"")
                        request_meta = parse_request_object(entry.request_blob or b"")

                        if entry.storage_policy not in KNOWN_STORAGE_POLICIES:
                            warning_collector.add_warning(
                                warning_type="unknown_storage_policy",
                                category="database",
                                severity=SEVERITY_INFO,
                                artifact_type="cache_safari",
                                source_file=source_label,
                                item_name="storage_policy",
                                item_value=str(entry.storage_policy),
                            )

                        if request_meta and request_meta.http_method:
                            if request_meta.http_method.upper() not in KNOWN_HTTP_REQUEST_METHODS:
                                warning_collector.add_warning(
                                    warning_type="unknown_request_method",
                                    category=CATEGORY_BINARY,
                                    severity=SEVERITY_INFO,
                                    artifact_type="cache_safari",
                                    source_file=source_label,
                                    item_name="method",
                                    item_value=request_meta.http_method,
                                )

                        if response_meta:
                            self._collect_header_warnings(
                                response_meta.all_headers,
                                source_label,
                                warning_collector,
                            )
                            if response_meta.content_type:
                                base_ct = response_meta.content_type.split(";", 1)[0].strip().lower()
                                if base_ct and base_ct not in KNOWN_CONTENT_TYPES:
                                    warning_collector.add_warning(
                                        warning_type="unknown_content_type",
                                        category=CATEGORY_BINARY,
                                        severity=SEVERITY_INFO,
                                        artifact_type="cache_safari",
                                        source_file=source_label,
                                        item_name="Content-Type",
                                        item_value=response_meta.content_type,
                                    )

                        url_record = _make_url_record(
                            entry=entry,
                            source_path=source_label,
                            discovered_by=self.extractor_name,
                            run_id=run_id,
                            profile=profile,
                            response_meta=response_meta,
                        )
                        if url_record:
                            url_records.append(url_record)

                        carved = carve_image_from_cache_entry(entry, response_meta, run_dir, fscached_dir)
                        if carved:
                            self._insert_carved_image(
                                evidence_conn=conn,
                                evidence_id=evidence_id,
                                run_id=run_id,
                                carved=carved,
                                entry_context={
                                    "entry_id": entry.entry_id,
                                    "partition": entry.partition,
                                    "timestamp_utc": entry.timestamp_utc,
                                    "http_status": response_meta.http_status if response_meta else None,
                                },
                            )
                            stats["images_inserted"] += 1

                    orphan_images = carve_orphan_images(fscached_dir, known_entry_ids, run_dir)
                    for orphan in orphan_images:
                        self._insert_carved_image(
                            evidence_conn=conn,
                            evidence_id=evidence_id,
                            run_id=run_id,
                            carved=orphan,
                            entry_context={"source": "orphan"},
                        )
                        stats["images_inserted"] += 1

                    if url_records:
                        stats["urls_inserted"] += insert_urls(conn, evidence_id, url_records)

                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status="ok",
                        urls_parsed=len(url_records),
                        records_parsed=len(entries),
                    )
            except Exception as exc:
                # The unit took the rows of this file back; the error is
                # counted in the result
                stats.update(counts_before)
                LOGGER.error("Failed to ingest %s: %s", local_path, exc, exc_info=True)
                stats["errors"].append(f"{local_path}: {exc}")
                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status="failed",
                    notes=str(exc),
                )

        if callbacks.is_cancelled():
            return stats

        # --- WebKitCache / NetworkCache record ingestion ---
        self._ingest_webkit_cache_records(
            files=files,
            run_dir=run_dir,
            output_dir=output_dir,
            run_id=run_id,
            manifest=manifest,
            evidence_conn=evidence_conn,
            evidence_id=evidence_id,
            warning_collector=warning_collector,
            callbacks=callbacks,
            stats=stats,
        )

        if callbacks.is_cancelled():
            return stats

        warning_count = warning_collector.flush_to_database(evidence_conn)
        if warning_count:
            stats["warnings"] = warning_count
        evidence_conn.commit()
        callbacks.on_step("Safari cache ingestion complete")
        return stats

    def _ingest_webkit_cache_records(
        self,
        *,
        files: List[Dict[str, Any]],
        run_dir: Path,
        output_dir: Path,
        run_id: str,
        manifest: Dict[str, Any],
        evidence_conn,
        evidence_id: int,
        warning_collector,
        callbacks,
        stats: Dict[str, Any],
    ) -> None:
        """Ingest WebKitCache / NetworkCache records from extracted directories."""
        # Find extracted group dirs that contain WebKitCache data
        webkit_dirs = self._find_webkit_cache_dirs(files, output_dir)
        if not webkit_dirs:
            return

        for cache_dir, source_root, profile in webkit_dirs:
            if callbacks.is_cancelled():
                return
            callbacks.on_step(f"Parsing WebKitCache records from {cache_dir.name}")

            inventory_id = insert_browser_inventory(
                evidence_conn,
                evidence_id=evidence_id,
                browser="safari",
                artifact_type="cache_safari_webkit",
                run_id=run_id,
                extracted_path=inventory_path(cache_dir, output_dir),
                extraction_status="ok",
                extraction_timestamp_utc=manifest.get("extraction_timestamp_utc", ""),
                logical_path=source_root or inventory_path(cache_dir, output_dir),
                profile=profile,
                partition_index=None,
                fs_type=None,
                forensic_path=source_root or inventory_path(cache_dir, output_dir),
                extraction_tool=f"{self.extractor_name}:{self.extractor_version}",
                file_size_bytes=None,
                file_md5=None,
                file_sha256=None,
            )
            stats["inventory_entries"] += 1
            counts_before = _counts_of(stats)

            try:
                # A directory that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    records = parse_webkit_cache_dir(cache_dir, source_root=source_root)
                    stats["webkit_records_parsed"] += len(records)

                    url_records: List[Dict[str, Any]] = []
                    images_carved = 0

                    for record in records:
                        url_record = _make_webkit_url_record(
                            record=record,
                            discovered_by=self.extractor_name,
                            run_id=run_id,
                            profile=profile,
                        )
                        if url_record:
                            url_records.append(url_record)

                        # Try to carve images from blob data
                        carved = self._carve_webkit_blob_image(
                            record=record,
                            cache_dir=cache_dir,
                            run_dir=run_dir,
                        )
                        if carved:
                            self._insert_carved_image(
                                evidence_conn=conn,
                                evidence_id=evidence_id,
                                run_id=run_id,
                                carved=carved,
                                entry_context={
                                    "record_hash": record.record_hash,
                                    "partition": record.partition,
                                    "timestamp_utc": record.timestamp_utc,
                                    "http_status": record.http_status,
                                    "record_type": record.record_type,
                                },
                            )
                            images_carved += 1

                    # Also carve Blobs that aren't linked to specific records
                    blobs_dir = cache_dir / "Blobs"
                    if blobs_dir.exists():
                        from ._image_carver import _save_carved_image
                        from ....image_signatures import detect_image_type

                        linked_hashes = {r.record_hash for r in records}
                        for blob_file in sorted(blobs_dir.iterdir()):
                            if not blob_file.is_file():
                                continue
                            if blob_file.name in linked_hashes:
                                continue  # already processed via record
                            try:
                                data = blob_file.read_bytes()
                            except Exception:
                                continue
                            img_type = detect_image_type(data)
                            if not img_type:
                                continue
                            carved = _save_carved_image(
                                body=data,
                                image_format=img_type[0],
                                extension=img_type[1],
                                run_dir=run_dir,
                                stem=f"wkblob_{blob_file.name[:16]}",
                                source_url=None,
                                source_entry_id=None,
                                source_type="webkit_blob",
                                content_type=None,
                            )
                            if carved:
                                self._insert_carved_image(
                                    evidence_conn=conn,
                                    evidence_id=evidence_id,
                                    run_id=run_id,
                                    carved=carved,
                                    entry_context={"source": "webkit_blob_orphan"},
                                )
                                images_carved += 1

                    stats["images_inserted"] += images_carved

                    if url_records:
                        stats["urls_inserted"] += insert_urls(conn, evidence_id, url_records)

                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status="ok",
                        urls_parsed=len(url_records),
                        records_parsed=len(records),
                    )
            except Exception as exc:
                stats.update(counts_before)
                LOGGER.error("Failed to ingest WebKitCache %s: %s", cache_dir, exc, exc_info=True)
                stats["errors"].append(f"WebKitCache {cache_dir}: {exc}")
                update_inventory_ingestion_status(
                    evidence_conn,
                    inventory_id=inventory_id,
                    status="failed",
                    notes=str(exc),
                )

    def _find_webkit_cache_dirs(
        self,
        files: List[Dict[str, Any]],
        output_dir: Path,
    ) -> List[tuple[Path, str, str]]:
        """Find extracted WebKitCache Version directories for ingestion.

        Returns list of (local_cache_version_dir, source_root, profile).
        """
        seen: set[str] = set()
        results: List[tuple[Path, str, str]] = []

        for file_entry in files:
            artifact_type = file_entry.get("artifact_type", "")
            if not artifact_type.startswith("webkit_cache"):
                continue

            local_path = _resolve_local_path(file_entry, output_dir)
            source_path = file_entry.get("source_path", "")
            profile = file_entry.get("user") or "Default"
            if local_path is None:
                continue

            # Find the "Version N" directory in the extracted path
            version_dir = _find_version_dir(local_path)
            if version_dir is None:
                continue

            key = str(version_dir)
            if key in seen:
                continue
            seen.add(key)

            # Reconstruct source root for the Version dir
            source_version_dir = _find_source_version_root(source_path)
            results.append((version_dir, source_version_dir, profile))

        return results

    def _carve_webkit_blob_image(
        self,
        record: WebKitCacheRecord,
        cache_dir: Path,
        run_dir: Path,
    ) -> Optional[CarvedImage]:
        """Try to carve an image from a WebKitCache record's blob data."""
        from ._image_carver import _save_carved_image, extract_body
        from ....image_signatures import detect_image_type

        content_type = record.content_type
        if content_type:
            ct_lower = content_type.lower().split(";")[0].strip()
            if not ct_lower.startswith("image/") and ct_lower != "application/octet-stream":
                return None

        blob_path = get_blob_path(cache_dir, record)
        if blob_path is None or not blob_path.exists():
            return None

        try:
            raw_data = blob_path.read_bytes()
        except Exception:
            return None

        if not raw_data:
            return None

        encoding = record.headers.get("Content-Encoding") or _header_ci_dict(
            record.headers, "content-encoding",
        )
        body = extract_body(raw_data, encoding) or raw_data

        img_type = detect_image_type(body)
        if not img_type:
            return None

        return _save_carved_image(
            body=body,
            image_format=img_type[0],
            extension=img_type[1],
            run_dir=run_dir,
            stem=f"wkrec_{record.record_hash[:16]}_{record.record_type}",
            source_url=record.url,
            source_entry_id=None,
            source_type=f"webkit_{record.record_type.lower()}",
            content_type=content_type,
        )

    def _find_latest_manifest(self, output_dir: Path) -> Optional[Path]:
        manifests = run_manifests_by_time(output_dir)
        if manifests:
            return manifests[-1]
        fallback = output_dir / "manifest.json"
        if fallback.exists():
            return fallback
        return None

    def _collect_schema_warnings(
        self,
        db_path: Path,
        source_file: str,
        warning_collector: ExtractionWarningCollector,
    ) -> None:
        tables = get_cache_db_tables(db_path)
        unknown_tables = sorted(tables - KNOWN_TABLES)
        for table_name in unknown_tables:
            columns = sorted(get_cache_db_columns(db_path, table_name))
            warning_collector.add_unknown_table(
                table_name=table_name,
                columns=columns,
                source_file=source_file,
                artifact_type="cache_safari",
            )

        column_map = {
            "cfurl_cache_response": KNOWN_COLUMNS_RESPONSE,
            "cfurl_cache_blob_data": KNOWN_COLUMNS_BLOB_DATA,
            "cfurl_cache_receiver_data": KNOWN_COLUMNS_RECEIVER_DATA,
        }
        for table_name, known_columns in column_map.items():
            if table_name not in tables:
                continue
            for column_name in sorted(get_cache_db_columns(db_path, table_name) - known_columns):
                warning_collector.add_unknown_column(
                    table_name=table_name,
                    column_name=column_name,
                    column_type="UNKNOWN",
                    source_file=source_file,
                    artifact_type="cache_safari",
                )

    def _collect_header_warnings(
        self,
        headers: Dict[str, str],
        source_file: str,
        warning_collector: ExtractionWarningCollector,
    ) -> None:
        known_lower = {h.lower() for h in KNOWN_HTTP_RESPONSE_HEADERS}
        for header_name, value in headers.items():
            if header_name.lower() in known_lower:
                continue
            warning_collector.add_warning(
                warning_type="unknown_http_header",
                category=CATEGORY_BINARY,
                severity=SEVERITY_INFO,
                artifact_type="cache_safari",
                source_file=source_file,
                item_name=header_name,
                item_value=(value or "")[:200],
            )

    def _insert_carved_image(
        self,
        *,
        evidence_conn,
        evidence_id: int,
        run_id: str,
        carved: CarvedImage,
        entry_context: Dict[str, Any],
    ) -> None:
        image_data = {
            "rel_path": carved.rel_path,
            "filename": carved.filename,
            "md5": carved.md5,
            "sha256": carved.sha256,
            "phash": carved.phash,
            "size_bytes": carved.size_bytes,
            "notes": f"Carved from Safari cache ({carved.source_type})",
        }
        source_context = {
            "source_type": carved.source_type,
            "source_url": carved.source_url,
            "entry_id": carved.source_entry_id,
            "content_type": carved.content_type,
            **entry_context,
        }
        discovery_data = {
            "discovered_by": self.extractor_name,
            "run_id": run_id,
            "extractor_version": self.extractor_version,
            "cache_url": carved.source_url,
            "cache_key": str(carved.source_entry_id) if carved.source_entry_id is not None else None,
            "cache_filename": carved.filename,
            "cache_response_time": entry_context.get("timestamp_utc"),
            "source_metadata_json": json.dumps(source_context),
        }
        insert_image_with_discovery(evidence_conn, evidence_id, image_data, discovery_data)


def _counts_of(stats: Dict[str, Any]) -> Dict[str, int]:
    """The counters of ``stats``, to put back when a file is taken back."""
    return {key: value for key, value in stats.items() if isinstance(value, int)}


def _is_cache_db_file(file_entry: Dict[str, Any]) -> bool:
    source_path = str(file_entry.get("source_path", ""))
    local_path = str(file_entry.get("local_path", ""))
    return source_path.endswith("Cache.db") or local_path.endswith("Cache.db")


def _resolve_local_path(file_entry: Dict[str, Any], output_dir: Path) -> Optional[Path]:
    """
    The copy of a manifest entry, below the output folder (#174).

    ``local_path`` is relative to the output folder; an absolute one of an
    earlier version is mapped to it. A file outside the output folder is
    never read.
    """
    local = file_entry.get("local_path")
    if not local:
        return None
    return resolve_stored_path(local, output_dir)


def _find_version_dir(local_path: Path) -> Optional[Path]:
    """Walk up from a file path to find the 'Version N' cache directory."""
    parts = local_path.parts
    for i, part in enumerate(parts):
        if part.startswith("Version ") and i > 0:
            candidate = Path(*parts[: i + 1])
            if candidate.exists() and candidate.is_dir():
                return candidate
    # Try from the local_path upward
    current = local_path if local_path.is_dir() else local_path.parent
    while current != current.parent:
        if current.name.startswith("Version "):
            return current
        current = current.parent
    return None


def _find_source_version_root(source_path: str) -> str:
    """Extract the source path up to and including 'Version N'."""
    normalized = source_path.replace("\\", "/")
    parts = normalized.split("/")
    for i, part in enumerate(parts):
        if part.startswith("Version "):
            return "/".join(parts[: i + 1])
    return source_path


def _header_ci_dict(headers: Dict[str, str], target: str) -> Optional[str]:
    """Case-insensitive header lookup."""
    target_lower = target.lower()
    for k, v in headers.items():
        if k.lower() == target_lower:
            return v
    return None


def _make_webkit_url_record(
    *,
    record: "WebKitCacheRecord",
    discovered_by: str,
    run_id: str,
    profile: str,
) -> Optional[Dict[str, Any]]:
    """Create a URL record from a WebKitCache record."""
    url = (record.url or "").strip()
    if not url:
        return None

    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    if scheme not in {"http", "https"}:
        return None

    context = {
        "record_hash": record.record_hash,
        "record_type": record.record_type,
        "partition": record.partition,
        "http_status": record.http_status,
        "content_type": record.content_type,
        "profile": profile,
        "source": "webkit_cache",
    }
    return {
        "url": url,
        "domain": parsed.hostname,
        "scheme": scheme,
        "discovered_by": discovered_by,
        "run_id": run_id,
        "source_path": record.source_path,
        "context": json.dumps(context),
        "first_seen_utc": record.timestamp_utc,
        "last_seen_utc": record.timestamp_utc,
        "cache_key": record.record_hash,
        "cache_filename": f"WebKitCache/{record.record_type}/{record.record_hash}",
        "response_code": record.http_status,
        "content_type": record.content_type,
    }


def _make_url_record(
    *,
    entry,
    source_path: str,
    discovered_by: str,
    run_id: str,
    profile: str,
    response_meta,
) -> Optional[Dict[str, Any]]:
    url = (entry.url or "").strip()
    if not url:
        return None

    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    if scheme not in {"http", "https"}:
        return None

    context = {
        "entry_id": entry.entry_id,
        "storage_policy": entry.storage_policy,
        "partition": entry.partition,
        "http_status": response_meta.http_status if response_meta else None,
        "content_type": response_meta.content_type if response_meta else None,
        "profile": profile,
    }
    return {
        "url": url,
        "domain": parsed.hostname,
        "scheme": scheme,
        "discovered_by": discovered_by,
        "run_id": run_id,
        "source_path": source_path,
        "context": json.dumps(context),
        "first_seen_utc": entry.timestamp_utc,
        "last_seen_utc": entry.timestamp_utc,
        "cache_key": str(entry.entry_id),
        "cache_filename": "Cache.db",
        "response_code": response_meta.http_status if response_meta else None,
        "content_type": response_meta.content_type if response_meta else None,
    }
