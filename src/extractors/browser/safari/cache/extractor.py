"""Safari Cache extractor implementation."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from PySide6.QtWidgets import QWidget

from core.logging import get_logger
from core.output_paths import OutputNames, safe_relative_path
from extractors._shared.output_reuse import run_manifests_by_time
from extractors._shared.extracted_files_audit import record_browser_files
from extractors._shared.extracted_paths import stored_path
from extractors._shared.file_list_discovery import (
    abort_on_discovery_error,
    record_skipped_partition,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
)
from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.listed_file_read import read_listed_file
from .._discovery import discover_safari_files
from .._patterns import extract_user_from_path, get_patterns
from .ingestion import CacheIngestionHandler
from ...._shared.run_id import run_id_for

LOGGER = get_logger("extractors.browser.safari.cache")

_CACHE_DB_NAMES = {"Cache.db", "Cache.db-wal", "Cache.db-journal", "Cache.db-shm"}

# Subdirectory patterns that identify WebKitCache / NetworkCache artifacts
_WEBKIT_CACHE_MARKERS = ("/WebKitCache/", "/WebKit/NetworkCache/")
_CACHE_STORAGE_MARKER = "/WebKit/CacheStorage/"


class SafariCacheExtractor(BaseExtractor):
    """Extract Safari cache database and fsCachedData files."""

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = (
        "urls",
        "image_discoveries",
        "browser_cache_inventory",
        "extraction_warnings",
    )

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name="safari_cache",
            display_name="Safari Cache",
            description="Extract Safari Cache.db and cached response bodies",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        manifest_path = self._find_latest_manifest(output_dir)
        if not manifest_path:
            return False, "No extraction manifest found - run extraction first"
        try:
            manifest = json.loads(manifest_path.read_text())
        except Exception as exc:
            return False, f"Failed to read manifest: {exc}"
        if not isinstance(manifest, dict):
            # JSON, but not an object (#214)
            name = manifest_path.relative_to(output_dir).as_posix()
            return False, f"Manifest {name} is not a JSON object - re-run extraction"
        status = manifest.get("status", "ok")
        # A partial run (#79: files of a partition that cannot be opened were
        # skipped) still has the files that were copied
        if status not in ("ok", "partial"):
            return False, f"Extraction status is {status!r} - re-run extraction"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        return self._find_latest_manifest(output_dir) is not None

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No configuration options."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None,
    ) -> Path:
        return case_root / "evidences" / evidence_label / "safari_cache"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> bool:
        run_id = run_id_for(config)
        evidence_id = config.get("evidence_id", 1)
        output_dir.mkdir(parents=True, exist_ok=True)
        run_dir = output_dir / run_id
        run_dir.mkdir(parents=True, exist_ok=True)

        manifest_data: Dict[str, Any] = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "e01_context": self._get_e01_context(evidence_fs),
            "files": [],
            "status": "ok",
            "notes": [],
        }

        callbacks.on_step("Discovering Safari cache files")

        # Discovery through the file list, on all partitions
        evidence_conn = config.get("evidence_conn")
        try:
            files_by_partition = discover_safari_files(
                evidence_conn, evidence_id,
                artifact_names=["cache"],
                callbacks=callbacks,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "Safari cache files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                manifest_path=run_dir / "manifest.json",
            )

        # Apply cache-specific path filtering
        for part_idx in list(files_by_partition.keys()):
            files_by_partition[part_idx] = [
                f for f in files_by_partition[part_idx]
                if self._is_supported_cache_path(f["logical_path"])
            ]
            if not files_by_partition[part_idx]:
                del files_by_partition[part_idx]

        manifest_data["multi_partition"] = len(files_by_partition) > 1
        manifest_data["partitions_scanned"] = sorted(files_by_partition.keys())

        # A cache is grouped by its Cache.db folder, with the files of the
        # same partition only: every file is read from the partition the file
        # list gives for it (#111).
        paths_by_partition: Dict[int, List[str]] = {
            part_idx: [f["logical_path"] for f in file_list]
            for part_idx, file_list in files_by_partition.items()
        }
        cache_dbs = sorted(
            (path, part_idx)
            for part_idx, paths in paths_by_partition.items()
            for path in paths
            if Path(path).name == "Cache.db"
        )

        if not cache_dbs:
            manifest_data["status"] = "skipped"
            manifest_data["notes"].append("No Safari Cache.db files found")
        else:
            path_to_inode: Dict[tuple, Optional[int]] = {
                (part_idx, f["logical_path"]): f.get("inode")
                for part_idx, file_list in files_by_partition.items()
                for f in file_list
            }
            # The file list row (dict of discover_safari_files) of each listed
            # path, for its read (#227); a companion without a row is read
            # by its path
            path_to_row: Dict[tuple, Dict[str, Any]] = {
                (part_idx, f["logical_path"]): f
                for part_idx, file_list in files_by_partition.items()
                for f in file_list
            }
            # A Cache.db folder found on more than one partition gets a group
            # per partition; otherwise the group id is that of the folder alone.
            root_partitions: Dict[str, set] = {}
            for cache_db_path, part_idx in cache_dbs:
                root_partitions.setdefault(str(Path(cache_db_path).parent), set()).add(part_idx)

            for cache_db_path, partition_idx in cache_dbs:
                if callbacks.is_cancelled():
                    manifest_data["status"] = "cancelled"
                    manifest_data["notes"].append("Extraction cancelled by user")
                    break

                cache_root = str(Path(cache_db_path).parent)
                group_key = cache_root
                if len(root_partitions[cache_root]) > 1:
                    group_key = f"p{partition_idx}:{cache_root}"
                group_id = hashlib.sha1(group_key.encode("utf-8", errors="ignore")).hexdigest()[:12]

                partition_paths = paths_by_partition[partition_idx]
                listed_paths = set(partition_paths)
                group_paths = self._collect_group_paths(cache_db_path, partition_paths)

                try:
                    with open_listed_partition(evidence_fs, partition_idx) as fs_to_use:
                        group_dir = run_dir / f"cache_{group_id}"
                        group_dir.mkdir(parents=True, exist_ok=True)
                        # No two files of the group in one copy
                        group_names = OutputNames(group_dir)
                        for source_path in sorted(group_paths):
                            try:
                                file_info = self._extract_file(
                                    fs_to_use, source_path, group_dir, run_dir, group_names,
                                    row=path_to_row.get((partition_idx, source_path)),
                                )
                            except Exception as exc:
                                # Companion files without a file list row are
                                # only tried; a listed file that cannot be
                                # copied leaves the run partial (#90).
                                if source_path in listed_paths:
                                    record_failed_copy(
                                        manifest_data, callbacks, source_path,
                                        partition_idx, exc,
                                    )
                                else:
                                    LOGGER.debug(
                                        "Safari cache companion %s not copied: %s",
                                        source_path, exc,
                                    )
                                continue
                            if file_info:
                                file_info["group_id"] = group_id
                                file_info["partition_index"] = partition_idx
                                inode = path_to_inode.get((partition_idx, source_path))
                                if inode:
                                    file_info["inode"] = inode
                                manifest_data["files"].append(file_info)
                except PartitionUnavailable as exc:
                    record_skipped_partition(
                        manifest_data, callbacks, partition_idx,
                        [path for path in group_paths if path in listed_paths],
                        exc.reason, "cache file",
                    )

        manifest_path = run_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest_data, indent=2))

        record_browser_files(
            evidence_conn=config.get("evidence_conn"),
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            manifest_data=manifest_data,
            callbacks=callbacks,
        )
        callbacks.on_step("Safari cache extraction complete")
        return manifest_data["status"] not in {"error", "cancelled"}

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks,
    ) -> Dict[str, Any]:
        handler = CacheIngestionHandler(
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
        )
        return handler.run(output_dir, evidence_conn, evidence_id, config, callbacks)

    def _is_supported_cache_path(self, path_str: str) -> bool:
        path = path_str.replace("\\", "/")
        name = Path(path).name
        # Cache.db SQLite files
        if name in _CACHE_DB_NAMES:
            return True
        # fsCachedData blobs
        if "/fsCachedData/" in path:
            return True
        # WebKitCache / NetworkCache records and blobs
        for marker in _WEBKIT_CACHE_MARKERS:
            if marker in path:
                # Accept Records (metadata + body companions) and Blobs
                if "/Records/" in path or "/Blobs/" in path:
                    return True
                # salt file — useful for forensic context
                if name == "salt":
                    return True
        # WebKit/CacheStorage entries
        if _CACHE_STORAGE_MARKER in path:
            return True
        return False

    def _collect_group_paths(self, cache_db_path: str, discovered: List[str]) -> List[str]:
        root = str(Path(cache_db_path).parent).rstrip("/")
        selected = set()

        for item in discovered:
            normalized = item.rstrip("/")
            # fsCachedData blobs under this cache root
            if normalized.startswith(f"{root}/fsCachedData/"):
                selected.add(item)
            # WebKitCache and NetworkCache entries under this cache root
            elif normalized.startswith(f"{root}/WebKitCache/"):
                selected.add(item)
            elif normalized.startswith(f"{root}/WebKit/NetworkCache/"):
                selected.add(item)
            elif normalized.startswith(f"{root}/WebKit/CacheStorage/"):
                selected.add(item)
            elif (
                normalized == cache_db_path
                or (
                    Path(normalized).name in _CACHE_DB_NAMES
                    and str(Path(normalized).parent) == root
                )
            ):
                selected.add(item)

        # Companion files next to a Cache.db that the file list found are
        # attempted even without a file list row of their own.
        for name in _CACHE_DB_NAMES:
            candidate = f"{root}/{name}"
            selected.add(candidate)

        return sorted(selected)

    def _extract_file(
        self,
        evidence_fs,
        source_path: str,
        group_dir: Path,
        run_dir: Path,
        names: Optional[OutputNames] = None,
        row: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Copy one cache file, with its file list row (``row``, the dict of
        ``discover_safari_files``; None for a companion file without a row,
        which is read by its path; #227).

        Raises if the file cannot be read or written; returns None for a file
        that is not of a cache type.
        """
        read = read_listed_file(evidence_fs, source_path, row)
        content = read.content

        source_name = Path(source_path).name
        normalized = source_path.replace("\\", "/")
        artifact_type, rel_dest = self._classify_cache_file(normalized, source_name, source_path)
        if artifact_type is None or rel_dest is None:
            return None

        # Every part of the path comes from the evidence: each is made one
        # safe name, and the copy stays below the folder of its group
        if names is None:
            names = OutputNames(group_dir)
        dest_path = names.unique(safe_relative_path(rel_dest.as_posix()), source_path)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(content)

        md5 = hashlib.md5(content).hexdigest()
        sha256 = hashlib.sha256(content).hexdigest()
        user = extract_user_from_path(source_path) or "unknown"
        # Relative to the output folder, the folder of the runs (#174)
        extracted_path = stored_path(dest_path, run_dir.parent)
        return {
            "local_path": extracted_path,
            "extracted_path": extracted_path,
            "source_path": source_path,
            "artifact_type": artifact_type,
            "browser": "safari",
            "user": user,
            "md5": md5,
            "sha256": sha256,
            "size_bytes": len(content),
            "partition_index": None,
            "fs_type": None,
            **read.record(),
        }

    @staticmethod
    def _classify_cache_file(
        normalized: str, source_name: str, source_path: str,
    ) -> tuple[Optional[str], Optional[Path]]:
        """Determine artifact_type and relative destination for a cache file."""
        if "/fsCachedData/" in normalized:
            return "fscached_data", Path("fsCachedData") / source_name
        if source_name in _CACHE_DB_NAMES:
            return "cache_db", Path(source_name)

        # WebKitCache / NetworkCache files — preserve directory structure
        for marker in _WEBKIT_CACHE_MARKERS:
            idx = normalized.find(marker)
            if idx >= 0:
                # Preserve path relative to marker: e.g. "WebKitCache/Version 12/Blobs/ABC"
                marker_name = marker.strip("/").split("/")[-1]  # "WebKitCache" or "NetworkCache"
                rel = normalized[idx + 1:]  # strip leading /
                if rel.startswith("WebKit/"):
                    rel = rel[len("WebKit/"):]  # "NetworkCache/Version .../..."
                return f"webkit_cache_{marker_name.lower()}", Path(rel)

        # CacheStorage
        if _CACHE_STORAGE_MARKER in normalized:
            idx = normalized.find(_CACHE_STORAGE_MARKER)
            rel = normalized[idx + 1:]  # "WebKit/CacheStorage/..."
            if rel.startswith("WebKit/"):
                rel = rel[len("WebKit/"):]
            return "cache_storage", Path(rel)

        return None, None

    def _find_latest_manifest(self, output_dir: Path) -> Optional[Path]:
        manifests = run_manifests_by_time(output_dir)
        if manifests:
            return manifests[-1]
        fallback = output_dir / "manifest.json"
        if fallback.exists():
            return fallback
        return None

    def _get_e01_context(self, evidence_fs) -> Dict[str, Any]:
        try:
            source_path = getattr(evidence_fs, "source_path", None)
            fs_type = getattr(evidence_fs, "fs_type", "unknown")
            return {
                "image_path": str(source_path) if source_path else None,
                "fs_type": fs_type if isinstance(fs_type, str) else "unknown",
            }
        except Exception:
            return {"image_path": None, "fs_type": "unknown"}
