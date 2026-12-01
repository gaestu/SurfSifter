"""Safari Cache extractor implementation."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from PySide6.QtWidgets import QLabel, QWidget

from core.logging import get_logger
from extractors._shared.extracted_files_audit import record_browser_files
from extractors._shared.file_list_discovery import (
    FileListQueryError,
    abort_on_file_list_error,
    open_partition_for_extraction,
    get_ewf_paths_from_evidence_fs,
    unreadable_partition_reason,
    record_skipped_partition,
)
from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from .._discovery import discover_safari_files, discover_safari_files_fallback
from .._patterns import extract_user_from_path, get_patterns
from .ingestion import CacheIngestionHandler

LOGGER = get_logger("extractors.browser.safari.cache")

_CACHE_DB_NAMES = {"Cache.db", "Cache.db-wal", "Cache.db-journal", "Cache.db-shm"}

# Subdirectory patterns that identify WebKitCache / NetworkCache artifacts
_WEBKIT_CACHE_MARKERS = ("/WebKitCache/", "/WebKit/NetworkCache/")
_CACHE_STORAGE_MARKER = "/WebKit/CacheStorage/"


class SafariCacheExtractor(BaseExtractor):
    """Extract Safari cache database and fsCachedData files."""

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

    def get_status_widget(
        self,
        parent: QWidget,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
    ) -> QWidget:
        manifest_path = self._find_latest_manifest(output_dir)
        if not manifest_path:
            return QLabel("Safari Cache\nNo extraction run yet", parent)
        try:
            manifest = json.loads(manifest_path.read_text())
            files = manifest.get("files", [])
            cache_db_count = sum(1 for f in files if f.get("artifact_type") == "cache_db")
            fs_count = sum(1 for f in files if f.get("artifact_type") == "fscached_data")
            webkit_count = sum(
                1 for f in files
                if (f.get("artifact_type") or "").startswith("webkit_cache")
            )
            text = (
                "Safari Cache\n"
                f"Run ID: {manifest.get('run_id', 'N/A')}\n"
                f"Cache DB Files: {cache_db_count}\n"
                f"fsCachedData Files: {fs_count}\n"
                f"WebKitCache Files: {webkit_count}"
            )
        except Exception:
            text = "Safari Cache\nFailed to read manifest"
        return QLabel(text, parent)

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
        run_id = self._generate_run_id()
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

        # Multi-partition discovery with fallback to filesystem iteration
        evidence_conn = config.get("evidence_conn")
        try:
            files_by_partition = discover_safari_files(
                evidence_conn, evidence_id,
                artifact_names=["cache"],
                callbacks=callbacks,
            )
        except FileListQueryError as exc:
            return abort_on_file_list_error(
                exc, "Safari cache files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                manifest_path=run_dir / "manifest.json",
            )
        if not files_by_partition:
            files_by_partition = discover_safari_files_fallback(
                evidence_fs, artifact_names=["cache"], callbacks=callbacks,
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

        # Files of a partition that cannot be opened are not copied (#79).
        # They are taken out before grouping, because the groups below are
        # looked up by path only.
        for part_idx in sorted(files_by_partition):
            skip_reason = unreadable_partition_reason(evidence_fs, part_idx)
            if skip_reason:
                record_skipped_partition(
                    manifest_data, callbacks, part_idx,
                    [f["logical_path"] for f in files_by_partition[part_idx]],
                    skip_reason, "cache file",
                )
                del files_by_partition[part_idx]

        # Flatten for grouping — cache groups by Cache.db root
        all_discovered = []
        for part_idx, file_list in files_by_partition.items():
            for f in file_list:
                all_discovered.append((part_idx, f["logical_path"]))

        discovered_paths = [path for _, path in all_discovered]
        cache_db_paths = sorted(p for p in discovered_paths if Path(p).name == "Cache.db")

        if not cache_db_paths:
            # After a skip above, the status and the note are already set
            if manifest_data["status"] == "ok":
                manifest_data["status"] = "skipped"
                manifest_data["notes"].append("No Safari Cache.db files found")
        else:
            ewf_paths = get_ewf_paths_from_evidence_fs(evidence_fs)
            current_partition = getattr(evidence_fs, "partition_index", 0)

            # Build partition lookup for each path
            path_to_partition: Dict[str, int] = {}
            path_to_inode: Dict[str, Optional[int]] = {}
            for part_idx, file_list in files_by_partition.items():
                for f in file_list:
                    path_to_partition[f["logical_path"]] = part_idx
                    path_to_inode[f["logical_path"]] = f.get("inode")

            for cache_db_path in cache_db_paths:
                if callbacks.is_cancelled():
                    manifest_data["status"] = "cancelled"
                    manifest_data["notes"].append("Extraction cancelled by user")
                    break

                cache_root = str(Path(cache_db_path).parent)
                group_id = hashlib.sha1(cache_root.encode("utf-8", errors="ignore")).hexdigest()[:12]
                group_dir = run_dir / f"cache_{group_id}"
                group_dir.mkdir(parents=True, exist_ok=True)

                group_paths = self._collect_group_paths(cache_db_path, discovered_paths)
                partition_idx = path_to_partition.get(cache_db_path, current_partition)

                if ewf_paths is not None and partition_idx != current_partition:
                    ctx = open_partition_for_extraction(ewf_paths, partition_idx)
                else:
                    ctx = open_partition_for_extraction(evidence_fs, None)

                with ctx as fs_to_use:
                    for source_path in sorted(group_paths):
                        file_info = self._extract_file(fs_to_use, source_path, group_dir, run_dir)
                        if file_info:
                            file_info["group_id"] = group_id
                            file_info["partition_index"] = partition_idx
                            inode = path_to_inode.get(source_path)
                            if inode:
                                file_info["inode"] = inode
                            manifest_data["files"].append(file_info)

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

        # Ensure companion files are attempted even if glob discovery missed them.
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
    ) -> Optional[Dict[str, Any]]:
        try:
            content = evidence_fs.read_file(source_path)
        except Exception:
            return None

        try:
            source_name = Path(source_path).name
            normalized = source_path.replace("\\", "/")
            artifact_type, rel_dest = self._classify_cache_file(normalized, source_name, source_path)
            if artifact_type is None or rel_dest is None:
                return None

            dest_path = group_dir / rel_dest
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            dest_path.write_bytes(content)

            md5 = hashlib.md5(content).hexdigest()
            sha256 = hashlib.sha256(content).hexdigest()
            user = extract_user_from_path(source_path) or "unknown"
            extracted_path = str(dest_path.relative_to(run_dir.parent))
            return {
                "local_path": str(dest_path),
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
            }
        except Exception as exc:
            LOGGER.debug("Failed to extract Safari cache file %s: %s", source_path, exc)
            return None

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
        manifests = sorted(output_dir.glob("*/manifest.json"))
        if manifests:
            return manifests[-1]
        fallback = output_dir / "manifest.json"
        if fallback.exists():
            return fallback
        return None

    def _generate_run_id(self) -> str:
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"{timestamp}_{str(uuid.uuid4())[:8]}"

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
