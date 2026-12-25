"""
IE/Legacy Edge File-based Cookies Extractor (INetCookies).

Extracts and parses .cookie files from INetCookies folders and legacy
.txt cookie files from older Windows versions.

These are individual cookie files stored outside the WebCache database.
While WebCache contains cookie metadata, these files contain the actual
cookie content including values.

Cookie File Formats:
- .cookie and .txt: text with nine lines per cookie (``_parse_ie_format``)
- .txt: also the tab-separated Netscape format
- Since Windows 10 1709 the folder holds one file only, deprecated.cookie,
  with a sentence that says that cookies are no longer stored in files

Locations:
- Windows 10+: Users/*/AppData/Local/Microsoft/Windows/INetCookies/
- Legacy: Users/*/AppData/Roaming/Microsoft/Windows/Cookies/
- Edge Legacy: Microsoft.MicrosoftEdge_*/AC/MicrosoftEdge/Cookies/

Forensic Value:
- Contains actual cookie values (WebCache only has metadata)
- May persist after WebCache is cleared
- Low integrity cookies show sandboxed browsing

Dependencies:
- None (pure Python parsing)
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Any, Optional, List

from PySide6.QtWidgets import QWidget

from ....base import BaseExtractor, ExtractorMetadata
from ....callbacks import ExtractorCallbacks
from ...._shared.file_unit import file_unit
from ...._shared.extracted_paths import (
    inventory_path,
    missing_files,
    report_missing_files,
    resolve_stored_path,
    stored_path,
)
from ...._shared.listed_file_read import listed_row, read_listed_file
from ...._shared.file_list_discovery import (
    discover_from_file_list,
    one_row_per_path,
    record_discovery_notes,
    require_file_list,
    abort_on_discovery_error,
    open_listed_partition,
    PartitionUnavailable,
    record_failed_copy,
    record_skipped_partition,
)
from .._patterns import (
    get_all_patterns,
    extract_user_from_path,
    detect_browser_from_path,
)
from core.logging import get_logger
from core.output_paths import OutputNames, safe_name
from core.database import (
    insert_cookie_row,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from ...._shared.run_id import run_id_for


LOGGER = get_logger("extractors.browser.ie_legacy.inetcookies")

# Bits of the flags line, INTERNET_COOKIE_* of wininet.h (0x2 is a session
# cookie)
_FLAG_SECURE = 0x1
_FLAG_HTTPONLY = 0x2000

# Lines of one cookie, the last one is "*"
_COOKIE_LINES = 9
# Third line of a cookie: host and path, always with a slash. Only the path
# can hold spaces (~~local~~/C:\some folder\)
_HOST_PATH = re.compile(r"[^\s/#\x00-\x1f\x7f]+/[^\x00-\x1f\x7f]*")
# Fourth line of a cookie that is not whole: a number, also one that is cut
# off, or nothing; zeros can be the rest of a damaged file
_FLAGS_OR_END = re.compile(r"[0-9]*\x00*|\*")

_FILETIME_EPOCH = datetime(1601, 1, 1, tzinfo=timezone.utc)


class IEINetCookiesExtractor(BaseExtractor):
    """
    Extract and parse file-based IE/Legacy Edge cookies.

    This extractor handles .cookie and .txt cookie files that exist
    outside the WebCache ESE database. These files contain actual
    cookie values, not just metadata.

    Workflow:
    1. Discover .cookie/.txt files in INetCookies and Cookies folders
    2. Copy files to workspace
    3. Parse cookie content
    4. Insert into cookies table
    """

    # Tables the ingestion writes; its earlier rows there are replaced (#155)
    ingestion_tables = ("cookies", "browser_cache_inventory")
    # Earlier versions read these from the wrong lines, and gave every cookie
    # the SameSite value "None", which the files do not have (#273)
    ingestion_not_compared = {
        "cookies": ("expires_utc", "creation_utc", "is_secure", "is_httponly", "samesite")
    }

    @property
    def metadata(self) -> ExtractorMetadata:
        """Return extractor metadata for registry and UI."""
        return ExtractorMetadata(
            name="ie_inetcookies",
            display_name="IE/Edge File Cookies",
            description="Extract file-based cookies (.cookie, .txt) from INetCookies",
            category="browser",
            requires_tools=[],
            can_extract=True,
            can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs) -> tuple[bool, str]:
        """Check if extraction can run."""
        if evidence_fs is None:
            return False, "No evidence filesystem mounted"
        return True, ""

    def can_run_ingestion(self, output_dir: Path) -> tuple[bool, str]:
        """Check if ingestion can run."""
        manifest = output_dir / "manifest.json"
        if not manifest.exists():
            return False, "No manifest.json found - run extraction first"
        return True, ""

    def has_existing_output(self, output_dir: Path) -> bool:
        """Check if output directory has existing extraction output."""
        return (output_dir / "manifest.json").exists()

    def get_config_widget(self, parent: QWidget) -> Optional[QWidget]:
        """No configuration options."""
        return None

    def get_output_dir(
        self,
        case_root: Path,
        evidence_label: str,
        config: Optional[Dict[str, Any]] = None
    ) -> Path:
        """Return output directory for this extractor."""
        return case_root / "evidences" / evidence_label / "ie_inetcookies"

    def run_extraction(
        self,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> bool:
        """
        Extract .cookie and .txt files from INetCookies paths.
        """
        callbacks.on_step("Initializing INetCookies extraction")

        run_id = run_id_for(config)
        LOGGER.info("Starting INetCookies extraction (run_id=%s)", run_id)

        output_dir.mkdir(parents=True, exist_ok=True)

        evidence_id = config.get("evidence_id", 1)
        evidence_label = config.get("evidence_label", "")
        evidence_conn = config.get("evidence_conn")

        collector = self._get_statistics_collector()
        if collector:
            collector.start_run(evidence_id, evidence_label, self.metadata.name, run_id)

        manifest_data = {
            "extractor": self.metadata.name,
            "version": self.metadata.version,
            "schema_version": "1.0.0",
            "run_id": run_id,
            "evidence_id": evidence_id,
            "extraction_timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "extraction_tool": self._get_tool_version(),
            "files": [],
            "partitions_scanned": [],
            "partitions_with_artifacts": [],
            "status": "ok",
            "notes": [],
        }

        # Get patterns
        patterns = get_all_patterns("inetcookies")
        callbacks.on_step(f"Searching {len(patterns)} cookie file patterns")

        # Discover files via file_list only (fail-fast when unavailable).
        try:
            count = require_file_list(evidence_conn, evidence_id)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "cookie files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )

        callbacks.on_step(f"Using file_list index for discovery ({count:,} files indexed)")
        include_deleted = config.get("include_deleted", False)
        try:
            result = discover_from_file_list(
                evidence_conn, evidence_id,
                path_patterns=patterns,
                exclude_deleted=not include_deleted,
            )
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "cookie files", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
        # One row per path: a deleted row is read by its path, and for a path
        # that has a live row that would give the live file again (#159)
        result = one_row_per_path(result)
        record_discovery_notes(manifest_data, callbacks, result.notes)
        # Convert FileListMatch objects to expected dict format
        discovered_files = [
            {
                "logical_path": m.file_path,
                "filename": m.file_name,
                "partition_index": m.partition_index,
                **listed_row(m),
            }
            for m in result.get_all_matches()
        ]

        if not discovered_files:
            manifest_data["notes"].append("No cookie files found")
            callbacks.on_log("No cookie files found", "warning")
            if collector:
                collector.finish_run(evidence_id, self.metadata.name, status="no_artifacts")
            (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))
            return True

        callbacks.on_log(f"Found {len(discovered_files)} cookie files", "info")
        callbacks.on_progress(0, len(discovered_files), "Extracting cookie files")

        # Process each file
        partitions_with_artifacts = set()

        # Group files by partition to avoid reopening the same partition repeatedly
        files_by_partition: Dict[int, List[Dict]] = {}
        for file_info in discovered_files:
            partition_index = file_info.get("partition_index", 0)
            files_by_partition.setdefault(partition_index, []).append(file_info)

        total_files = len(discovered_files)
        file_index = 0

        # Every file is read from the partition the file list gives for it.
        # A partition that cannot be read is skipped (#79, #90, #111).
        # The names of the copies of this run: two files with the same name
        # (in two folders of one user) never share one copy
        output_names = OutputNames(output_dir, own_names=["manifest.json"])
        for partition_index in sorted(files_by_partition.keys()):
            try:
                with open_listed_partition(evidence_fs, partition_index) as fs_to_use:
                    for file_info in files_by_partition[partition_index]:
                        if callbacks.is_cancelled():
                            manifest_data["status"] = "cancelled"
                            break

                        file_index += 1
                        callbacks.on_progress(
                            file_index, total_files,
                            f"Extracting {file_info.get('filename', 'file')}"
                        )

                        try:
                            logical_path = file_info.get("logical_path", "")
                            user = extract_user_from_path(logical_path)
                            browser = detect_browser_from_path(logical_path)

                            is_low_integrity = "/low/" in logical_path.lower() or "\\low\\" in logical_path.lower()

                            # User and file name come from the evidence path
                            out_path = output_names.unique(
                                f"p{partition_index}/{safe_name(user)}/{safe_name(Path(logical_path).name)}",
                                logical_path,
                            )
                            out_path.parent.mkdir(parents=True, exist_ok=True)

                            read = read_listed_file(fs_to_use, logical_path, file_info)
                            content = read.content
                            out_path.write_bytes(content)

                            md5 = hashlib.md5(content).hexdigest()
                            sha256 = hashlib.sha256(content).hexdigest()

                            manifest_data["files"].append({
                                "logical_path": logical_path,
                                "extracted_path": stored_path(out_path, output_dir),
                                "user": user,
                                "browser": browser,
                                "partition_index": partition_index,
                                "size_bytes": len(content),
                                "md5": md5,
                                "sha256": sha256,
                                "is_low_integrity": is_low_integrity,
                                "artifact_type": "inetcookies",
                                **read.record(),
                            })
                            partitions_with_artifacts.add(partition_index)

                        except Exception as e:
                            error_msg = f"Failed to extract {file_info.get('logical_path', 'unknown')}: {e}"
                            LOGGER.error(error_msg, exc_info=True)
                            callbacks.on_error(error_msg, "")
                            record_failed_copy(
                                manifest_data, callbacks, file_info.get("logical_path", ""),
                                partition_index, e,
                            )
                            if collector:
                                collector.report_failed(evidence_id, self.metadata.name, files=1)
            except PartitionUnavailable as exc:
                record_skipped_partition(
                    manifest_data, callbacks, partition_index,
                    [
                        file_info.get("logical_path", "")
                        for file_info in files_by_partition[partition_index]
                    ],
                    exc.reason, "cookie file",
                )
                file_index += len(files_by_partition[partition_index])

        manifest_data["partitions_with_artifacts"] = sorted(partitions_with_artifacts)

        if collector:
            status = "success" if manifest_data["status"] == "ok" else manifest_data["status"]
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_step("Writing manifest")
        (output_dir / "manifest.json").write_text(json.dumps(manifest_data, indent=2))

        # Record extracted files to audit table
        from extractors._shared.extracted_files_audit import record_browser_files
        record_browser_files(
            evidence_conn=config.get("evidence_conn"),
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=self.metadata.name,
            extractor_version=self.metadata.version,
            manifest_data=manifest_data,
            callbacks=callbacks,
        )

        LOGGER.info(
            "INetCookies extraction complete: %d files, status=%s",
            len(manifest_data["files"]),
            manifest_data["status"],
        )

        return manifest_data["status"] != "error"

    def run_ingestion(
        self,
        output_dir: Path,
        evidence_conn,
        evidence_id: int,
        config: Dict[str, Any],
        callbacks: ExtractorCallbacks
    ) -> Dict[str, int]:
        """
        Parse extracted cookie files and ingest into database.
        """
        callbacks.on_step("Reading manifest")
        manifest_path = output_dir / "manifest.json"

        if not manifest_path.exists():
            callbacks.on_error("Manifest not found", str(manifest_path))
            return {"cookies": 0}

        manifest_data = json.loads(manifest_path.read_text())
        run_id = manifest_data.get("run_id") or run_id_for(config)
        evidence_label = config.get("evidence_label", "")
        files = manifest_data.get("files", [])

        # A file the manifest names and that is not there stops the run
        # before anything is written (#174)
        missing = missing_files(
            (
                f.get("extracted_path")
                for f in files
                if f.get("copy_status") != "error"
            ),
            output_dir,
        )
        if missing:
            report_missing_files(
                callbacks, missing,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                evidence_label=evidence_label, run_id=run_id,
            )
            return {"cookies": 0}

        if not files:
            callbacks.on_log("No cookie files to process", "warning")
            return {"cookies": 0}

        collector = self._get_statistics_collector()
        if collector:
            collector.continue_run(evidence_id, evidence_label, self.metadata.name, run_id)

        total_cookies = 0
        failed_files = 0

        callbacks.on_progress(0, len(files), "Parsing cookie files")

        for i, file_entry in enumerate(files):
            if callbacks.is_cancelled():
                break

            callbacks.on_progress(i + 1, len(files), f"Parsing {file_entry.get('user', 'unknown')} cookies")

            inventory_id = None
            try:
                # The stored path is relative to the output folder; one of an
                # earlier version is absolute and is mapped to it (#174)
                extracted_path = resolve_stored_path(file_entry["extracted_path"], output_dir)

                if not extracted_path.exists():
                    callbacks.on_log(f"File not found: {extracted_path}", "warning")
                    failed_files += 1
                    continue

                # Register inventory
                inventory_id = insert_browser_inventory(
                    evidence_conn,
                    evidence_id=evidence_id,
                    browser=file_entry.get("browser", "ie"),
                    artifact_type="inetcookies",
                    run_id=run_id,
                    extracted_path=inventory_path(extracted_path, output_dir),
                    extraction_status="ok",
                    extraction_timestamp_utc=manifest_data.get("extraction_timestamp_utc"),
                    logical_path=file_entry.get("logical_path", ""),
                    profile=file_entry.get("user"),
                    partition_index=file_entry.get("partition_index"),
                    extraction_tool=manifest_data.get("extraction_tool"),
                    file_size_bytes=file_entry.get("size_bytes"),
                    file_md5=file_entry.get("md5"),
                    file_sha256=file_entry.get("sha256"),
                )

                # Parse and insert; a file that fails leaves no row
                with file_unit(evidence_conn) as conn:
                    cookies = self._parse_cookie_file(
                        extracted_path,
                        file_entry,
                        run_id,
                        evidence_id,
                        conn,
                        callbacks,
                    )

                    update_inventory_ingestion_status(
                        conn,
                        inventory_id=inventory_id,
                        status="ok",
                        records_parsed=cookies,
                    )

                total_cookies += cookies

            except Exception as e:
                error_msg = f"Failed to parse {file_entry.get('extracted_path')}: {e}"
                LOGGER.error(error_msg, exc_info=True)
                callbacks.on_error(error_msg, "")
                failed_files += 1
                if inventory_id:
                    update_inventory_ingestion_status(
                        evidence_conn,
                        inventory_id=inventory_id,
                        status="error",
                        notes=str(e),
                    )

        evidence_conn.commit()

        if collector:
            collector.report_ingested(evidence_id, self.metadata.name, records=total_cookies)
            if failed_files:
                collector.report_failed(evidence_id, self.metadata.name, files=failed_files)
            status = "success" if failed_files == 0 else "partial"
            collector.finish_run(evidence_id, self.metadata.name, status=status)

        callbacks.on_log(f"Ingested {total_cookies} cookies from file-based storage", "info")

        return {"cookies": total_cookies, "failed_files": failed_files}

    # =========================================================================
    # Private Helper Methods
    # =========================================================================

    def _get_statistics_collector(self):
        """Get StatisticsCollector instance."""
        try:
            from core.statistics_collector import StatisticsCollector
            return StatisticsCollector.get_instance()
        except Exception:
            return None

    def _get_tool_version(self) -> str:
        """Build extraction tool version string."""
        return f"{self.metadata.name}:{self.metadata.version}"

    def _parse_cookie_file(
        self,
        file_path: Path,
        file_entry: Dict,
        run_id: str,
        evidence_id: int,
        evidence_conn,
        callbacks: ExtractorCallbacks,
    ) -> int:
        """
        Parse a .cookie or .txt cookie file.

        Returns number of cookies parsed.
        """
        user = file_entry.get("user", "unknown")
        browser = file_entry.get("browser", "ie")
        source_path = file_entry.get("logical_path", "")
        partition_index = file_entry.get("partition_index", 0)
        is_low_integrity = file_entry.get("is_low_integrity", False)
        discovered_by = f"{self.metadata.name}:{self.metadata.version}:{run_id}"

        text = self._decode(file_path.read_bytes())
        cookies = self._parse_ie_format(text)
        if not cookies and file_path.suffix.lower() == ".txt":
            cookies = self._parse_netscape_format(text)

        # Insert cookies
        inserted = 0
        for cookie in cookies:
            insert_cookie_row(
                evidence_conn,
                evidence_id=evidence_id,
                browser=browser,
                profile=user,
                domain=cookie.get("domain", ""),
                name=cookie.get("name", ""),
                path=cookie.get("path"),
                value=cookie.get("value", ""),
                creation_utc=cookie.get("creation_utc"),
                last_access_utc=cookie.get("last_access_utc"),
                expires_utc=cookie.get("expires_utc"),
                is_secure=cookie.get("is_secure"),
                is_httponly=cookie.get("is_httponly"),
                source_path=source_path,
                discovered_by=discovered_by,
                run_id=run_id,
                partition_index=partition_index,
                notes=f"low_integrity={is_low_integrity}" if is_low_integrity else None,
            )
            inserted += 1

        return inserted

    @staticmethod
    def _decode(content: bytes) -> str:
        """The text of a cookie file, which is not UTF-16 as a rule. Zero
        bytes alone do not make it that: the end of a damaged file can be
        zeros (#273)."""
        if content.startswith((b"\xff\xfe", b"\xfe\xff")):
            return content.decode("utf-16", errors="replace")
        if content[1:2] == content[3:4] == b"\x00" and content[0] and content[2]:
            return content.decode("utf-16-le", errors="replace")
        try:
            return content.decode("utf-8-sig")
        except UnicodeDecodeError:
            return content.decode("latin-1")

    def _parse_ie_format(self, text: str) -> List[Dict]:
        """
        Parse the cookie files of Internet Explorer and legacy Edge.

        Nine lines per cookie:
        1. name
        2. value
        3. host and path (example.com/)
        4. flags
        5. 6. expiry, FILETIME, low and high part
        7. 8. creation, FILETIME, low and high part
        9. *

        A part without a host and path in its third line is no cookie, nor is
        one of another length whose fourth line is no number. Of a cookie
        that ends early, what is missing is None; the last line of a file
        that has no line end is taken for one that is cut off.
        """
        lines = [line.removesuffix("\r") for line in text.split("\n")]
        cookies = []
        start = 0
        while start < len(lines):
            begin = start = self._start_of_cookie(lines, start)
            complete = self._is_complete(lines, start)
            if complete:
                end = start + _COOKIE_LINES - 1
            else:
                # Name and value can be "*" too: the end is looked for after them
                end = next(
                    (i for i in range(start + 3, len(lines)) if lines[i] == "*"), len(lines)
                )
            part = lines[start:end]
            start = end + 1
            if not complete and not self._is_cookie(lines, begin):
                continue

            cut_off = end == len(lines)
            lines_after_host = part[3:-1] if cut_off else part[3:]
            numbers = [self._number(line) for line in lines_after_host[:5]]
            flags, *times = numbers + [None] * (5 - len(numbers))
            domain, _, path = part[2].partition("/")
            cookies.append({
                "name": part[0],
                "value": part[1],
                "domain": domain,
                "path": None if cut_off and len(part) == 3 else f"/{path}",
                "expires_utc": self._filetime(*times[:2]),
                "creation_utc": self._filetime(*times[2:]),
                "is_secure": None if flags is None else bool(flags & _FLAG_SECURE),
                "is_httponly": None if flags is None else bool(flags & _FLAG_HTTPONLY),
            })

        return cookies

    @staticmethod
    def _is_complete(lines: List[str], start: int) -> bool:
        """Whether the nine lines of a cookie begin at ``start``."""
        part = lines[start:start + _COOKIE_LINES]
        return (
            len(part) == _COOKIE_LINES and part[-1] == "*" and "*" not in part[3:-1]
            and _HOST_PATH.fullmatch(part[2]) is not None
        )

    @staticmethod
    def _is_cookie(lines: List[str], start: int) -> bool:
        """Whether a cookie that is not whole can begin at ``start``."""
        return (
            start + 2 < len(lines) and _HOST_PATH.fullmatch(lines[start + 2]) is not None
            and (start + 3 == len(lines) or _FLAGS_OR_END.fullmatch(lines[start + 3]) is not None)
        )

    def _start_of_cookie(self, lines: List[str], start: int) -> int:
        """``start``, or a line after it when empty lines come before the
        cookie. The first line of a cookie without a name is empty too."""
        if lines[start]:
            return start
        first_text = next((i for i in range(start, len(lines)) if lines[i]), start)
        candidates = (start, max(start, first_text - 1), first_text)
        for fits in (self._is_complete, self._is_cookie):
            for candidate in candidates:
                if fits(lines, candidate):
                    return candidate
        return start

    @staticmethod
    def _number(line: str) -> Optional[int]:
        """An unsigned number of 32 bits, or None."""
        if not re.fullmatch(r"[0-9]{1,10}", line):
            return None
        number = int(line)
        return number if number <= 0xFFFFFFFF else None

    @staticmethod
    def _filetime(low: Optional[int], high: Optional[int]) -> Optional[str]:
        """A time as ISO 8601 text. Cookies often have an expiry far in the
        future (the year 9999), which ``filetime_to_iso`` does not convert."""
        if low is None or high is None or not (low or high):
            return None
        try:
            time = _FILETIME_EPOCH + timedelta(microseconds=((high << 32) | low) // 10)
        except OverflowError:
            return None
        return time.isoformat()

    def _parse_netscape_format(self, text: str) -> List[Dict]:
        """
        Parse a cookie file in the Netscape format.

        Format (tab-separated):
        domain\tflag\tpath\tsecure\texpiration\tname\tvalue
        """
        cookies = []

        for line in text.strip().split("\n"):
            line = line.strip()
            if not line or line.startswith("#"):
                continue

            parts = line.split("\t")
            if len(parts) < 7:
                continue

            domain = parts[0]
            # flag = parts[1]  # HTTP-only flag
            path = parts[2]
            is_secure = parts[3].lower() == "true"
            expiration = parts[4]
            name = parts[5]
            value = parts[6] if len(parts) > 6 else ""

            # Parse expiration (Unix timestamp)
            expires_utc = None
            try:
                exp_ts = int(expiration)
                if exp_ts > 0:
                    expires_utc = datetime.fromtimestamp(exp_ts, tz=timezone.utc).isoformat()
            except (ValueError, OSError, OverflowError):
                pass

            cookies.append({
                "name": name,
                "value": value,
                "domain": domain,
                "path": path,
                "expires_utc": expires_utc,
                "is_secure": is_secure,
                "is_httponly": None,  # Not in Netscape format
            })

        return cookies
