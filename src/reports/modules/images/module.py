"""Images Report Module.

Displays a grid of images with hash, timestamp, and optional filepath.
Filters by tag and hash match.

When the images shown were found by Filesystem Images on more than one
partition, each card says on which partitions (issue #122).

The name under an image is the name shown, worked out from the finds
(``core.database.helpers.image_names``), and with "Include Sources" each card
lists every source of its image with its fact: the path on the evidence, the
URL of a cache entry, the offset of a carver (issue #158,
``reports.image_sources``).
"""

from __future__ import annotations

import base64
import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional

from jinja2 import FileSystemLoader
from reports.jinja_environment import report_environment

from ...dates import format_datetime
from ...image_sources import IMAGES_CARD, card_values, image_source_lines
from ...partitions import fetch_image_partitions, image_partition_labels
from ..base import (
    BaseReportModule,
    FilterField,
    FilterType,
    ModuleMetadata,
)
from core.database.helpers.image_names import image_name_sql_for
from core.database.helpers.image_times import (
    ImageTimeSql,
    NO_IMAGE_TIME,
    image_time_label,
    image_time_sql_for,
)
from core.image_codecs import PIL_AVAILABLE, thumbnail_to_jpeg_bytes
from core.image_paths import evidence_workspace_root, resolve_case_image_path
from reports.paths import get_module_template_dir

_SQL_CHUNK_SIZE = 500

HAS_PIL = PIL_AVAILABLE

# Module directory for template resolution
_MODULE_DIR = get_module_template_dir(__file__)


class ImagesModule(BaseReportModule):
    """Module for displaying images as a grid in reports."""

    # Special filter values
    ALL = "all"
    ANY_TAG = "any_tag"
    ANY_MATCH = "any_match"

    # Thumbnail size
    THUMB_SIZE = (200, 200)

    @property
    def metadata(self) -> ModuleMetadata:
        return ModuleMetadata(
            module_id="images",
            name="Images",
            description="Displays images in a grid with hash, timestamp, and filepath",
            category="Images",
            icon="🖼️",
        )

    def get_template_path(self) -> Optional[Path]:
        """Get path to the module's HTML template."""
        template_path = _MODULE_DIR / "template.html"
        if template_path.exists():
            return template_path
        return None

    def get_filter_fields(self) -> List[FilterField]:
        """Return filter fields for tags, hash matches, and sort."""
        return [
            FilterField(
                key="title",
                label="Title",
                filter_type=FilterType.TEXT,
                default="",
                help_text="Optional title displayed above the images",
                required=False,
            ),
            FilterField(
                key="show_description",
                label="Show Description",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Show an auto-generated summary (e.g. 'X images were found on the evidence')",
                required=False,
            ),
            FilterField(
                key="custom_description",
                label="Custom Description",
                filter_type=FilterType.TEXT,
                default="",
                help_text="Optional custom description displayed above the image grid",
                required=False,
            ),
            FilterField(
                key="tag_filter",
                label="Tags",
                filter_type=FilterType.TAG_SELECT,
                help_text="Filter by one or more tags",
                required=False,
            ),
            FilterField(
                key="match_filter",
                label="Hash Match",
                filter_type=FilterType.DROPDOWN,
                default=self.ALL,
                options=[
                    (self.ALL, "All"),
                    (self.ANY_MATCH, "Any Match"),
                ],
                help_text="Filter by hash match (lists loaded dynamically)",
                required=False,
            ),
            FilterField(
                key="include_filename",
                label="Include Filename",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text=(
                    "Show the name under each image: the name on the file system, "
                    "else the file name of the cache URL, else the name the carver gave, "
                    "else the name of the copy in the case folder"
                ),
                required=False,
            ),
            FilterField(
                key="include_sources",
                label="Include Sources",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text=(
                    "List every source of each image: path on the evidence, "
                    "URL of a cache entry, offset of a carver"
                ),
                required=False,
            ),
            FilterField(
                key="include_filepath",
                label="Include File Path",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Show the path of the copy in the case folder under each image",
                required=False,
            ),
            FilterField(
                key="include_url",
                label="Include URL",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Show the source URL(s) under each image (from cache discoveries)",
                required=False,
            ),
            FilterField(
                key="include_cache_key",
                label="Include Cache Key",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Show the cache key(s) under each image (from cache discoveries)",
                required=False,
            ),
            FilterField(
                key="sort_by",
                label="Sort By",
                filter_type=FilterType.DROPDOWN,
                default="date_desc",
                options=[
                    ("date_desc", "Date (Newest First)"),
                    ("date_asc", "Date (Oldest First)"),
                    ("filename_asc", "Filename (A-Z)"),
                    ("filename_desc", "Filename (Z-A)"),
                ],
                help_text="Sort order for the images",
                required=False,
            ),
            FilterField(
                key="show_filter_info",
                label="Show Filter Info",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Display filter criteria below the images",
                required=False,
            ),
            FilterField(
                key="show_image_count",
                label="Show Image Count",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Show 'Showing X of Y images' when a limit is applied",
                required=False,
            ),
            FilterField(
                key="limit",
                label="Max Images",
                filter_type=FilterType.DROPDOWN,
                default="all",
                options=[
                    ("5", "5"),
                    ("9", "9"),
                    ("21", "21"),
                    ("33", "33"),
                    ("60", "60"),
                    ("all", "All"),
                ],
                help_text="Maximum number of images to display",
                required=False,
            ),
        ]

    def get_dynamic_options(
        self, key: str, db_conn: sqlite3.Connection
    ) -> List[tuple] | None:
        """Load dynamic options for tag and match filters.

        Args:
            key: The filter field key
            db_conn: SQLite connection to evidence database

        Returns:
            List of (value, label) tuples or None if not a dynamic field
        """
        if key == "tag_filter":
            options: list[tuple] = []
            try:
                cursor = db_conn.execute(
                    """
                    SELECT DISTINCT t.name
                    FROM tags t
                    JOIN tag_associations ta ON ta.tag_id = t.id
                    WHERE ta.artifact_type = 'image'
                    ORDER BY t.name
                    """
                )
                for (tag_name,) in cursor.fetchall():
                    options.append((tag_name, tag_name))
            except Exception:
                pass
            return options

        elif key == "match_filter":
            # Get all hash lists with matches
            options = [
                (self.ALL, "All"),
                (self.ANY_MATCH, "Any Match"),
            ]
            try:
                cursor = db_conn.execute(
                    """
                    SELECT DISTINCT db_name
                    FROM hash_matches
                    ORDER BY db_name
                    """
                )
                for (list_name,) in cursor.fetchall():
                    if list_name:
                        options.append((list_name, list_name))
            except Exception:
                pass
            return options

        return None

    def render(
        self,
        db_conn: sqlite3.Connection,
        evidence_id: int,
        config: Dict[str, Any],
    ) -> str:
        """Render the images grid as HTML.

        Args:
            db_conn: SQLite connection to the evidence database
            evidence_id: Current evidence ID
            config: Dictionary of filter values from user configuration

        Returns:
            HTML string with images grid
        """
        # Get filter values
        title = config.get("title", "")
        show_description = config.get("show_description", False)
        custom_description = config.get("custom_description", "")
        tag_filter = config.get("tag_filter") or []
        match_filter = config.get("match_filter", self.ALL)
        include_filename = config.get("include_filename", True)
        include_sources = config.get("include_sources", True)
        include_filepath = config.get("include_filepath", False)
        include_url = config.get("include_url", False)
        include_cache_key = config.get("include_cache_key", False)
        sort_by = config.get("sort_by", "date_desc")
        show_filter_info = config.get("show_filter_info", False)
        show_image_count = config.get("show_image_count", True)
        limit = config.get("limit", "all")

        # Get locale and translations
        locale = config.get("_locale", "en")
        translations = config.get("_translations", {})
        date_format = config.get("_date_format", "eu")

        # Get context for path resolution (injected by ReportBuilder)
        case_folder = config.get("_case_folder")
        evidence_label = config.get("_evidence_label")

        # Build query; the name shown (#158) and the time (#193) are worked
        # out from the finds
        name_sql = image_name_sql_for(db_conn, "i").name
        time_sql = image_time_sql_for(db_conn, "i")
        query, params = self._build_query(
            evidence_id, tag_filter, match_filter, sort_by, limit,
            name_sql=name_sql, time_sql=time_sql,
        )

        # Get total count (without limit) for display; no filter uses the name
        # shown or the time, so the count does not compute them (the name of
        # the copy and no time stand in)
        count_query, count_params = self._build_query(
            evidence_id, tag_filter, match_filter, sort_by, "all"
        )
        count_cursor = db_conn.execute(
            f"SELECT COUNT(*) FROM ({count_query})", count_params
        )
        total_count = count_cursor.fetchone()[0]

        # Execute query
        cursor = db_conn.execute(query, params)
        rows = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]

        # Compute image IDs once for batch lookups
        image_ids = [dict(zip(columns, row))["id"] for row in rows]

        # If URLs are requested, fetch them for all images in one query
        image_urls_map: Dict[int, List[str]] = {}
        if include_url:
            if image_ids:
                image_urls_map = self._fetch_image_urls(db_conn, image_ids)

        # If cache keys are requested, fetch them
        image_cache_keys_map: Dict[int, List[str]] = {}
        if include_cache_key:
            if image_ids:
                image_cache_keys_map = self._fetch_image_cache_keys(db_conn, image_ids)

        # Partitions of the Filesystem Images discoveries; shown only when the
        # images come from more than one partition (#122)
        partition_labels = image_partition_labels(
            fetch_image_partitions(db_conn, image_ids), translations
        )

        # Every source with its fact, in a fixed order (#158)
        source_lines: Dict[int, List[str]] = {}
        if include_sources:
            source_lines = image_source_lines(db_conn, evidence_id, image_ids, translations)

        # Process images
        images = []
        for row in rows:
            row_dict = dict(zip(columns, row))
            image_data = self._process_image(
                row_dict,
                case_folder,
                evidence_id,
                evidence_label,
                date_format,
                translations,
                urls=image_urls_map.get(row_dict["id"], []) if include_url else [],
                cache_keys=image_cache_keys_map.get(row_dict["id"], []) if include_cache_key else [],
            )
            image_data["partition_label"] = partition_labels.get(row_dict["id"], "")
            image_data["sources"] = source_lines.get(row_dict["id"], [])
            # A card taller than a page is lost in the PDF: the card shows what
            # fits its budget, the rest follows the grid (#212)
            image_data.update(
                card_values(
                    IMAGES_CARD,
                    image_data["sources"],
                    image_data["rel_path"] if include_filepath else "",
                    image_data["urls"],
                    image_data["cache_keys"],
                    exif_lines=len(image_data["exif_display"]),
                )
            )
            images.append(image_data)

        # Build filter description
        filter_description = self._build_filter_description(
            tag_filter, match_filter, translations
        )

        # Load and render template
        template_path = self.get_template_path()
        if template_path and template_path.exists():
            env = report_environment(FileSystemLoader(template_path.parent))
            template = env.get_template(template_path.name)
            # Build auto-generated description
            auto_description = ""
            if show_description:
                auto_description = translations.get(
                    "images_auto_description",
                    "Images found on the evidence.",
                )

            return template.render(
                images=images,
                title=title,
                show_description=show_description,
                auto_description=auto_description,
                custom_description=custom_description,
                shown_count=len(images),
                total_count=total_count,
                filter_description=filter_description,
                include_filename=include_filename,
                include_sources=include_sources,
                include_filepath=include_filepath,
                include_url=include_url,
                include_cache_key=include_cache_key,
                show_filter_info=show_filter_info,
                show_image_count=show_image_count,
                t=translations,
                locale=locale,
            )

        # Fallback if no template
        return f"<p>Found {len(images)} images matching filters.</p>"

    def _build_query(
        self,
        evidence_id: int,
        tag_filter: list,
        match_filter: str,
        sort_by: str,
        limit: str = "all",
        name_sql: str = "i.filename",
        time_sql: ImageTimeSql = NO_IMAGE_TIME,
    ) -> tuple[str, list]:
        """Build SQL query based on filters.

        Args:
            evidence_id: Evidence ID to filter by
            tag_filter: List of tag names to filter by
            match_filter: Hash match filter value
            sort_by: Sort option
            limit: Maximum number of images to return
            name_sql: SQL of the name shown (``image_name_sql_for``)
            time_sql: SQL of the time of the picture and its kind
                (``image_time_sql_for``); ``NO_IMAGE_TIME``: no time

        Returns:
            Tuple of (query_string, parameters)
        """
        params: list = [evidence_id]
        time_expr, kind_expr, sort_expr = time_sql.time, time_sql.kind, time_sql.sort_key

        # Base select; ts_utc is the time worked out from the finds (#193)
        select = f"""
            SELECT DISTINCT
                i.id,
                i.rel_path,
                i.filename,
                {name_sql} AS display_name,
                i.md5,
                i.sha256,
                {time_expr} AS ts_utc,
                {kind_expr} AS ts_kind,
                {sort_expr} AS ts_sort,
                i.exif_json,
                i.size_bytes,
                i.first_discovered_by
            FROM images i
        """

        where = ["i.evidence_id = ?"]

        # Tag filter (multi-select)
        if tag_filter:
            placeholders = ", ".join(["?"] * len(tag_filter))
            where.append(f"""
                EXISTS (
                    SELECT 1
                    FROM tag_associations ta
                    JOIN tags t ON t.id = ta.tag_id
                    WHERE ta.artifact_id = i.id
                      AND ta.artifact_type = 'image'
                      AND t.name IN ({placeholders})
                )
            """)
            params.extend(tag_filter)

        # Match filter
        if match_filter == self.ANY_MATCH:
            where.append("""
                EXISTS (
                    SELECT 1 FROM hash_matches hm
                    WHERE hm.image_id = i.id
                )
            """)
        elif match_filter not in (self.ALL, None, ""):
            where.append("""
                EXISTS (
                    SELECT 1 FROM hash_matches hm
                    WHERE hm.image_id = i.id
                    AND hm.db_name = ?
                )
            """)
            params.append(match_filter)

        # Sort order: by the name shown; the SHA-256 breaks ties, as the image id
        # depends on the order of the ingestions
        order_map = {
            "date_desc": "ts_sort DESC NULLS LAST, display_name ASC, i.sha256 ASC, i.id ASC",
            "date_asc": "ts_sort ASC NULLS FIRST, display_name ASC, i.sha256 ASC, i.id ASC",
            "filename_asc": "display_name ASC, i.sha256 ASC, i.id ASC",
            "filename_desc": "display_name DESC, i.sha256 ASC, i.id ASC",
        }
        order = order_map.get(sort_by, order_map["date_desc"])

        # Build full query
        query = select
        query += " WHERE " + " AND ".join(where)
        query += f" ORDER BY {order}"

        # Apply limit
        if limit != "all":
            try:
                limit_val = int(limit)
                query += f" LIMIT {limit_val}"
            except ValueError:
                pass

        return query, params

    def _process_image(
        self,
        row: Dict[str, Any],
        case_folder: Optional[Path],
        evidence_id: int,
        evidence_label: Optional[str],
        date_format: str,
        t: Dict[str, str],
        urls: Optional[List[str]] = None,
        cache_keys: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Process an image row into display data.

        Args:
            row: Database row as dictionary
            case_folder: Path to the case folder
            evidence_id: Evidence ID
            evidence_label: Evidence label for folder resolution
            date_format: Date format preference
            t: Translation dictionary
            urls: List of unique source URLs for this image

        Returns:
            Dictionary with processed image data
        """
        # Parse EXIF if available
        exif_data = {}
        if row.get("exif_json"):
            try:
                exif_data = json.loads(row["exif_json"])
            except (json.JSONDecodeError, TypeError):
                pass

        # Format EXIF for display (key fields only)
        exif_display = []
        exif_keys = [
            ("DateTimeOriginal", t.get("exif_taken", "Taken")),
            ("Make", t.get("exif_camera", "Camera")),
            ("Model", t.get("exif_model", "Model")),
            ("GPSLatitude", t.get("exif_gps_lat", "GPS Lat")),
            ("GPSLongitude", t.get("exif_gps_lon", "GPS Lon")),
        ]
        for exif_key, label in exif_keys:
            if exif_key in exif_data:
                exif_display.append(f"{label}: {exif_data[exif_key]}")

        # Generate thumbnail as base64
        thumbnail_b64 = self._generate_thumbnail(
            row.get("rel_path"),
            row.get("first_discovered_by"),
            case_folder,
            evidence_id,
            evidence_label,
        )

        return {
            "id": row["id"],
            # The name shown (#158)
            "filename": row.get("display_name") or row.get("filename") or t.get("unknown", "Unknown"),
            "rel_path": row.get("rel_path", ""),
            "md5": row.get("md5", ""),
            "sha256": row.get("sha256", ""),
            "timestamp": format_datetime(
                row.get("ts_utc", ""), date_format, include_time=True, include_seconds=True
            ),
            # The kind of the time (#193); empty when it is not known
            "timestamp_label": self._time_label(row.get("ts_kind"), t),
            "size_bytes": row.get("size_bytes"),
            "exif_display": exif_display,
            "thumbnail_b64": thumbnail_b64,
            "urls": urls or [],
            "cache_keys": cache_keys or [],
        }

    @staticmethod
    def _time_label(kind: Optional[str], t: Dict[str, str]) -> str:
        """The translated label of the kind of the time of a picture (#193).

        A database without ``image_discoveries`` gives the stored time, of
        no known kind: it is labelled "Source Date (UTC)", as in the Image
        List appendix, so that the time still says its zone (#194). The
        label is printed only with a time.
        """
        if not kind:
            return t.get("source_date", "Source Date (UTC)")
        return t.get(f"image_time_{kind}") or image_time_label(kind)

    # ── Chunked batch query helpers ───────────────────────────────────

    @staticmethod
    def _chunked(lst: List[Any], size: int = _SQL_CHUNK_SIZE):
        """Yield successive chunks of *lst* with at most *size* items."""
        for i in range(0, len(lst), size):
            yield lst[i : i + size]

    def _fetch_image_urls(
        self,
        db_conn: sqlite3.Connection,
        image_ids: List[int],
    ) -> Dict[int, List[str]]:
        """Fetch unique source URLs for a list of images.

        Args:
            db_conn: SQLite connection to evidence database
            image_ids: List of image IDs to fetch URLs for

        Returns:
            Dictionary mapping image_id to list of unique URLs
        """
        if not image_ids:
            return {}

        result: Dict[int, List[str]] = {}
        try:
            for chunk in self._chunked(image_ids):
                placeholders = ",".join("?" * len(chunk))
                cursor = db_conn.execute(
                    f"""
                    SELECT image_id, cache_url
                    FROM image_discoveries
                    WHERE image_id IN ({placeholders})
                      AND cache_url IS NOT NULL
                      AND cache_url != ''
                    ORDER BY image_id, cache_url
                    """,
                    chunk,
                )
                for image_id, cache_url in cursor.fetchall():
                    if image_id not in result:
                        result[image_id] = []
                    # Add only unique URLs per image
                    if cache_url not in result[image_id]:
                        result[image_id].append(cache_url)
        except Exception:
            pass
        return result

    def _fetch_image_cache_keys(
        self,
        db_conn: sqlite3.Connection,
        image_ids: List[int],
    ) -> Dict[int, List[str]]:
        """Fetch unique cache keys for a list of images."""
        if not image_ids:
            return {}

        result: Dict[int, List[str]] = {}
        try:
            for chunk in self._chunked(image_ids):
                placeholders = ",".join("?" * len(chunk))
                cursor = db_conn.execute(
                    f"""
                    SELECT image_id, cache_key
                    FROM image_discoveries
                    WHERE image_id IN ({placeholders})
                      AND cache_key IS NOT NULL
                      AND cache_key != ''
                    ORDER BY image_id, cache_key
                    """,
                    chunk,
                )
                for image_id, cache_key in cursor.fetchall():
                    if image_id not in result:
                        result[image_id] = []
                    if cache_key not in result[image_id]:
                        result[image_id].append(cache_key)
        except Exception:
            pass
        return result

    def _generate_thumbnail(
        self,
        rel_path: Optional[str],
        discovered_by: Optional[str],
        case_folder: Optional[Path],
        evidence_id: int,
        evidence_label: Optional[str],
    ) -> str:
        """Generate a base64 thumbnail for an image.

        Args:
            rel_path: Relative path to the image file
            discovered_by: Extractor that discovered the image
            case_folder: Path to the case folder
            evidence_id: Evidence ID
            evidence_label: Evidence label for folder resolution

        Returns:
            Base64 encoded thumbnail or empty string if failed
        """
        if not rel_path or not HAS_PIL:
            return ""

        try:
            image_path = self._resolve_image_path(
                rel_path, discovered_by, case_folder, evidence_id, evidence_label
            )

            if not image_path or not image_path.exists():
                return ""

            source_root = evidence_workspace_root(
                case_folder=Path(case_folder),
                evidence_id=evidence_id,
                evidence_label=evidence_label,
            )
            if source_root is None:
                return ""
            thumb_bytes = thumbnail_to_jpeg_bytes(
                image_path,
                size=self.THUMB_SIZE,
                containment_root=source_root,
            )
            if not thumb_bytes:
                return ""
            b64 = base64.b64encode(thumb_bytes).decode("utf-8")
            return f"data:image/jpeg;base64,{b64}"

        except Exception:
            return ""

    def _resolve_image_path(
        self,
        rel_path: str,
        discovered_by: Optional[str],
        case_folder: Optional[Path],
        evidence_id: int,
        evidence_label: Optional[str],
    ) -> Optional[Path]:
        """Resolve an image's relative path to its full filesystem path.

        Args:
            rel_path: Relative path stored in database
            discovered_by: Source extractor
            case_folder: Path to the case folder
            evidence_id: Evidence ID
            evidence_label: Evidence label

        Returns:
            Full path to the image file, or None if cannot resolve
        """
        if not case_folder:
            return None

        return resolve_case_image_path(
            rel_path=rel_path,
            discovered_by=discovered_by,
            case_folder=case_folder,
            evidence_id=evidence_id,
            evidence_label=evidence_label,
            require_exists=True,
            allow_case_root_fallback=False,
        )

    def _build_filter_description(
        self, tag_filter: list, match_filter: str, t: Dict[str, str] | None = None
    ) -> str:
        """Build human-readable filter description.

        Args:
            tag_filter: List of tag names
            match_filter: Match filter value

        Returns:
            Description string
        """
        parts = []
        t = t or {}

        if not tag_filter:
            parts.append(t.get("filter_all_tags", "All tags"))
        else:
            tag_names = ", ".join(tag_filter)
            parts.append(
                t.get("filter_tag_label", "Tags: {tag}").format(tag=tag_names)
            )

        if match_filter == self.ALL:
            parts.append(t.get("filter_all_matches", "All matches"))
        elif match_filter == self.ANY_MATCH:
            parts.append(t.get("filter_any_hash_match", "Any hash match"))
        else:
            parts.append(
                t.get("filter_match_label", "Match: {match}").format(match=match_filter)
            )

        return " | ".join(parts)
