"""Appendix Site Engagement Module.

Lists the site engagement and media engagement entries of Chromium
browsers as appendix reference material. The two kinds of entries hold
different fields, so each gets a table of its own: site engagement with
score and last engagement, media engagement with visits, playbacks and
last playback. Supports multi-select tag filtering, browser and
engagement type filters, a minimum score for site engagement, and
optional grouping by browser or origin.
"""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from typing import Any, Dict, List, Optional

from jinja2 import FileSystemLoader
from reports.jinja_environment import escaped_text, report_environment

from ..base import BaseAppendixModule, FilterField, FilterType, ModuleMetadata
from ...dates import format_datetime
from ...paths import get_module_template_dir


class AppendixSiteEngagementModule(BaseAppendixModule):
    """Appendix module for listing site and media engagement entries."""

    ALL_BROWSERS = "all"
    ALL_TYPES = "all"

    TYPE_SITE = "site_engagement"
    TYPE_MEDIA = "media_engagement"

    GROUP_NONE = "none"
    GROUP_BROWSER = "browser"
    GROUP_ORIGIN = "origin"

    @property
    def metadata(self) -> ModuleMetadata:
        return ModuleMetadata(
            module_id="appendix_site_engagement",
            name="Site Engagement",
            description=(
                "Lists site and media engagement entries in two tables "
                "with optional grouping and tag/browser/type filters"
            ),
            category="Appendix",
            icon="📊",
        )

    def get_filter_fields(self) -> List[FilterField]:
        return [
            # ── Data filters ───────────────────────────────────────
            FilterField(
                key="tag_filter",
                label="Tags",
                filter_type=FilterType.TAG_SELECT,
                help_text="Filter by one or more tags (multi-select)",
                required=False,
            ),
            FilterField(
                key="browser_filter",
                label="Browser",
                filter_type=FilterType.DROPDOWN,
                default=self.ALL_BROWSERS,
                options=[
                    (self.ALL_BROWSERS, "All Browsers"),
                ],
                help_text="Filter by browser (browsers loaded dynamically)",
                required=False,
            ),
            FilterField(
                key="engagement_type",
                label="Engagement Type",
                filter_type=FilterType.DROPDOWN,
                default=self.ALL_TYPES,
                options=[
                    (self.ALL_TYPES, "Site and Media Engagement"),
                    (self.TYPE_SITE, "Site Engagement only"),
                    (self.TYPE_MEDIA, "Media Engagement only"),
                ],
                help_text="Which of the two tables to print",
                required=False,
            ),
            FilterField(
                key="min_score",
                label="Minimum Score",
                filter_type=FilterType.NUMBER,
                default=0,
                help_text=(
                    "Site engagement: show only entries with score >= this "
                    "value (media engagement has no score and is not affected)"
                ),
                required=False,
            ),
            # ── Grouping ───────────────────────────────────────────
            FilterField(
                key="group_by",
                label="Group By",
                filter_type=FilterType.DROPDOWN,
                default=self.GROUP_NONE,
                options=[
                    (self.GROUP_NONE, "No grouping"),
                    (self.GROUP_BROWSER, "Browser"),
                    (self.GROUP_ORIGIN, "Origin"),
                ],
                help_text="Group the entries of each table by the selected field",
                required=False,
            ),
            # ── Display options: site engagement ───────────────────
            FilterField(
                key="show_score",
                label="Show Score",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Site engagement: show the score column",
                required=False,
            ),
            FilterField(
                key="show_points_today",
                label="Show Points Added Today",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Site engagement: show the points added on the last day of use",
                required=False,
            ),
            FilterField(
                key="show_last_engagement",
                label="Show Last Engagement",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Site engagement: show the last engagement time",
                required=False,
            ),
            FilterField(
                key="show_last_shortcut",
                label="Show Last Shortcut Launch",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Site engagement: show when the site was last opened from a shortcut",
                required=False,
            ),
            # ── Display options: media engagement ──────────────────
            FilterField(
                key="show_visits",
                label="Show Visits",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Media engagement: show the visits column",
                required=False,
            ),
            FilterField(
                key="show_playbacks",
                label="Show Playbacks",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Media engagement: show the media playbacks column",
                required=False,
            ),
            FilterField(
                key="show_last_playback",
                label="Show Last Playback",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Media engagement: show the last media playback time",
                required=False,
            ),
            # ── Display options: both tables ───────────────────────
            FilterField(
                key="show_browser",
                label="Show Browser",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Show the Browser column",
                required=False,
            ),
            FilterField(
                key="show_profile",
                label="Show Profile",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Show the browser profile column",
                required=False,
            ),
            FilterField(
                key="show_source_path",
                label="Show Source Path",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Show the path of the Preferences file on the evidence",
                required=False,
            ),
            # ── Sort ───────────────────────────────────────────────
            FilterField(
                key="sort_by",
                label="Sort By",
                filter_type=FilterType.DROPDOWN,
                default="activity_desc",
                options=[
                    ("activity_desc", "Score / Visits (Highest First)"),
                    ("activity_asc", "Score / Visits (Lowest First)"),
                    ("time_desc", "Last Engagement / Playback (Newest First)"),
                    ("time_asc", "Last Engagement / Playback (Oldest First)"),
                    ("origin_asc", "Origin (A-Z)"),
                    ("origin_desc", "Origin (Z-A)"),
                ],
                help_text=(
                    "Sort order of both tables: site engagement by score and "
                    "last engagement, media engagement by visits and last playback"
                ),
                required=False,
            ),
        ]

    def get_dynamic_options(
        self, key: str, db_conn: sqlite3.Connection
    ) -> Optional[List[tuple]]:
        if key == "tag_filter":
            options: List[tuple] = []
            try:
                cursor = db_conn.execute(
                    """
                    SELECT DISTINCT t.name
                    FROM tags t
                    JOIN tag_associations ta ON ta.tag_id = t.id
                    WHERE ta.artifact_type = 'site_engagement'
                    ORDER BY t.name
                    """
                )
                for (tag_name,) in cursor.fetchall():
                    options.append((tag_name, tag_name))
            except Exception:
                pass
            return options

        if key == "browser_filter":
            options = [(self.ALL_BROWSERS, "All Browsers")]
            try:
                cursor = db_conn.execute(
                    """
                    SELECT DISTINCT browser
                    FROM site_engagement
                    WHERE browser IS NOT NULL AND browser != ''
                    ORDER BY browser
                    """
                )
                for (browser,) in cursor.fetchall():
                    options.append((browser, browser))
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
        locale = config.get("_locale", "en")
        translations = config.get("_translations", {})
        date_format = config.get("_date_format", "eu")

        tag_filter: List[str] = list(config.get("tag_filter") or [])
        browser_filter = config.get("browser_filter", self.ALL_BROWSERS)
        engagement_type = config.get("engagement_type", self.ALL_TYPES)
        min_score = self._to_float(config.get("min_score", 0))
        group_by = config.get("group_by", self.GROUP_NONE)
        sort_by = config.get("sort_by", "activity_desc")

        show_site = engagement_type in (self.ALL_TYPES, self.TYPE_SITE)
        show_media = engagement_type in (self.ALL_TYPES, self.TYPE_MEDIA)

        query, params = self._build_query(
            evidence_id,
            tag_filter,
            browser_filter,
            show_site,
            show_media,
            min_score,
            sort_by,
        )

        site_entries: List[Dict[str, Any]] = []
        media_entries: List[Dict[str, Any]] = []
        orig_row_factory = db_conn.row_factory
        try:
            db_conn.row_factory = sqlite3.Row
            cursor = db_conn.execute(query, params)
            for row in cursor.fetchall():
                entry = {
                    "origin": row["origin"] or "",
                    "browser": row["browser"] or "",
                    "profile": row["profile"] or "",
                    "source_path": row["source_path"] or "",
                }
                if row["engagement_type"] == self.TYPE_SITE:
                    entry.update(
                        {
                            "score": self._format_number(row["raw_score"]),
                            "points_today": self._format_number(
                                row["points_added_today"]
                            ),
                            "last_engagement": self._format_dt(
                                row["last_engagement_time_utc"], date_format
                            ),
                            "last_shortcut": self._format_dt(
                                row["last_shortcut_launch_time_utc"], date_format
                            ),
                        }
                    )
                    site_entries.append(entry)
                else:
                    entry.update(
                        {
                            "visits": self._format_count(row["visits"]),
                            "playbacks": self._format_count(
                                row["media_playbacks"]
                            ),
                            "last_playback": self._format_dt(
                                row["last_media_playback_time_utc"], date_format
                            ),
                        }
                    )
                    media_entries.append(entry)
        except Exception as exc:
            return (
                f'<div class="module-error">'
                f"Error loading site engagement: {escaped_text(exc)}</div>"
            )
        finally:
            db_conn.row_factory = orig_row_factory

        tables: List[Dict[str, Any]] = []
        if show_site:
            tables.append(
                self._table(self.TYPE_SITE, site_entries, group_by)
            )
        if show_media:
            tables.append(
                self._table(self.TYPE_MEDIA, media_entries, group_by)
            )

        template_dir = get_module_template_dir(__file__)
        env = report_environment(FileSystemLoader(template_dir))
        template = env.get_template("template.html")

        return template.render(
            tables=tables,
            type_site=self.TYPE_SITE,
            type_media=self.TYPE_MEDIA,
            group_by=group_by,
            group_browser=self.GROUP_BROWSER,
            group_origin=self.GROUP_ORIGIN,
            show_score=bool(config.get("show_score", True)),
            show_points_today=bool(config.get("show_points_today", False)),
            show_last_engagement=bool(config.get("show_last_engagement", True)),
            show_last_shortcut=bool(config.get("show_last_shortcut", False)),
            show_visits=bool(config.get("show_visits", True)),
            show_playbacks=bool(config.get("show_playbacks", True)),
            show_last_playback=bool(config.get("show_last_playback", True)),
            show_browser=bool(config.get("show_browser", True)),
            show_profile=bool(config.get("show_profile", False)),
            show_source_path=bool(config.get("show_source_path", False)),
            t=translations,
            locale=locale,
        )

    def _table(
        self, kind: str, entries: List[Dict[str, Any]], group_by: str
    ) -> Dict[str, Any]:
        grouped = None
        if group_by in (self.GROUP_BROWSER, self.GROUP_ORIGIN):
            grouped = self._group_entries(entries, group_by)
        return {
            "kind": kind,
            "entries": entries,
            "grouped": grouped,
            "count": len(entries),
        }

    @staticmethod
    def _to_float(value: Any) -> float:
        try:
            return float(value) if value else 0.0
        except (ValueError, TypeError):
            return 0.0

    @staticmethod
    def _format_number(value: Optional[float]) -> str:
        """Two decimals, as the Site Engagement view of Browser Inventory."""
        if value is None:
            return ""
        try:
            return f"{float(value):.2f}"
        except (ValueError, TypeError):
            return str(value)

    @staticmethod
    def _format_count(value: Optional[int]) -> str:
        if value is None:
            return ""
        return str(value)

    def _format_dt(self, value: Optional[str], date_format: str) -> str:
        if not value:
            return ""
        try:
            return format_datetime(value, date_format)
        except Exception:
            return value

    def _build_query(
        self,
        evidence_id: int,
        tag_filter: List[str],
        browser_filter: str,
        show_site: bool,
        show_media: bool,
        min_score: float,
        sort_by: str,
    ) -> tuple[str, list[Any]]:
        params: list[Any] = [evidence_id]
        conditions: list[str] = ["se.evidence_id = ?"]

        types = []
        if show_site:
            types.append(self.TYPE_SITE)
        if show_media:
            types.append(self.TYPE_MEDIA)
        if not types:
            # An unknown engagement type value selects nothing.
            conditions.append("0")
        else:
            placeholders = ", ".join(["?"] * len(types))
            conditions.append(f"se.engagement_type IN ({placeholders})")
            params.extend(types)

        if browser_filter and browser_filter != self.ALL_BROWSERS:
            conditions.append("se.browser = ?")
            params.append(browser_filter)

        if min_score > 0:
            # Media engagement has no score: the minimum applies to site
            # engagement only, so media rows stay in their table.
            conditions.append(
                "(se.engagement_type != ? OR se.raw_score >= ?)"
            )
            params.extend([self.TYPE_SITE, min_score])

        if tag_filter:
            placeholders = ", ".join(["?"] * len(tag_filter))
            conditions.append(
                f"""
                EXISTS (
                    SELECT 1
                    FROM tag_associations ta
                    JOIN tags t ON t.id = ta.tag_id
                    WHERE ta.artifact_id = se.id
                      AND ta.artifact_type = 'site_engagement'
                      AND ta.evidence_id = se.evidence_id
                      AND t.name IN ({placeholders})
                )
                """
            )
            params.extend(tag_filter)

        where_clause = " AND ".join(conditions)
        query = f"""
            SELECT se.id, se.origin, se.engagement_type, se.raw_score,
                   se.points_added_today, se.last_engagement_time_utc,
                   se.last_shortcut_launch_time_utc, se.visits,
                   se.media_playbacks, se.last_media_playback_time_utc,
                   se.browser, se.profile, se.source_path
            FROM site_engagement se
            WHERE {where_clause}
            ORDER BY {self._get_order_clause(sort_by)}
        """
        return query, params

    @staticmethod
    def _get_order_clause(sort_by: str) -> str:
        activity = (
            "CASE WHEN se.engagement_type = 'site_engagement' "
            "THEN se.raw_score ELSE se.visits END"
        )
        last_time = (
            "CASE WHEN se.engagement_type = 'site_engagement' "
            "THEN se.last_engagement_time_utc "
            "ELSE se.last_media_playback_time_utc END"
        )
        order_map = {
            "activity_desc": f"{activity} DESC NULLS LAST",
            "activity_asc": f"{activity} ASC NULLS LAST",
            "time_desc": f"{last_time} DESC NULLS LAST",
            "time_asc": f"{last_time} ASC NULLS LAST",
            "origin_asc": "se.origin ASC",
            "origin_desc": "se.origin DESC",
        }
        primary = order_map.get(sort_by, order_map["activity_desc"])
        # Ties are broken on stored values so the order is the same on
        # every run.
        return f"{primary}, se.origin ASC, se.browser ASC, se.profile ASC, se.id ASC"

    def _group_entries(
        self, entries: List[Dict[str, Any]], group_by: str
    ) -> List[Dict[str, Any]]:
        key = "browser" if group_by == self.GROUP_BROWSER else "origin"

        groups: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for entry in entries:
            label = entry.get(key) or "(unknown)"
            groups[label].append(entry)

        return [
            {"label": label, "entries": groups[label]}
            for label in sorted(groups.keys(), key=lambda s: (s.lower(), s))
        ]
