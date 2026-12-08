"""URL Visit Timeline report module.

Draws, for each chosen URL or domain, a bar chart of its visits and other
traces over time: one bar per day, week or month, its height the number of
records in that interval.

Answers the investigator question: "How often, and when, was this URL
visited?" The chart counts the records as the evidence database holds them:
a visit found in two sources is counted twice, and a stretch without
records is not proof that the URL was not visited (browsers delete old
history).
"""

from __future__ import annotations

import html
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlsplit

from jinja2 import Environment, FileSystemLoader

from ...dates import format_date, format_datetime
from ...paths import get_module_template_dir
from ..base import (
    BaseReportModule,
    FilterField,
    FilterType,
    ModuleMetadata,
)


# =============================================================================
# Sources of records
# =============================================================================


@dataclass(frozen=True)
class RecordSource:
    """One kind of record that is counted in the chart.

    Attributes:
        table: Evidence table that holds the records.
        value_column: Column with the URL (or, for cookies, the host).
        time_column: Column with the time of the record.
        kind: Kind of the record, also the suffix of its translation key.
        is_visit: True for visits, False for other traces.
        by_host: True if the value is a host, not a URL. Such a record
            belongs to a domain, not to a URL, and is counted only per domain.
    """

    table: str
    value_column: str
    time_column: str
    kind: str
    is_visit: bool
    by_host: bool = False


# The one place that lists what is counted. Add a source here to count it.
# The table and column names are fixed strings; they are never taken from
# the configuration or the evidence.
RECORD_SOURCES: Tuple[RecordSource, ...] = (
    RecordSource("browser_history", "url", "ts_utc", "visit", is_visit=True),
    RecordSource("browser_downloads", "url", "start_time_utc", "download", is_visit=False),
    RecordSource("bookmarks", "url", "date_added_utc", "bookmark", is_visit=False),
    RecordSource("session_tab_history", "url", "timestamp_utc", "session_tab", is_visit=False),
    RecordSource("cookies", "domain", "creation_utc", "cookie_created", is_visit=False, by_host=True),
    RecordSource("cookies", "domain", "last_access_utc", "cookie_accessed", is_visit=False, by_host=True),
)

KIND_ORDER = {source.kind: index for index, source in enumerate(RECORD_SOURCES)}

KIND_FALLBACK_LABELS = {
    "visit": "Visit",
    "download": "Download",
    "bookmark": "Bookmark",
    "session_tab": "Session tab entry",
    "cookie_created": "Cookie created",
    "cookie_accessed": "Cookie last access",
}

# The automatic interval keeps a chart at or below this number of bars, if
# a year per bar is enough for that.
MAX_AUTO_BARS = 120

# No chart has more bars than this, whatever the interval. A time far off
# (an evidence can hold a year like 2999) would otherwise make a chart of
# many thousands of bars. Above it the next coarser interval is used.
MAX_BARS = 1000

# From fine to coarse. "year" is used only when month gives too many bars.
INTERVAL_STEPS = ("day", "week", "month", "year")

# Row ids of an IN (...) list per query, below SQLite's variable limit.
_ID_CHUNK = 500


# =============================================================================
# Helpers without database access
# =============================================================================


@lru_cache(maxsize=1)
def _suffix_extractor():
    """tldextract with its built-in public suffix list only.

    ``suffix_list_urls=()`` keeps tldextract from fetching the list from the
    internet, and ``cache_dir=None`` from writing a cache file. The list that
    ships with the installed tldextract is used, so the result is the same
    on every run with the same installation.
    """
    import tldextract

    return tldextract.TLDExtract(suffix_list_urls=(), cache_dir=None)


@lru_cache(maxsize=65536)
def registrable_domain(host: Optional[str]) -> Optional[str]:
    """Return the registrable domain (eTLD+1) of a host.

    ``mail.example.co.uk`` gives ``example.co.uk``. A host without a known
    public suffix (an IP address, ``localhost``) is its own domain. A leading
    dot (as in a cookie domain) is ignored. Returns None for an empty host.
    """
    if not host:
        return None
    text = str(host).strip().strip(".").lower()
    if not text:
        return None
    extracted = _suffix_extractor()(text)
    if extracted.domain and extracted.suffix:
        return f"{extracted.domain}.{extracted.suffix}"
    return text


def url_host(url: Optional[str]) -> Optional[str]:
    """Return the host of a URL in lower case, or None if it has none."""
    if not url:
        return None
    try:
        host = urlsplit(str(url)).hostname
    except ValueError:
        return None
    return host or None


def url_domain(url: Optional[str]) -> Optional[str]:
    """Return the registrable domain of a URL, or None if it has no host."""
    return registrable_domain(url_host(url))


def parse_record_time(value: Any) -> Optional[datetime]:
    """Read a stored time as UTC.

    The time is read as ISO 8601. A time with an offset is converted to
    UTC; a time without an offset is taken as UTC. Returns a naive datetime
    in UTC, or None if the value is empty or cannot be read.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        try:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
        except (OverflowError, ValueError):
            # In UTC the time would be before the year 1 or after 9999
            return None
    return parsed


def parse_config_date(value: Any) -> Tuple[Optional[date], bool]:
    """Read a from / to date of the settings.

    Returns ``(date, True)`` for a date in the form YYYY-MM-DD,
    ``(None, True)`` for an empty value and ``(None, False)`` for anything
    else.
    """
    text = str(value or "").strip()
    if not text:
        return None, True
    if len(text) != 10:
        return None, False
    try:
        return datetime.strptime(text, "%Y-%m-%d").date(), True
    except ValueError:
        return None, False


def split_terms(text: Any) -> List[str]:
    """Split the comma-separated "URL contains" text into lower-case terms."""
    return [part.strip().casefold() for part in str(text or "").split(",") if part.strip()]


def interval_start(day: date, interval: str) -> date:
    """First day of the interval that holds ``day``."""
    if interval == "week":
        return day - timedelta(days=day.weekday())
    if interval == "month":
        return day.replace(day=1)
    if interval == "year":
        return date(day.year, 1, 1)
    return day


def next_interval(start: date, interval: str) -> date:
    """First day of the interval after the one that starts on ``start``."""
    if interval == "week":
        return start + timedelta(days=7)
    if interval == "month":
        if start.month == 12:
            return date(start.year + 1, 1, 1)
        return date(start.year, start.month + 1, 1)
    if interval == "year":
        return date(start.year + 1, 1, 1)
    return start + timedelta(days=1)


def count_intervals(first: date, last: date, interval: str) -> int:
    """Number of intervals from the one of ``first`` to the one of ``last``."""
    start = interval_start(first, interval)
    end = interval_start(last, interval)
    if interval == "week":
        return (end - start).days // 7 + 1
    if interval == "month":
        return (end.year - start.year) * 12 + (end.month - start.month) + 1
    if interval == "year":
        return end.year - start.year + 1
    return (end - start).days + 1


def choose_interval(first: date, last: date) -> str:
    """The smallest of day, week and month that keeps the chart at
    MAX_AUTO_BARS or fewer; year if none of them does."""
    for interval in ("day", "week", "month"):
        if count_intervals(first, last, interval) <= MAX_AUTO_BARS:
            return interval
    return "year"


def fit_interval(first: date, last: date, interval: str) -> Optional[str]:
    """``interval``, or the next coarser one that keeps the chart at
    MAX_BARS or fewer. None if not even a year per bar does."""
    for step in INTERVAL_STEPS[INTERVAL_STEPS.index(interval):]:
        if count_intervals(first, last, step) <= MAX_BARS:
            return step
    return None


@dataclass
class Record:
    """One counted record."""

    key: str
    kind: str
    is_visit: bool
    time: Optional[datetime]
    value: str
    table: str
    row_id: int
    browser: str = ""
    profile: str = ""
    source_path: str = ""


def build_bars(records: Sequence[Record], interval: str) -> List[Dict[str, Any]]:
    """Count the timed records per interval, from the first to the last.

    Every interval in between is listed, also the empty ones.
    """
    timed = [r for r in records if r.time is not None]
    if not timed:
        return []
    visits: Dict[date, int] = {}
    traces: Dict[date, int] = {}
    for record in timed:
        start = interval_start(record.time.date(), interval)
        target = visits if record.is_visit else traces
        target[start] = target.get(start, 0) + 1

    first = interval_start(min(r.time for r in timed).date(), interval)
    last = interval_start(max(r.time for r in timed).date(), interval)
    bars = []
    current = first
    while True:
        bars.append({
            "start": current,
            "visits": visits.get(current, 0),
            "traces": traces.get(current, 0),
        })
        if current >= last:
            # Stop before the step: there is no interval after the year 9999
            break
        current = next_interval(current, interval)
    return bars


# =============================================================================
# Module
# =============================================================================


class UrlVisitTimelineModule(BaseReportModule):
    """Bar chart of the visits and other traces of chosen URLs or domains."""

    NONE = "none"
    ANY_TAG = "any_tag"
    ANY_MATCH = "any_match"
    TAG_PREFIX = "tag:"
    MATCH_PREFIX = "list:"

    GROUP_URL = "url"
    GROUP_DOMAIN = "domain"

    INTERVALS = ("auto", "day", "week", "month")
    LIMITS = ("10", "25", "50")

    @property
    def metadata(self) -> ModuleMetadata:
        return ModuleMetadata(
            module_id="url_visit_timeline",
            name="URL Visit Timeline",
            description="Bar chart of the visits and other traces of chosen URLs or domains over time",
            category="Timeline",
            icon="📊",
        )

    def get_filter_fields(self) -> List[FilterField]:
        return [
            # ── Title group ─────────────────────────────────────────
            FilterField(
                key="show_title",
                label="Show Title",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Display a title at the top of this section",
            ),
            FilterField(
                key="custom_title",
                label="Custom Title",
                filter_type=FilterType.TEXT,
                default="",
                help_text="Custom title (leave empty for default)",
            ),
            # ── Description group ───────────────────────────────────
            FilterField(
                key="show_description",
                label="Show Description",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Display a short description below the title",
            ),
            FilterField(
                key="custom_description",
                label="Custom Description",
                filter_type=FilterType.TEXT,
                default="",
                help_text="Custom description (leave empty for default)",
            ),
            # ── Data filters ────────────────────────────────────────
            FilterField(
                key="grouping",
                label="Grouping",
                filter_type=FilterType.DROPDOWN,
                default=self.GROUP_URL,
                options=[
                    (self.GROUP_URL, "Per exact URL"),
                    (self.GROUP_DOMAIN, "Per domain"),
                ],
                help_text=(
                    "Per exact URL: one chart per URL. Per domain: one chart per "
                    "domain (example.com with all its subdomains); cookies of "
                    "the domain count as traces."
                ),
            ),
            FilterField(
                key="tag_filter",
                label="URLs with Tag",
                filter_type=FilterType.DROPDOWN,
                default=self.NONE,
                options=[(self.NONE, "Not used"), (self.ANY_TAG, "Any tag")],
                help_text=(
                    "Choose the URLs that carry a tag (specific tags loaded "
                    "dynamically). Set at least one of tag, match or text."
                ),
            ),
            FilterField(
                key="match_filter",
                label="URLs with Match",
                filter_type=FilterType.DROPDOWN,
                default=self.NONE,
                options=[(self.NONE, "Not used"), (self.ANY_MATCH, "Any reference list")],
                help_text=(
                    "Choose the URLs that match a reference list (lists loaded "
                    "dynamically). Set at least one of tag, match or text."
                ),
            ),
            FilterField(
                key="url_contains",
                label="URL Contains",
                filter_type=FilterType.TEXT,
                default="",
                placeholder="e.g., keyword1, keyword2",
                help_text=(
                    "Choose the URLs that contain this text (comma-separated "
                    "for several; per domain: the domain must contain it). "
                    "A URL is chosen if it meets any of tag, match or text."
                ),
            ),
            FilterField(
                key="include_traces",
                label="Include Other Traces",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text=(
                    "Also count downloads, bookmarks, session tab entries and "
                    "(per domain) cookies. Off: visits only."
                ),
            ),
            FilterField(
                key="date_from",
                label="From Date",
                filter_type=FilterType.TEXT,
                default="",
                placeholder="YYYY-MM-DD",
                help_text="First day (UTC) of the period. Leave empty for no limit.",
            ),
            FilterField(
                key="date_to",
                label="To Date",
                filter_type=FilterType.TEXT,
                default="",
                placeholder="YYYY-MM-DD",
                help_text="Last day (UTC) of the period. Leave empty for no limit.",
            ),
            FilterField(
                key="interval",
                label="Interval",
                filter_type=FilterType.DROPDOWN,
                default="auto",
                options=[
                    ("auto", "Automatic"),
                    ("day", "Day"),
                    ("week", "Week"),
                    ("month", "Month"),
                ],
                help_text=(
                    f"Time per bar. Automatic: day, week or month, so that a "
                    f"chart has at most {MAX_AUTO_BARS} bars (year if even month "
                    f"gives more). No chart has more than {MAX_BARS} bars: a "
                    f"finer interval is then replaced by a coarser one, with a note."
                ),
            ),
            # ── Display options ─────────────────────────────────────
            FilterField(
                key="show_records",
                label="Show Table of Records",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="List every counted record under its chart",
            ),
            # ── Limit ───────────────────────────────────────────────
            FilterField(
                key="limit",
                label="Limit",
                filter_type=FilterType.DROPDOWN,
                default="10",
                options=[(value, value) for value in self.LIMITS],
                help_text="Maximum number of charts; the URLs or domains with the most visits first",
            ),
            # ── Footer ──────────────────────────────────────────────
            FilterField(
                key="show_filter_info",
                label="Show Filter Info",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Display filter criteria below the content",
            ),
        ]

    def get_dynamic_options(
        self, key: str, db_conn: sqlite3.Connection
    ) -> Optional[List[tuple]]:
        if key == "tag_filter":
            options = [(self.NONE, "Not used"), (self.ANY_TAG, "Any tag")]
            try:
                rows = db_conn.execute(
                    """
                    SELECT DISTINCT t.name
                    FROM tags t
                    JOIN tag_associations ta ON ta.tag_id = t.id
                    WHERE ta.artifact_type = 'url'
                    ORDER BY t.name
                    """
                ).fetchall()
                options.extend(
                    (f"{self.TAG_PREFIX}{name}", f"Tag: {name}") for (name,) in rows
                )
            except sqlite3.Error:
                pass
            return options

        if key == "match_filter":
            options = [(self.NONE, "Not used"), (self.ANY_MATCH, "Any reference list")]
            try:
                rows = db_conn.execute(
                    "SELECT DISTINCT list_name FROM url_matches "
                    "WHERE list_name IS NOT NULL ORDER BY list_name"
                ).fetchall()
                options.extend(
                    (f"{self.MATCH_PREFIX}{name}", f"List: {name}") for (name,) in rows
                )
            except sqlite3.Error:
                pass
            return options

        return None

    def validate_config(self, config: Dict[str, Any]) -> List[str]:
        errors = super().validate_config(config)
        if not self._has_selection(config):
            errors.append(
                "Choose at least one of: URLs with Tag, URLs with Match, URL Contains"
            )
        start, start_ok = parse_config_date(config.get("date_from"))
        end, end_ok = parse_config_date(config.get("date_to"))
        if not start_ok:
            errors.append("From Date must be a date in the form YYYY-MM-DD")
        if not end_ok:
            errors.append("To Date must be a date in the form YYYY-MM-DD")
        if start and end and start > end:
            errors.append("From Date is after To Date")
        return errors

    # ------------------------------------------------------------------
    # Rendering
    # ------------------------------------------------------------------

    def render(
        self,
        db_conn: sqlite3.Connection,
        evidence_id: int,
        config: Dict[str, Any],
    ) -> str:
        try:
            context = self.build_context(db_conn, evidence_id, config)
        except Exception as exc:
            return (
                '<div class="module-error">Error loading URL visit timeline: '
                f"{html.escape(str(exc))}</div>"
            )
        env = Environment(
            loader=FileSystemLoader(get_module_template_dir(__file__)),
            autoescape=True,
        )
        return env.get_template("template.html").render(**context)

    def build_context(
        self,
        db_conn: sqlite3.Connection,
        evidence_id: int,
        config: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Work out everything the template shows.

        Returns the template context: the settings that are shown, a message
        instead of the charts (no choice, invalid date, no records), and one
        block per URL or domain. Raises on a database error.
        """
        locale = config.get("_locale", "en")
        t = config.get("_translations", {}) or {}
        date_format = config.get("_date_format", "eu")

        show_title = config.get("show_title", True)
        custom_title = (config.get("custom_title", "") or "").strip()
        title_text = custom_title or t.get("url_visit_timeline_title", self.metadata.name)
        show_description = config.get("show_description", True)
        custom_description = (config.get("custom_description", "") or "").strip()
        description_text = custom_description or t.get(
            "url_visit_timeline_description", self.metadata.description
        )

        grouping = config.get("grouping", self.GROUP_URL)
        if grouping not in (self.GROUP_URL, self.GROUP_DOMAIN):
            grouping = self.GROUP_URL
        tag_filter = config.get("tag_filter", self.NONE) or self.NONE
        match_filter = config.get("match_filter", self.NONE) or self.NONE
        terms = split_terms(config.get("url_contains", ""))
        include_traces = bool(config.get("include_traces", True))
        interval_setting = config.get("interval", "auto")
        if interval_setting not in self.INTERVALS:
            interval_setting = "auto"
        show_records = bool(config.get("show_records", False))
        limit_text = str(config.get("limit", "10"))
        limit = int(limit_text) if limit_text in self.LIMITS else 10
        show_filter_info = bool(config.get("show_filter_info", False))

        context: Dict[str, Any] = {
            "show_title": show_title,
            "title_text": title_text,
            "show_description": show_description,
            "description_text": description_text,
            "t": t,
            "locale": locale,
            "message": None,
            "blocks": [],
            "domain_mode": grouping == self.GROUP_DOMAIN,
            "include_traces": include_traces,
            "show_records": show_records,
            "hidden_by_limit": 0,
            "without_records": 0,
            "limit": limit,
            "show_filter_info": show_filter_info,
            "filter_description": "",
        }

        date_from, from_ok = parse_config_date(config.get("date_from"))
        date_to, to_ok = parse_config_date(config.get("date_to"))
        context["filter_description"] = self._filter_description(
            grouping, tag_filter, match_filter, terms, include_traces,
            date_from, date_to, t,
        )

        if not self._has_selection(config):
            context["message"] = t.get(
                "url_visit_timeline_no_selection",
                "No URLs chosen. Choose at least one tag, reference list or "
                "\"URL contains\" text in the settings of this module. Without "
                "a choice no chart is drawn, so that the report does not show "
                "every URL of the case.",
            )
            return context
        if not from_ok or not to_ok:
            bad = config.get("date_from") if not from_ok else config.get("date_to")
            context["message"] = t.get(
                "url_visit_timeline_invalid_date",
                "The date \"{value}\" is not a date in the form YYYY-MM-DD. No chart was drawn.",
            ).replace("{value}", str(bad))
            return context
        if date_from and date_to and date_from > date_to:
            context["message"] = t.get(
                "url_visit_timeline_date_order",
                "The from date is after the to date. No chart was drawn.",
            )
            return context

        sources = [
            s for s in RECORD_SOURCES
            if (include_traces or s.is_visit)
            and (grouping == self.GROUP_DOMAIN or not s.by_host)
        ]

        keys = self._chosen_keys(
            db_conn, evidence_id, grouping, tag_filter, match_filter, terms
        )
        records_by_key = self._collect_records(
            db_conn, evidence_id, grouping, keys, sources, date_from, date_to
        )

        ranked = []
        for key, records in records_by_key.items():
            if not records:
                continue
            visits = sum(1 for r in records if r.is_visit and r.time is not None)
            traces = sum(1 for r in records if not r.is_visit and r.time is not None)
            ranked.append((-visits, -traces, key))
        ranked.sort()
        shown = [key for _, _, key in ranked[:limit]]
        if show_records:
            self._add_details(
                db_conn, [r for key in shown for r in records_by_key[key]]
            )

        context["without_records"] = len(keys) - len(ranked)
        context["hidden_by_limit"] = max(0, len(ranked) - limit)
        context["blocks"] = [
            self._build_block(key, records_by_key[key], interval_setting,
                              include_traces, show_records, grouping, date_format, t)
            for key in shown
        ]
        if not context["blocks"]:
            context["message"] = t.get(
                "url_visit_timeline_no_records",
                "No records found for the chosen URLs.",
            )
        return context

    # ------------------------------------------------------------------
    # Choosing the URLs or domains
    # ------------------------------------------------------------------

    def _has_selection(self, config: Dict[str, Any]) -> bool:
        tag_filter = config.get("tag_filter", self.NONE) or self.NONE
        match_filter = config.get("match_filter", self.NONE) or self.NONE
        return (
            tag_filter != self.NONE
            or match_filter != self.NONE
            or bool(split_terms(config.get("url_contains", "")))
        )

    def _key_of(self, value: Optional[str], grouping: str, by_host: bool = False) -> Optional[str]:
        """The URL or domain a stored value belongs to."""
        if not value:
            return None
        if by_host:
            return registrable_domain(value) if grouping == self.GROUP_DOMAIN else None
        if grouping == self.GROUP_DOMAIN:
            return url_domain(value)
        return str(value)

    def _chosen_keys(
        self,
        db_conn: sqlite3.Connection,
        evidence_id: int,
        grouping: str,
        tag_filter: str,
        match_filter: str,
        terms: List[str],
    ) -> List[str]:
        """URLs or domains chosen by tag, match or text (any of them)."""
        chosen_urls: Set[str] = set()

        if tag_filter != self.NONE:
            query = """
                SELECT DISTINCT u.url
                FROM urls u
                JOIN tag_associations ta
                    ON ta.artifact_id = u.id AND ta.artifact_type = 'url'
            """
            params: List[Any] = []
            if tag_filter != self.ANY_TAG:
                query += " JOIN tags t ON t.id = ta.tag_id AND t.name = ?"
                params.append(self._strip_prefix(tag_filter, self.TAG_PREFIX))
            query += " WHERE u.evidence_id = ?"
            params.append(evidence_id)
            chosen_urls.update(row[0] for row in db_conn.execute(query, params) if row[0])

        if match_filter != self.NONE:
            query = """
                SELECT DISTINCT u.url
                FROM urls u
                JOIN url_matches m ON m.url_id = u.id
                WHERE u.evidence_id = ?
            """
            params = [evidence_id]
            if match_filter != self.ANY_MATCH:
                query += " AND m.list_name = ?"
                params.append(self._strip_prefix(match_filter, self.MATCH_PREFIX))
            chosen_urls.update(row[0] for row in db_conn.execute(query, params) if row[0])

        keys: Set[str] = set()
        for url in chosen_urls:
            key = self._key_of(url, grouping)
            if key:
                keys.add(key)

        if terms:
            for value, by_host in self._all_values(db_conn, evidence_id, grouping):
                key = self._key_of(value, grouping, by_host)
                if not key or key in keys:
                    continue
                if any(term in key.casefold() for term in terms):
                    keys.add(key)

        return sorted(keys)

    def _all_values(
        self, db_conn: sqlite3.Connection, evidence_id: int, grouping: str
    ) -> Iterable[Tuple[str, bool]]:
        """Every distinct URL (and, per domain, cookie host) of the evidence."""
        seen: Set[Tuple[str, str]] = set()
        tables = [("urls", "url", False)]
        for source in RECORD_SOURCES:
            if source.by_host and grouping != self.GROUP_DOMAIN:
                continue
            tables.append((source.table, source.value_column, source.by_host))
        for table, column, by_host in tables:
            if (table, column) in seen:
                continue
            seen.add((table, column))
            rows = db_conn.execute(
                f"SELECT DISTINCT {column} FROM {table} WHERE evidence_id = ?",
                (evidence_id,),
            )
            for (value,) in rows:
                if value:
                    yield str(value), by_host

    @staticmethod
    def _strip_prefix(value: str, prefix: str) -> str:
        return value[len(prefix):] if value.startswith(prefix) else value

    # ------------------------------------------------------------------
    # Collecting the records
    # ------------------------------------------------------------------

    def _collect_records(
        self,
        db_conn: sqlite3.Connection,
        evidence_id: int,
        grouping: str,
        keys: Sequence[str],
        sources: Sequence[RecordSource],
        date_from: Optional[date],
        date_to: Optional[date],
    ) -> Dict[str, List[Record]]:
        """The records of the chosen keys in the period, without details.

        Each source table is read once, with the id, the URL (or host) and
        the time of each row: the URL columns have no index, so a query per
        chosen URL would read the whole table each time. Browser, profile
        and source file are read later, only for the blocks that are shown
        (``_add_details``). A record without a time is kept: it is counted
        apart and not placed in the chart.
        """
        records: Dict[str, List[Record]] = {key: [] for key in keys}
        if not keys:
            return records

        for source in sources:
            key_cache: Dict[str, Optional[str]] = {}
            query = (
                f"SELECT id, {source.value_column}, {source.time_column} "
                f"FROM {source.table} WHERE evidence_id = ? ORDER BY id"
            )
            for row_id, value, raw_time in db_conn.execute(query, (evidence_id,)):
                if not value:
                    continue
                value = str(value)
                if value in key_cache:
                    key = key_cache[value]
                else:
                    key = key_cache[value] = self._key_of(value, grouping, source.by_host)
                if key is None or key not in records:
                    continue
                moment = parse_record_time(raw_time)
                if moment is not None and not self._in_period(moment, date_from, date_to):
                    continue
                records[key].append(Record(
                    key=key,
                    kind=source.kind,
                    is_visit=source.is_visit,
                    time=moment,
                    value=value,
                    table=source.table,
                    row_id=row_id,
                ))
        return records

    def _add_details(self, db_conn: sqlite3.Connection, records: Sequence[Record]) -> None:
        """Read browser, profile and source file of the given records."""
        by_table: Dict[str, List[Record]] = {}
        for record in records:
            by_table.setdefault(record.table, []).append(record)
        for table, table_records in by_table.items():
            ids = sorted({r.row_id for r in table_records})
            details: Dict[int, Tuple[Any, Any, Any]] = {}
            for start in range(0, len(ids), _ID_CHUNK):
                chunk = ids[start:start + _ID_CHUNK]
                placeholders = ",".join("?" * len(chunk))
                for row_id, browser, profile, source_path in db_conn.execute(
                    f"SELECT id, browser, profile, source_path FROM {table} "
                    f"WHERE id IN ({placeholders})",
                    chunk,
                ):
                    details[row_id] = (browser, profile, source_path)
            for record in table_records:
                browser, profile, source_path = details.get(record.row_id, (None, None, None))
                record.browser = browser or ""
                record.profile = profile or ""
                record.source_path = source_path or ""

    @staticmethod
    def _in_period(moment: datetime, date_from: Optional[date], date_to: Optional[date]) -> bool:
        day = moment.date()
        if date_from and day < date_from:
            return False
        if date_to and day > date_to:
            return False
        return True

    # ------------------------------------------------------------------
    # One block
    # ------------------------------------------------------------------

    def _build_block(
        self,
        key: str,
        records: List[Record],
        interval_setting: str,
        include_traces: bool,
        show_records: bool,
        grouping: str,
        date_format: str,
        t: Dict[str, str],
    ) -> Dict[str, Any]:
        timed = sorted(
            (r for r in records if r.time is not None),
            key=lambda r: (r.time, KIND_ORDER.get(r.kind, 99), r.table, r.row_id),
        )
        untimed = sorted(
            (r for r in records if r.time is None),
            key=lambda r: (KIND_ORDER.get(r.kind, 99), r.table, r.row_id),
        )

        visits = sum(1 for r in timed if r.is_visit)
        trace_counts: Dict[str, int] = {}
        for record in timed:
            if not record.is_visit:
                trace_counts[record.kind] = trace_counts.get(record.kind, 0) + 1
        traces = [
            {"label": self._kind_label(kind, t), "count": count}
            for kind, count in sorted(trace_counts.items(), key=lambda kv: KIND_ORDER.get(kv[0], 99))
        ]

        interval = ""
        bars: List[Dict[str, Any]] = []
        max_count = 0
        chart_notes: List[str] = []
        if timed:
            first, last = timed[0].time.date(), timed[-1].time.date()
            wanted = (
                choose_interval(first, last) if interval_setting == "auto" else interval_setting
            )
            fitted = fit_interval(first, last, wanted)
            span = {
                "{first}": self._format_time(timed[0].time, date_format),
                "{last}": self._format_time(timed[-1].time, date_format),
                "{max}": str(MAX_BARS),
            }
            if fitted is None:
                chart_notes.append(self._fill(t.get(
                    "url_visit_timeline_span_too_long",
                    "The records span {first} to {last}: even one bar per year "
                    "would give more than {max} bars, so no chart is drawn. "
                    "Limit the period with From Date and To Date.",
                ), span))
            else:
                interval = fitted
                if fitted != wanted:
                    chart_notes.append(self._fill(t.get(
                        "url_visit_timeline_coarser",
                        "One bar per {wanted} would give more than {max} bars; "
                        "the chart uses one bar per {interval}.",
                    ), dict(span, **{
                        "{wanted}": self._interval_name(wanted, t),
                        "{interval}": self._interval_name(fitted, t),
                    })))
                if fitted == "year" or fitted != wanted:
                    chart_notes.append(self._fill(t.get(
                        "url_visit_timeline_wide_span",
                        "The records span {first} to {last}. For a finer chart, "
                        "limit the period with From Date and To Date.",
                    ), span))
                bars = build_bars(timed, interval)
                max_count = max(bar["visits"] + bar["traces"] for bar in bars)
                for bar in bars:
                    bar["label"] = self._interval_label(bar["start"], interval, date_format)
                    bar["visit_pct"] = f"{bar['visits'] * 100 / max_count:.3f}"
                    bar["trace_pct"] = f"{bar['traces'] * 100 / max_count:.3f}"

        table_rows = []
        for record in (timed + untimed) if show_records else ():
            table_rows.append({
                "time": self._format_time(record.time, date_format) if record.time else "",
                "kind": self._kind_label(record.kind, t),
                "value": record.value,
                "browser": record.browser,
                "profile": record.profile,
                "source_path": record.source_path,
            })

        return {
            "key": key,
            "first_seen": self._format_time(timed[0].time, date_format) if timed else "",
            "last_seen": self._format_time(timed[-1].time, date_format) if timed else "",
            "visits": visits,
            "traces": traces,
            "untimed": len(untimed),
            "bars": bars,
            "max_count": max_count,
            "interval": interval,
            "interval_label": self._interval_name(interval, t) if interval else "",
            "chart_notes": chart_notes,
            "first_label": bars[0]["label"] if bars else "",
            "last_label": bars[-1]["label"] if bars else "",
            "has_traces": include_traces,
            "records": table_rows,
            "domain_mode": grouping == self.GROUP_DOMAIN,
        }

    @staticmethod
    def _kind_label(kind: str, t: Dict[str, str]) -> str:
        return t.get(f"url_visit_timeline_kind_{kind}", KIND_FALLBACK_LABELS.get(kind, kind))

    @staticmethod
    def _format_time(moment: datetime, date_format: str) -> str:
        return format_datetime(moment.isoformat(), date_format, include_time=True, include_seconds=True)

    @staticmethod
    def _interval_name(interval: str, t: Dict[str, str]) -> str:
        fallback = {
            "day": "day", "week": "week (Monday to Sunday)", "month": "month", "year": "year",
        }
        return t.get(f"url_visit_timeline_interval_{interval}", fallback.get(interval, interval))

    @staticmethod
    def _fill(text: str, values: Dict[str, str]) -> str:
        for placeholder, value in values.items():
            text = text.replace(placeholder, value)
        return text

    @staticmethod
    def _interval_label(start: date, interval: str, date_format: str) -> str:
        if interval == "year":
            return str(start.year)
        if interval == "month":
            return start.strftime("%m/%Y" if date_format == "us" else "%m.%Y")
        return format_date(start.isoformat(), date_format)

    # ------------------------------------------------------------------
    # Filter description
    # ------------------------------------------------------------------

    def _filter_description(
        self,
        grouping: str,
        tag_filter: str,
        match_filter: str,
        terms: List[str],
        include_traces: bool,
        date_from: Optional[date],
        date_to: Optional[date],
        t: Dict[str, str],
    ) -> str:
        parts = []
        if grouping == self.GROUP_DOMAIN:
            parts.append(t.get("url_visit_timeline_filter_per_domain", "per domain"))
        else:
            parts.append(t.get("url_visit_timeline_filter_per_url", "per exact URL"))

        chosen = []
        if tag_filter == self.ANY_TAG:
            chosen.append(t.get("url_visit_timeline_filter_any_tag", "any tag"))
        elif tag_filter != self.NONE:
            chosen.append(
                t.get("url_visit_timeline_filter_tag", "tag: {tag}").replace(
                    "{tag}", self._strip_prefix(tag_filter, self.TAG_PREFIX)
                )
            )
        if match_filter == self.ANY_MATCH:
            chosen.append(t.get("url_visit_timeline_filter_any_match", "any reference list"))
        elif match_filter != self.NONE:
            chosen.append(
                t.get("url_visit_timeline_filter_match", "list: {list}").replace(
                    "{list}", self._strip_prefix(match_filter, self.MATCH_PREFIX)
                )
            )
        if terms:
            chosen.append(
                t.get("url_visit_timeline_filter_contains", "contains: {text}").replace(
                    "{text}", ", ".join(terms)
                )
            )
        if chosen:
            separator = " " + t.get("url_visit_timeline_filter_or", "or") + " "
            parts.append(separator.join(chosen))

        if date_from or date_to:
            parts.append(
                f"{date_from.isoformat() if date_from else '…'} → "
                f"{date_to.isoformat() if date_to else '…'}"
            )
        if not include_traces:
            parts.append(t.get("url_visit_timeline_filter_visits_only", "visits only"))
        return " | ".join(parts)
