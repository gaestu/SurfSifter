"""Tests for the appendix site engagement module."""

from __future__ import annotations

import re
import sqlite3
from typing import Generator

import pytest

from core.database.connection import migrate
from core.database.helpers.site_engagement import insert_site_engagements
from core.database.helpers.tags import insert_tag, insert_tag_association
from core.database.manager import EVIDENCE_MIGRATIONS_DIR
from reports.appendix import AppendixSiteEngagementModule, get_registry
from reports.locales import get_translations


def _site(origin, score, last, *, browser="chrome", profile="Default",
          points=None, shortcut=None, evidence_source="Default/Preferences"):
    return {
        "browser": browser,
        "profile": profile,
        "origin": origin,
        "engagement_type": "site_engagement",
        "raw_score": score,
        "points_added_today": points,
        "last_engagement_time_utc": last,
        "last_shortcut_launch_time_utc": shortcut,
        "run_id": "run-1",
        "source_path": f"/Users/alice/AppData/Local/Google/Chrome/User Data/{evidence_source}",
    }


def _media(origin, visits, playbacks, last, *, browser="chrome",
           profile="Default"):
    return {
        "browser": browser,
        "profile": profile,
        "origin": origin,
        "engagement_type": "media_engagement",
        "visits": visits,
        "media_playbacks": playbacks,
        "last_media_playback_time_utc": last,
        "run_id": "run-1",
        "source_path": "/Users/alice/AppData/Local/Google/Chrome/User Data/Default/Preferences",
    }


@pytest.fixture
def module() -> AppendixSiteEngagementModule:
    return AppendixSiteEngagementModule()


@pytest.fixture
def test_db() -> Generator[sqlite3.Connection, None, None]:
    """Evidence database with the real schema and sample engagement rows."""
    conn = sqlite3.connect(":memory:")
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)

    insert_site_engagements(conn, 1, [
        # id 1
        _site("https://news.example", 42.5, "2024-01-03T10:00:00+00:00",
              points=1.25, shortcut="2024-01-02T08:00:00+00:00"),
        # id 2
        _site("https://mail.example", 7.0, "2024-01-05T10:00:00+00:00"),
        # id 3
        _site("https://edge-only.example", 12.0, "2024-01-04T10:00:00+00:00",
              browser="edge", profile="Profile 1",
              evidence_source="Profile 1/Preferences"),
        # id 4
        _media("https://video.example", 17, 9, "2024-01-02T09:00:00+00:00"),
        # id 5
        _media("https://music.example", 3, 1, "2024-01-06T09:00:00+00:00",
               browser="edge"),
    ])
    # A row of another evidence must not appear.
    insert_site_engagements(conn, 2, [
        _site("https://leak.example", 99.0, "2024-01-01T10:00:00+00:00"),
        _media("https://leak-media.example", 99, 99, "2024-01-01T10:00:00+00:00"),
    ])

    tag_id = insert_tag(conn, 1, "review")
    insert_tag_association(conn, tag_id, 1, "site_engagement", 1)
    insert_tag_association(conn, tag_id, 1, "site_engagement", 4)
    # The same id under another artifact type is not a site engagement tag.
    insert_tag_association(conn, tag_id, 1, "site_permission", 2)
    conn.commit()
    yield conn
    conn.close()


def _positions(html: str, *needles: str) -> list[int]:
    positions = [html.find(n) for n in needles]
    assert all(p >= 0 for p in positions), (needles, positions)
    return positions


def _section(html: str, title: str) -> str:
    """The part of the output from the heading ``title`` to the next heading."""
    start = html.index(f">{title} (")
    nxt = html.find('<h4 class="appendix-subheader">', start)
    return html[start:] if nxt < 0 else html[start:nxt]


class TestMetadata:
    def test_module_id(self, module: AppendixSiteEngagementModule) -> None:
        assert module.metadata.module_id == "appendix_site_engagement"

    def test_category(self, module: AppendixSiteEngagementModule) -> None:
        assert module.metadata.category == "Appendix"

    def test_default_title(self, module: AppendixSiteEngagementModule) -> None:
        assert module.get_default_title() == "Site Engagement"

    def test_registered(self) -> None:
        assert get_registry().is_registered("appendix_site_engagement")


class TestFilterFields:
    def test_has_expected_fields(
        self, module: AppendixSiteEngagementModule
    ) -> None:
        keys = {f.key for f in module.get_filter_fields()}
        assert {
            "tag_filter",
            "browser_filter",
            "engagement_type",
            "min_score",
            "group_by",
            "show_score",
            "show_points_today",
            "show_last_engagement",
            "show_last_shortcut",
            "show_visits",
            "show_playbacks",
            "show_last_playback",
            "show_browser",
            "show_profile",
            "show_source_path",
            "sort_by",
        } <= keys

    def test_no_grouping_by_default(
        self, module: AppendixSiteEngagementModule
    ) -> None:
        fields = {f.key: f for f in module.get_filter_fields()}
        assert fields["group_by"].default == module.GROUP_NONE

    def test_dynamic_tag_options(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        opts = module.get_dynamic_options("tag_filter", test_db)
        assert opts == [("review", "review")]

    def test_dynamic_browser_options(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        opts = module.get_dynamic_options("browser_filter", test_db)
        assert opts == [
            (module.ALL_BROWSERS, "All Browsers"),
            ("chrome", "chrome"),
            ("edge", "edge"),
        ]


class TestRender:
    def test_two_tables_with_their_own_columns(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(test_db, evidence_id=1, config={})
        site = _section(html, "Site Engagement")
        media = _section(html, "Media Engagement")

        assert ">Site Engagement (3)<" in html
        assert ">Media Engagement (2)<" in html

        assert "https://news.example" in site
        assert "https://video.example" not in site
        assert "Score" in site and "Last Engagement" in site
        assert "Visits" not in site and "Playbacks" not in site

        assert "https://video.example" in media
        assert "https://news.example" not in media
        assert "Visits" in media and "Playbacks" in media
        assert "Last Playback" in media
        assert "Score" not in media

    def test_values_are_printed(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(test_db, evidence_id=1, config={})
        # Score with two decimals, as in Browser Inventory.
        assert "42.50" in html
        assert "03.01.2024 10:00:00" in html
        media = _section(html, "Media Engagement")
        assert re.search(r">\s*17\s*<", media)
        assert re.search(r">\s*9\s*<", media)
        assert "02.01.2024 09:00:00" in media

    def test_optional_columns_are_hidden_by_default(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(test_db, evidence_id=1, config={})
        assert "Points Today" not in html
        assert "Last Shortcut Launch" not in html
        assert "Source Path" not in html
        assert "Preferences" not in html
        assert "Profile 1" not in html

    def test_optional_columns_can_be_shown(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db,
            evidence_id=1,
            config={
                "show_points_today": True,
                "show_last_shortcut": True,
                "show_source_path": True,
                "show_profile": True,
            },
        )
        site = _section(html, "Site Engagement")
        assert "Points Today" in site and "1.25" in site
        assert "Last Shortcut Launch" in site and "02.01.2024 08:00:00" in site
        assert "Source Path" in html
        assert "User Data/Profile 1/Preferences" in site
        assert "Profile 1" in site

    def test_origin_keeps_room_with_every_column_shown(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        """The table has a fixed layout: the fixed widths leave Origin room."""
        config = {f.key: True for f in module.get_filter_fields()
                  if f.key.startswith("show_")}
        html = module.render(test_db, evidence_id=1, config=config)
        for title in ("Site Engagement", "Media Engagement"):
            header = _section(html, title).split("</thead>")[0]
            assert "Origin</th>" in header
            widths = [int(w) for w in re.findall(r"width: (\d+)%", header)]
            assert sum(widths) <= 80, (title, widths)

    def test_columns_can_be_hidden(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db,
            evidence_id=1,
            config={
                "show_score": False,
                "show_visits": False,
                "show_playbacks": False,
                "show_browser": False,
            },
        )
        assert "Score" not in html
        assert "Visits" not in html
        assert "Playbacks" not in html
        assert "Browser" not in html
        assert "42.50" not in html

    def test_default_sort_is_score_and_visits_highest_first(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(test_db, evidence_id=1, config={})
        a, b, c = _positions(
            html, "https://news.example", "https://edge-only.example",
            "https://mail.example",
        )
        assert a < b < c
        v, m = _positions(html, "https://video.example", "https://music.example")
        assert v < m

    def test_sort_by_last_time_newest_first(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1, config={"sort_by": "time_desc"}
        )
        a, b, c = _positions(
            html, "https://mail.example", "https://edge-only.example",
            "https://news.example",
        )
        assert a < b < c
        m, v = _positions(html, "https://music.example", "https://video.example")
        assert m < v

    def test_sort_by_origin(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1, config={"sort_by": "origin_asc"}
        )
        a, b, c = _positions(
            html, "https://edge-only.example", "https://mail.example",
            "https://news.example",
        )
        assert a < b < c

    def test_filters_by_tag(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1, config={"tag_filter": ["review"]}
        )
        assert "https://news.example" in html
        assert "https://video.example" in html
        # id 2 carries the tag only as a site permission
        assert "https://mail.example" not in html
        assert "https://edge-only.example" not in html
        assert "https://music.example" not in html

    def test_filters_by_browser(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1, config={"browser_filter": "edge"}
        )
        assert "https://edge-only.example" in html
        assert "https://music.example" in html
        assert "https://news.example" not in html
        assert "https://video.example" not in html

    def test_site_engagement_only(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1,
            config={"engagement_type": module.TYPE_SITE},
        )
        assert ">Site Engagement (3)<" in html
        assert "Media Engagement" not in html
        assert "https://video.example" not in html

    def test_media_engagement_only(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1,
            config={"engagement_type": module.TYPE_MEDIA},
        )
        assert ">Media Engagement (2)<" in html
        assert ">Site Engagement (" not in html
        assert "https://news.example" not in html

    def test_min_score_applies_to_site_engagement_only(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1, config={"min_score": "10"}
        )
        assert ">Site Engagement (2)<" in html
        assert "https://mail.example" not in html
        assert ">Media Engagement (2)<" in html
        assert "https://video.example" in html
        assert "https://music.example" in html

    def test_group_by_browser(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1,
            config={"group_by": module.GROUP_BROWSER},
        )
        site = _section(html, "Site Engagement")
        assert ">chrome (2)<" in site
        assert ">edge (1)<" in site
        media = _section(html, "Media Engagement")
        assert ">chrome (1)<" in media
        assert ">edge (1)<" in media
        # The group heading names the browser; there is no browser column.
        assert "Browser</th>" not in html

    def test_group_by_origin_drops_origin_column(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1,
            config={"group_by": module.GROUP_ORIGIN},
        )
        assert ">https://news.example (1)<" in html
        assert "Origin</th>" not in html

    def test_empty_table_says_so(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db, evidence_id=1, config={"tag_filter": ["nonexistent"]}
        )
        assert ">Site Engagement (0)<" in html
        assert ">Media Engagement (0)<" in html
        assert "No site engagement data found" in html
        assert "No media engagement data found" in html

    def test_evidence_isolation(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(test_db, evidence_id=1, config={})
        assert "leak.example" not in html
        assert "leak-media.example" not in html

    def test_origin_is_escaped(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        insert_site_engagements(test_db, 1, [
            _site("https://x.example/<script>alert(1)</script>", 1.0, None),
        ])
        html = module.render(test_db, evidence_id=1, config={})
        assert "<script>alert(1)</script>" not in html
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html

    def test_german_labels(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        html = module.render(
            test_db,
            evidence_id=1,
            config={
                "_locale": "de",
                "_translations": get_translations("de"),
                "show_points_today": True,
                "show_source_path": True,
            },
        )
        assert ">Seitenaktivität (3)<" in html
        assert ">Medienaktivität (2)<" in html
        assert "Punktzahl" in html
        assert "Wiedergaben" in html
        assert "Punkte heute" in html
        assert "Quellpfad" in html

    def test_output_is_deterministic(
        self,
        module: AppendixSiteEngagementModule,
        test_db: sqlite3.Connection,
    ) -> None:
        config = {"group_by": module.GROUP_BROWSER, "show_source_path": True}
        first = module.render(test_db, evidence_id=1, config=config)
        second = module.render(test_db, evidence_id=1, config=config)
        assert first == second
