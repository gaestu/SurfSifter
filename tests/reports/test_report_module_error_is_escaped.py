"""
The error text of a report module is escaped in its HTML.

A module that cannot read its data shows the exception text in a
``module-error`` block. The text can hold a value from the evidence (a
table, a path, a value in a failing query); it is shown as text and never
written into the report as markup.
"""
from __future__ import annotations

import importlib
import sqlite3

import pytest

HOSTILE = '<script>alert(1)</script><b>bold</b>'
ESCAPED = "&lt;script&gt;alert(1)&lt;/script&gt;&lt;b&gt;bold&lt;/b&gt;"

MODULES = [
    "reports.modules.application_execution.module:ApplicationExecutionModule",
    "reports.modules.autofill.module:AutofillModule",
    "reports.modules.bookmarks.module:BookmarksModule",
    "reports.modules.browser_downloads.module:BrowserDownloadsModule",
    "reports.modules.browser_history.module:BrowserHistoryModule",
    "reports.modules.cookies.module:CookiesModule",
    "reports.modules.credentials.module:CredentialsModule",
    "reports.modules.installed_applications.module:InstalledApplicationsModule",
    "reports.modules.jump_lists.module:JumpListsModule",
    "reports.modules.site_engagement.module:SiteEngagementModule",
    "reports.modules.site_permissions.module:SitePermissionsModule",
    "reports.modules.tagged_file_list.module:TaggedFileListModule",
    "reports.modules.url_summary.module:UrlSummaryModule",
    "reports.modules.url_visit_timeline.module:UrlVisitTimelineModule",
    "reports.appendix._example.module:AppendixExampleModule",
    "reports.appendix.autofill.module:AppendixAutofillModule",
    "reports.appendix.cookies.module:AppendixCookiesModule",
    "reports.appendix.download_audit.module:AppendixDownloadAuditModule",
    "reports.appendix.download_list.module:AppendixDownloadListModule",
    "reports.appendix.extracted_analyzed_data.module:AppendixExtractedAnalyzedDataModule",
    "reports.appendix.file_list.module:AppendixFileListModule",
    "reports.appendix.image_list.module:AppendixImageListModule",
    "reports.appendix.jump_lists.module:AppendixJumpListsModule",
    "reports.appendix.search_terms.module:AppendixSearchTermsModule",
    "reports.appendix.site_engagement.module:AppendixSiteEngagementModule",
    "reports.appendix.site_permissions.module:AppendixSitePermissionsModule",
    "reports.appendix.url_list.module:AppendixUrlListModule",
]


# Settings for a module that reads nothing without them
CONFIGS = {
    # Without a chosen URL the module shows a message and reads nothing
    "reports.modules.url_visit_timeline.module:UrlVisitTimelineModule": {"url_contains": "x"},
}


class _FailingConnection(sqlite3.Connection):
    """A database whose every query fails with a text that looks like markup."""

    def execute(self, *args, **kwargs):
        raise sqlite3.OperationalError(HOSTILE)

    def cursor(self, *args, **kwargs):
        raise sqlite3.OperationalError(HOSTILE)


@pytest.mark.parametrize("target", MODULES)
def test_the_error_text_of_a_module_is_escaped(target):
    module_path, class_name = target.split(":")
    module = getattr(importlib.import_module(module_path), class_name)()
    conn = sqlite3.connect(":memory:", factory=_FailingConnection)
    try:
        html = module.render(conn, 1, dict(CONFIGS.get(target, {})))
    finally:
        conn.close()

    assert "module-error" in html
    assert HOSTILE not in html
    assert ESCAPED in html


class _RaisingModule:
    metadata = type("Metadata", (), {"name": "Raising"})()

    def render(self, db_conn, evidence_id, config):
        raise RuntimeError(HOSTILE)


@pytest.mark.parametrize("part", ["section", "appendix"])
def test_the_error_text_of_a_module_that_raises_is_escaped(monkeypatch, part):
    import reports.generator as generator

    module = {"module_id": "raising", "config": {}, "title": ""}
    monkeypatch.setattr(generator, "get_custom_sections", lambda conn, evidence_id: [{"id": 1, "title": "S"}])
    monkeypatch.setattr(generator, "get_section_modules", lambda conn, section_id: [module])
    monkeypatch.setattr(generator, "get_appendix_modules", lambda conn, evidence_id: [module])
    conn = sqlite3.connect(":memory:")
    builder = generator.ReportBuilder(conn, evidence_id=1)
    monkeypatch.setattr(builder._registry, "get_module", lambda module_id: _RaisingModule())
    monkeypatch.setattr(builder._appendix_registry, "get_module", lambda module_id: _RaisingModule())

    if part == "section":
        html = builder.load_sections_from_db().get_data().sections[0].modules[0]["rendered_html"]
    else:
        html = builder.load_appendix_from_db().get_data().appendix_modules[0]["rendered_html"]
    conn.close()

    assert HOSTILE not in html
    assert ESCAPED in html
