"""Summaries of Run All and the case-wide run list partial runs (issue #107).

Without partial runs both summaries are the same as before #107.
"""
from __future__ import annotations

from app.services.batch_summary import (
    CASE_WIDE_PARTIAL_HINT,
    PARTIAL_HINT,
    case_wide_summary,
    run_all_summary,
)

# ---------------------------------------------------------------------------
# Run All
# ---------------------------------------------------------------------------


def test_run_all_without_partial_runs_is_unchanged():
    summary = run_all_summary(
        ["Chromium History", "File List"],
        [],
        [("Safari History", "Extraction: No Safari found")],
        [("Firefox Cookies", "Extraction failed: boom")],
        False,
    )

    assert summary.title == "Run All Complete"
    assert summary.text == "Run All completed with some failures."
    assert summary.warning is True
    assert summary.informative_text == "Succeeded: 2 | Skipped: 1 | Failed: 1"
    assert summary.detailed_text == "\n".join([
        "✅ Succeeded (2):",
        "   • Chromium History",
        "   • File List",
        "",
        "⚠️ Skipped (1):",
        "   • Safari History: Extraction: No Safari found",
        "",
        "❌ Failed (1):",
        "   • Firefox Cookies: Extraction failed: boom",
    ])


def test_run_all_all_succeeded_is_unchanged():
    summary = run_all_summary(["File List"], [], [], [], False)

    assert summary.text == "Run All completed successfully."
    assert summary.warning is False
    assert summary.informative_text == "Succeeded: 1 | Skipped: 0 | Failed: 0"
    assert summary.detailed_text == "✅ Succeeded (1):\n   • File List\n"


def test_run_all_lists_partial_runs_in_their_own_group():
    summary = run_all_summary(
        ["Chromium History"], ["File List", "Firefox Cookies"], [], [], False
    )

    assert summary.text == "Run All completed with warnings."
    assert summary.warning is True
    assert summary.informative_text == "Succeeded: 1 | Partial: 2 | Skipped: 0 | Failed: 0"
    assert summary.detailed_text == "\n".join([
        "✅ Succeeded (1):",
        "   • Chromium History",
        "",
        "⚠️ Partial (2):",
        "   • File List",
        "   • Firefox Cookies",
        f"   {PARTIAL_HINT}",
        "",
    ])
    assert "Audit → Statistics" in PARTIAL_HINT


def test_run_all_with_only_partial_runs():
    summary = run_all_summary([], ["File List"], [], [], False)

    assert summary.text == "Run All completed with warnings."
    assert "✅ Succeeded" not in summary.detailed_text
    assert summary.informative_text == "Succeeded: 0 | Partial: 1 | Skipped: 0 | Failed: 0"


def test_run_all_failures_and_cancel_take_precedence_over_partial():
    failed = run_all_summary([], ["File List"], [], [("X", "Extraction failed: e")], False)
    cancelled = run_all_summary([], ["File List"], [], [("X", "e")], True)

    assert failed.text == "Run All completed with some failures."
    assert "⚠️ Partial (1):" in failed.detailed_text
    assert cancelled.text == "Run All was cancelled."
    assert cancelled.warning is True


# ---------------------------------------------------------------------------
# Case-wide run
# ---------------------------------------------------------------------------


def _evidence(evidence_id, label, **lists):
    return {"evidence_id": evidence_id, "label": label, **lists}


def test_case_wide_without_partial_runs_is_unchanged():
    summary = case_wide_summary({
        "succeeded": [_evidence(1, "Laptop", succeeded=["File List"])],
        "failed": [],
        "skipped": [{"evidence_id": 2, "reason": "Evidence not found"}],
    })

    assert summary.title == "Complete"
    assert summary.warning is False
    assert summary.text == (
        "Case-wide processing complete.\n\n"
        "✅ Succeeded: 1 evidence(s)\n"
        "❌ Failed: 0 evidence(s)\n"
        "⏭️ Skipped: 1 evidence(s)"
    )


def test_case_wide_with_failures_is_unchanged():
    summary = case_wide_summary({
        "succeeded": [],
        "partial": [],
        "failed": [_evidence(1, "Laptop", failed=[("X", "e")], partial=[])],
        "skipped": [],
    })

    assert summary.title == "Completed with Errors"
    assert summary.warning is True
    assert summary.text == (
        "Case-wide processing complete.\n\n"
        "✅ Succeeded: 0 evidence(s)\n"
        "❌ Failed: 1 evidence(s)\n"
        "⏭️ Skipped: 0 evidence(s)"
        "\n\nCheck individual evidence logs for details."
    )


def test_case_wide_lists_partial_runs_per_evidence():
    summary = case_wide_summary({
        "succeeded": [_evidence(3, "Phone", succeeded=["File List"])],
        "partial": [_evidence(2, "Laptop", succeeded=[], partial=["File List", "Firefox Cookies"])],
        "failed": [],
        "skipped": [],
    })

    assert summary.title == "Completed with Warnings"
    assert summary.warning is True
    assert summary.text == (
        "Case-wide processing complete.\n\n"
        "✅ Succeeded: 1 evidence(s)\n"
        "⚠️ Partial: 1 evidence(s)\n"
        "❌ Failed: 0 evidence(s)\n"
        "⏭️ Skipped: 0 evidence(s)"
        "\n\nPartial runs:"
        "\n   • Laptop: File List, Firefox Cookies"
        f"\n\n{CASE_WIDE_PARTIAL_HINT}"
    )


def test_case_wide_lists_partial_runs_of_failed_evidences_too():
    summary = case_wide_summary({
        "succeeded": [],
        "partial": [_evidence(4, "Server", partial=["Jump Lists"])],
        "failed": [_evidence(
            2, "Laptop", failed=[("X", "e")], partial=["File List"]
        ), _evidence(9, None, failed=[("Y", "e")], partial=["Chromium Cache"])],
        "skipped": [],
    })

    assert summary.title == "Completed with Errors"
    # Listed by evidence id; an evidence without label is named by its id
    assert (
        "Partial runs:\n"
        "   • Laptop: File List\n"
        "   • Server: Jump Lists\n"
        "   • Evidence 9: Chromium Cache"
    ) in summary.text
    assert summary.text.endswith("Check individual evidence logs for details.")
