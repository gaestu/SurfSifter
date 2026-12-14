"""
Text of the summaries shown after a batch run (issue #107).

**Run All** (Extraction tab) and the case-wide run end with a message box
that groups the extractors (Run All) or the evidences (case-wide run). An
extractor whose last run ended ``partial`` (its ``manifest.json`` says so,
for example because a file could not be copied or a partition could not be
read) has its own group: it is not listed as succeeded. An extractor whose
extraction or ingestion was cancelled while it ran, or whose extraction was
cancelled before it started, has a group of its own too: it is not listed
as failed or skipped (#177).

Without partial runs the text is the same as before the Partial group was
added. The functions build text only; the callers show it.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Sequence, Tuple

# Shown with every list of partial runs
PARTIAL_HINT = (
    "A partial run did not extract everything it found. The run log says "
    "what is missing; Audit → Statistics shows the run as PARTIAL."
)

CASE_WIDE_PARTIAL_HINT = (
    "A partial run did not extract everything it found. The evidence log says "
    "what is missing; Audit → Statistics shows the run as PARTIAL."
)


@dataclass(frozen=True)
class BatchSummary:
    """What a summary message box shows."""

    title: str
    text: str
    informative_text: str = ""
    detailed_text: str = ""
    warning: bool = False


def run_all_summary(
    succeeded: Sequence[str],
    partial: Sequence[str],
    skipped: Sequence[Tuple[str, str]],
    failed: Sequence[Tuple[str, str]],
    cancelled: bool,
    cancelled_extractors: Sequence[Tuple[str, str]] = (),
) -> BatchSummary:
    """
    Summary of one **Run All** batch.

    Args:
        succeeded: display names of extractors that ended without problems
        partial: display names of extractors whose run ended ``partial``
        skipped: (display name, reason) of skipped extractors
        failed: (display name, reason) of failed extractors
        cancelled: whether the batch was cancelled
        cancelled_extractors: (display name, reason) of extractors that were
            cancelled while they ran or before they started; they have their
            own group (#177)
    """
    if cancelled:
        text, warning = "Run All was cancelled.", True
    elif failed:
        text, warning = "Run All completed with some failures.", True
    elif partial:
        text, warning = "Run All completed with warnings.", True
    else:
        text, warning = "Run All completed successfully.", False

    details: List[str] = []

    if succeeded:
        details.append(f"✅ Succeeded ({len(succeeded)}):")
        for name in succeeded:
            details.append(f"   • {name}")
        details.append("")

    if partial:
        details.append(f"⚠️ Partial ({len(partial)}):")
        for name in partial:
            details.append(f"   • {name}")
        details.append(f"   {PARTIAL_HINT}")
        details.append("")

    if skipped:
        details.append(f"⚠️ Skipped ({len(skipped)}):")
        for name, reason in skipped:
            details.append(f"   • {name}: {reason}")
        details.append("")

    if failed:
        details.append(f"❌ Failed ({len(failed)}):")
        for name, reason in failed:
            details.append(f"   • {name}: {reason}")

    if cancelled_extractors:
        if details and details[-1] != "":
            details.append("")
        details.append(f"⏹️ Cancelled ({len(cancelled_extractors)}):")
        for name, reason in cancelled_extractors:
            details.append(f"   • {name}: {reason}")

    counts = [f"Succeeded: {len(succeeded)}"]
    if partial:
        counts.append(f"Partial: {len(partial)}")
    counts.append(f"Skipped: {len(skipped)}")
    counts.append(f"Failed: {len(failed)}")
    if cancelled_extractors:
        counts.append(f"Cancelled: {len(cancelled_extractors)}")

    return BatchSummary(
        title="Run All Complete",
        text=text,
        informative_text=" | ".join(counts),
        detailed_text="\n".join(details),
        warning=warning,
    )


def _evidences_with_partial_runs(entries: Iterable[Dict[str, Any]]) -> List[Tuple[str, List[str]]]:
    """(label, partial extractor names) of each evidence with partial runs, by evidence id."""
    found = []
    for entry in entries:
        names = [str(name) for name in entry.get("partial") or []]
        if not names:
            continue
        evidence_id = entry.get("evidence_id")
        label = entry.get("label") or f"Evidence {evidence_id}"
        sort_key = evidence_id if isinstance(evidence_id, int) else 0
        found.append((sort_key, str(label), names))
    found.sort(key=lambda item: item[0])
    return [(label, names) for _, label, names in found]


def _cancelled_extractors(entries: Iterable[Dict[str, Any]]) -> List[Tuple[str, str, str]]:
    """(label, display name, reason) of each cancelled extractor, by evidence id."""
    found = []
    for entry in entries:
        evidence_id = entry.get("evidence_id")
        label = str(entry.get("label") or f"Evidence {evidence_id}")
        sort_key = evidence_id if isinstance(evidence_id, int) else 0
        for name, reason in entry.get("cancelled") or []:
            found.append((sort_key, label, str(name), str(reason)))
    found.sort(key=lambda item: item[0])
    return [(label, name, reason) for _, label, name, reason in found]


def case_wide_summary(results: Dict[str, Any]) -> BatchSummary:
    """
    Summary of a case-wide run.

    ``results`` is what ``CaseWideExtractAndIngestWorker`` reports: lists of
    evidence entries under ``succeeded``, ``partial``, ``failed``,
    ``skipped`` and ``cancelled``. An entry under ``partial``, ``failed`` or
    ``cancelled`` names its partial extractors under ``partial``; they are
    listed per evidence. An entry under ``cancelled`` also names, under
    ``cancelled``, the extractors that were cancelled while they ran or
    before they started; they are listed per evidence too (#177).
    ``run_cancelled`` says that the run was cancelled.
    """
    succeeded = len(results.get("succeeded", []))
    partial = len(results.get("partial", []))
    failed = len(results.get("failed", []))
    skipped = len(results.get("skipped", []))
    cancelled_entries = list(results.get("cancelled", []))
    run_cancelled = bool(results.get("run_cancelled")) or bool(cancelled_entries)
    with_partial_runs = _evidences_with_partial_runs(
        list(results.get("failed", [])) + list(results.get("partial", [])) + cancelled_entries
    )

    if run_cancelled:
        msg = "Case-wide processing was cancelled.\n\n"
    else:
        msg = "Case-wide processing complete.\n\n"
    msg += f"✅ Succeeded: {succeeded} evidence(s)\n"
    if partial:
        msg += f"⚠️ Partial: {partial} evidence(s)\n"
    msg += f"❌ Failed: {failed} evidence(s)\n"
    msg += f"⏭️ Skipped: {skipped} evidence(s)"
    if cancelled_entries:
        msg += f"\n⏹️ Cancelled: {len(cancelled_entries)} evidence(s)"

    cancelled_extractors = _cancelled_extractors(cancelled_entries)
    if cancelled_extractors:
        msg += "\n\nCancelled extractors:"
        for label, name, reason in cancelled_extractors:
            msg += f"\n   • {label}: {name} ({reason})"

    if with_partial_runs:
        msg += "\n\nPartial runs:"
        for label, names in with_partial_runs:
            msg += f"\n   • {label}: {', '.join(names)}"
        msg += f"\n\n{CASE_WIDE_PARTIAL_HINT}"

    if run_cancelled:
        if failed > 0:
            msg += "\n\nCheck individual evidence logs for details."
        return BatchSummary(title="Cancelled", text=msg, warning=True)
    if failed > 0:
        msg += "\n\nCheck individual evidence logs for details."
        return BatchSummary(title="Completed with Errors", text=msg, warning=True)
    if with_partial_runs:
        return BatchSummary(title="Completed with Warnings", text=msg, warning=True)
    return BatchSummary(title="Complete", text=msg, warning=False)
