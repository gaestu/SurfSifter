"""
Text of the summaries shown after a batch run (issue #107).

**Run All** (Extraction tab) and the case-wide run end with a message box
that groups the extractors (Run All) or the evidences (case-wide run). An
extractor whose last run ended ``partial`` (its ``manifest.json`` says so,
for example because a file could not be copied or a partition could not be
read) has its own group: it is not listed as succeeded.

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
) -> BatchSummary:
    """
    Summary of one **Run All** batch.

    Args:
        succeeded: display names of extractors that ended without problems
        partial: display names of extractors whose run ended ``partial``
        skipped: (display name, reason) of skipped extractors
        failed: (display name, reason) of failed extractors
        cancelled: whether the batch was cancelled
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

    counts = [f"Succeeded: {len(succeeded)}"]
    if partial:
        counts.append(f"Partial: {len(partial)}")
    counts.append(f"Skipped: {len(skipped)}")
    counts.append(f"Failed: {len(failed)}")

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


def case_wide_summary(results: Dict[str, Any]) -> BatchSummary:
    """
    Summary of a case-wide run.

    ``results`` is what ``CaseWideExtractAndIngestWorker`` reports: lists of
    evidence entries under ``succeeded``, ``partial``, ``failed`` and
    ``skipped``. An entry under ``partial`` or ``failed`` names its partial
    extractors under ``partial``; they are listed per evidence.
    """
    succeeded = len(results.get("succeeded", []))
    partial = len(results.get("partial", []))
    failed = len(results.get("failed", []))
    skipped = len(results.get("skipped", []))
    with_partial_runs = _evidences_with_partial_runs(
        list(results.get("failed", [])) + list(results.get("partial", []))
    )

    msg = "Case-wide processing complete.\n\n"
    msg += f"✅ Succeeded: {succeeded} evidence(s)\n"
    if partial:
        msg += f"⚠️ Partial: {partial} evidence(s)\n"
    msg += f"❌ Failed: {failed} evidence(s)\n"
    msg += f"⏭️ Skipped: {skipped} evidence(s)"

    if with_partial_runs:
        msg += "\n\nPartial runs:"
        for label, names in with_partial_runs:
            msg += f"\n   • {label}: {', '.join(names)}"
        msg += f"\n\n{CASE_WIDE_PARTIAL_HINT}"

    if failed > 0:
        msg += "\n\nCheck individual evidence logs for details."
        return BatchSummary(title="Completed with Errors", text=msg, warning=True)
    if with_partial_runs:
        return BatchSummary(title="Completed with Warnings", text=msg, warning=True)
    return BatchSummary(title="Complete", text=msg, warning=False)
