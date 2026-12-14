"""
The image of an evidence in the case database: Relink Image (#41).

An evidence names its image by the path it had when it was added
(``evidences.source_path``). ``relink_evidence_source`` points it at the
image in its new place, after ``core.ewf_identity.check_relink`` has shown
that the selected image is the image of the evidence. The old path stays in
the case audit log and the evidence log; nothing else of the case names it
(manifests and ``process_log`` rows keep the path they recorded).
"""
from __future__ import annotations

import sqlite3

__all__ = ["EvidenceSourceChanged", "relink_evidence_source"]


class EvidenceSourceChanged(RuntimeError):
    """The evidence is gone, or its path is no longer the one that was checked."""


def relink_evidence_source(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    old_source_path: str,
    new_source_path: str,
    ewf_info_json: str,
) -> None:
    """
    Store the new path and the image record of an evidence.

    The row is changed only while it still has ``old_source_path``: a second
    window on the case that relinked or removed the evidence in the meantime
    is not overwritten. The size of the first segment file is not changed:
    the check compared it, so it is the same.

    Args:
        conn: Connection to the case database
        evidence_id: Id of the evidence
        old_source_path: The path that was checked as the current one
        new_source_path: Path of the selected image (its first segment)
        ewf_info_json: The record of the selected image with its computed
            hashes (``core.ewf_identity.identity_json``)

    Raises:
        EvidenceSourceChanged: No row has this id and this old path; nothing
            was written.
    """
    own_transaction = not conn.in_transaction
    if own_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        cursor = conn.execute(
            "UPDATE evidences SET source_path = ?, ewf_info_json = ? WHERE id = ? AND source_path = ?",
            (new_source_path, ewf_info_json, int(evidence_id), old_source_path),
        )
        if cursor.rowcount != 1:
            raise EvidenceSourceChanged(
                f"Evidence id={int(evidence_id)} no longer has the image path that was checked "
                "(it was relinked or removed in the meantime). Nothing was changed."
            )
        if own_transaction:
            conn.commit()
    except BaseException:
        if own_transaction:
            conn.rollback()
        raise
