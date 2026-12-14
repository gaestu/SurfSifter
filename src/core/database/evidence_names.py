"""
Names of the evidences of a case (issue #157).

The name of an evidence (its label) gives the folder of the evidence in the
case, ``evidences/<slug>/``, and the database in it,
``evidence_<slug>.sqlite`` (``slugify_label``). Two evidences whose names
give the same slug would share that folder and that database: the output of
two evidences would be mixed, and removing one would delete the folder of
both. Names are therefore compared by their slug, not by their text
(``PC_A`` and ``pc-a`` give one slug).

- ``evidence_with_same_slug`` is the one comparison: the form for a folder,
  adding an image and ``insert_evidence`` use it.
- ``free_evidence_label`` proposes a name that is free: ``suspect_2``,
  ``suspect_3``.
- ``insert_evidence`` writes the row of a new evidence and refuses a name
  whose slug the case has, whoever calls it.

Rows that a case already has are not checked: a case from an earlier version
with two rows of one slug opens and works as before.
"""
from __future__ import annotations

import sqlite3
from typing import Iterable, Optional

from .manager import slugify_label

__all__ = [
    "EvidenceNameTaken",
    "evidence_label_slug",
    "evidence_with_same_slug",
    "free_evidence_label",
    "insert_evidence",
]


class EvidenceNameTaken(ValueError):
    """The case has an evidence whose name gives the same slug."""

    def __init__(self, label: str, existing_label: str) -> None:
        self.label = label
        self.existing_label = existing_label
        super().__init__(
            f"The case already has an evidence named '{existing_label}'. "
            f"The name '{label}' would use the same evidence folder. "
            "Give this evidence another name."
        )


def evidence_label_slug(label: Optional[str]) -> Optional[str]:
    """The slug of an evidence name, or None if the name gives none."""
    try:
        return slugify_label(label, 0)
    except ValueError:
        return None


def evidence_with_same_slug(label: Optional[str], existing_labels: Iterable[Optional[str]]) -> Optional[str]:
    """
    The name of the case that gives the same slug as ``label``, or None.

    Args:
        label: The name to check
        existing_labels: The names of the evidences of the case

    Returns:
        The first existing name with the same slug. None when there is none,
        and when ``label`` gives no slug at all (it cannot name a folder,
        so it cannot share one).
    """
    slug = evidence_label_slug(label)
    if slug is None:
        return None
    for existing in existing_labels:
        if existing and evidence_label_slug(existing) == slug:
            return existing
    return None


def free_evidence_label(
    label: str,
    existing_labels: Iterable[Optional[str]],
    *,
    max_length: Optional[int] = None,
) -> str:
    """
    A name based on ``label`` whose slug no evidence of the case has.

    ``label`` itself if it is free, else ``label_2``, ``label_3`` and so on:
    the first one that is free by its slug.

    Args:
        label: The name the evidence would get
        existing_labels: The names of the evidences of the case
        max_length: The longest name allowed; ``label`` is cut so that the
            number fits
    """
    base = (label or "").strip()
    taken = {evidence_label_slug(existing) for existing in existing_labels if existing}
    taken.discard(None)
    if base and evidence_label_slug(base) not in taken:
        return base
    number = 2
    while True:
        suffix = f"_{number}"
        stem = base if max_length is None else base[: max(0, max_length - len(suffix))]
        candidate = f"{stem.rstrip()}{suffix}"
        if evidence_label_slug(candidate) not in taken:
            return candidate
        number += 1


def insert_evidence(
    conn: sqlite3.Connection,
    *,
    case_id: int,
    label: str,
    source_path: str,
    size: Optional[int],
    added_at_utc: str,
    partition_index: Optional[int] = None,
    partition_info: Optional[str] = None,
    ewf_info_json: Optional[str] = None,
) -> int:
    """
    Write the row of a new evidence to the case database.

    The name is compared with the names of all evidences in the case
    database, by slug, in the same transaction as the write (another
    window on the same case cannot add the same name in between). The
    name is stored as it is given.

    Args:
        conn: Connection to the case database
        case_id: Id of the case
        label: Name of the evidence
        source_path: The image file or the folder
        size: Size of the image file; None for a folder
        added_at_utc: ISO 8601 UTC time (set by the caller)
        partition_index: Partition the evidence is limited to
        partition_info: Partitions of the image as JSON
        ewf_info_json: Identity record of an EWF image
            (``core.ewf_identity``); None for a folder or when it could
            not be read

    Returns:
        The id of the new evidence.

    Raises:
        EvidenceNameTaken: The case has an evidence whose name gives the
            same slug; nothing is written.
        ValueError: The name gives no slug (no letter or digit); nothing is
            written.
    """
    if evidence_label_slug(label) is None:
        raise ValueError(
            f"The evidence name '{label}' has no letter or digit (a-z, 0-9), "
            "so it cannot name the folder of the evidence."
        )
    own_transaction = not conn.in_transaction
    if own_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        labels = [row[0] for row in conn.execute("SELECT label FROM evidences")]
        existing = evidence_with_same_slug(label, labels)
        if existing is not None:
            raise EvidenceNameTaken(label, existing)
        cursor = conn.execute(
            """
            INSERT INTO evidences(case_id, label, source_path, size, added_at_utc, read_only,
                                  partition_index, partition_info, ewf_info_json)
            VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?)
            """,
            (case_id, label, source_path, size, added_at_utc, partition_index, partition_info,
             ewf_info_json),
        )
        if own_transaction:
            conn.commit()
    except BaseException:
        if own_transaction:
            conn.rollback()
        raise
    return int(cursor.lastrowid)
