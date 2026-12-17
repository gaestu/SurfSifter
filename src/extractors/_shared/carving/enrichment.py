"""
Image Carving Enrichment Helpers

Shared enrichment logic for image carving extractors.
Supports order-independent enrichment via image_discoveries table.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Dict, Optional, Tuple

from core.database import insert_image_with_discovery


def ingest_with_enrichment(
    conn: sqlite3.Connection,
    evidence_id: int,
    image_data: Dict[str, Any],
    discovered_by: str,
    run_id: str,
    extractor_version: Optional[str] = None,
    carved_offset_bytes: Optional[int] = None,
    carved_tool_output: Optional[str] = None,
) -> Tuple[int, bool]:
    """
    Insert or enrich image with carving discovery.

    Uses the centralized insert_image_with_discovery() function to:
    1. Check if image SHA256 exists
    2. If new: insert image + discovery record
    3. If exists: add discovery record only (enrichment)

    Args:
        conn: Database connection
        evidence_id: Evidence ID
        image_data: Image record dict (must include sha256)
        discovered_by: Extractor name (e.g., "swiftbeaver")
        run_id: Extraction run identifier
        extractor_version: Optional extractor version string
        carved_offset_bytes: Byte offset in evidence
        carved_tool_output: Path in carver output directory

    Returns:
        (image_id, was_new) - was_new=False means enriched existing record
    """
    discovery_data = {
        "discovered_by": discovered_by,
        "run_id": run_id,
        "extractor_version": extractor_version,
        "carved_offset_bytes": carved_offset_bytes,
        "carved_tool_output": carved_tool_output,
    }
    return insert_image_with_discovery(conn, evidence_id, image_data, discovery_data)
