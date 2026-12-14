"""Image clustering algorithm using perceptual hashes.

This module provides pHash-based image clustering for the Images tab:
- Greedy clustering algorithm with Hamming distance threshold
- Deterministic ordering for reproducible results

Extracted from case_data.py for separation of algorithmic logic from data access.
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple, TYPE_CHECKING

from core.database.helpers.image_names import image_name_sql
from core.logging import get_logger
from core.phash import hamming_distance, phash_to_int

LOGGER = get_logger("app.features.images.clustering")

if TYPE_CHECKING:
    from app.data.case_data import CaseDataAccess


def cluster_images(
    case_data: "CaseDataAccess",
    evidence_id: int,
    threshold: int = 10,
) -> List[Dict[str, Any]]:
    """
    Group images into clusters based on perceptual hash similarity.

    Uses a greedy clustering algorithm:
    1. Fetch all images with phash from database
    2. Sort by phash for deterministic order
    3. For each unassigned image, create a cluster with it as representative
    4. Add all unassigned images within threshold Hamming distance

    Args:
        case_data: CaseDataAccess instance for database queries
        evidence_id: Evidence ID
        threshold: Maximum Hamming distance to include in cluster (default 10)

    Returns:
        List of cluster dicts with keys:
        - cluster_id: Sequential cluster number (1-indexed)
        - count: Number of images in cluster
        - representative: The first image in the cluster
        - members: List of all images with hamming_distance field
        - has_browser_source: True if any member came from browser cache

    ``discovered_by`` is ``images.first_discovered_by``, the extractor that
    stored the image first and whose copy ``rel_path`` names, as in the Grid
    and the Table (#165); the
    v_image_sources view gives ``has_browser_source`` and ``browser_sources``.
    Extracted to separate module from case_data.py.
    """
    # 1. Fetch all images with phash; display_name is the name shown (#158)
    sql = f"""
        SELECT i.id, i.rel_path, i.filename, i.md5, i.sha256, i.phash,
               {image_name_sql("i").name} AS display_name,
               i.first_discovered_by AS discovered_by, i.ts_utc, i.notes,
               COALESCE(v.has_browser_source, 0) AS has_browser_source,
               v.browser_sources
        FROM images i
        LEFT JOIN v_image_sources v ON v.image_id = i.id
        WHERE i.evidence_id = ? AND i.phash IS NOT NULL AND i.phash != ''
    """
    with case_data._use_evidence_conn(evidence_id):
        with case_data._connect() as conn:
            cursor = conn.execute(sql, (evidence_id,))
            images = [dict(row) for row in cursor.fetchall()]

    if not images:
        return []

    # One line for all of them: hamming_distance() writes none per pair
    not_valid = sum(1 for img in images if phash_to_int(img['phash']) is None)
    if not_valid:
        LOGGER.warning(
            "Clusters: %d of %d images have a perceptual hash that is not 16 hex digits",
            not_valid, len(images),
        )

    # 2. Greedy clustering
    clusters: List[Dict[str, Any]] = []
    # Sort by phash to have deterministic order
    images.sort(key=lambda x: x['phash'])

    assigned_ids = set()

    for img in images:
        if img['id'] in assigned_ids:
            continue

        # Start new cluster with this image as representative
        cluster = {
            "cluster_id": len(clusters) + 1,
            "representative": img,
            "members": [],
            "count": 0
        }

        # Add representative to members (distance 0)
        img_with_dist = img.copy()
        img_with_dist['hamming_distance'] = 0
        cluster['members'].append(img_with_dist)
        assigned_ids.add(img['id'])

        # Find other members
        rep_phash = img['phash']

        for candidate in images:
            if candidate['id'] in assigned_ids:
                continue

            dist = hamming_distance(rep_phash, candidate['phash'])
            if dist <= threshold:
                cand_with_dist = candidate.copy()
                cand_with_dist['hamming_distance'] = dist
                cluster['members'].append(cand_with_dist)
                assigned_ids.add(candidate['id'])

        cluster['count'] = len(cluster['members'])
        cluster['has_browser_source'] = any(
            member.get("has_browser_source") for member in cluster["members"]
        )
        clusters.append(cluster)

    # Sort clusters by size (descending)
    clusters.sort(key=lambda c: c['count'], reverse=True)

    return clusters


def cluster_counts(clusters: List[Dict[str, Any]]) -> Tuple[int, int]:
    """The number of images in the clusters, and how many of them have a hash that is not valid.

    Each image with a perceptual hash is a member of one cluster, so the
    first number is the number of images that were compared (#165). A hash
    that is not 16 hex digits is counted as not valid.
    """
    members = [member for cluster in clusters for member in cluster.get("members", [])]
    not_valid = sum(1 for member in members if phash_to_int(member.get("phash")) is None)
    return len(members), not_valid


def cluster_count_line(compared: int, without_phash: int, not_valid: int) -> str:
    """The count line of the Clusters view (#165).

    ``1,234 images compared, 12 without a perceptual hash (not in a
    cluster)``; the number of hashes that are not valid is added only when
    there are some.
    """
    text = f"{compared:,} image{'' if compared == 1 else 's'} compared"
    if not_valid:
        text += f" ({not_valid:,} of them with a perceptual hash that is not valid)"
    return text + f", {without_phash:,} without a perceptual hash (not in a cluster)"
