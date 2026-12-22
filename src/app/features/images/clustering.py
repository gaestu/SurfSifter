"""Image clustering algorithm using perceptual hashes.

This module provides pHash-based image clustering for the Images tab:
- Greedy clustering algorithm with Hamming distance threshold
- Deterministic ordering for reproducible results

Extracted from case_data.py for separation of algorithmic logic from data access.
"""
from __future__ import annotations

from typing import Any, Dict, List, NamedTuple, Tuple, TYPE_CHECKING

from core.database.helpers.image_names import image_name_sql
from core.database.helpers.image_times import image_time_sql
from core.logging import get_logger
from core.phash import hamming_distance, phash_to_int

LOGGER = get_logger("app.features.images.clustering")

if TYPE_CHECKING:
    from app.data.case_data import CaseDataAccess


class ClusterLoad(NamedTuple):
    """The clusters of an evidence, and how many images were left out of them
    because their perceptual hash is not valid (#192).

    ``not_valid`` is the number of images whose perceptual hash is not
    16 hex digits (``phash_to_int``); they are in no cluster.
    """

    clusters: List[Dict[str, Any]]
    not_valid: int


def _cluster_order(image: Dict[str, Any]) -> Tuple[Any, ...]:
    """
    Sort key of the images for the clustering (#235).

    The value of the perceptual hash first (not its text: upper and lower
    case are one value). Many images share a hash, and the first of them is
    the representative of the cluster, so what follows must not depend on the
    order in which the images were stored: the SHA-256 (unique in an
    evidence), for an image without one the MD5 and the path of the copy. The
    id, which follows the order of storing, decides only between images that
    are equal in all of these.
    """
    return (
        phash_to_int(image["phash"]),
        image["sha256"] or "",
        image["md5"] or "",
        image["rel_path"] or "",
        image["id"],
    )


def cluster_images(
    case_data: "CaseDataAccess",
    evidence_id: int,
    threshold: int = 10,
) -> List[Dict[str, Any]]:
    """The clusters of ``load_clusters``, without the count of hashes that are not valid."""
    return load_clusters(case_data, evidence_id, threshold=threshold).clusters


def load_clusters(
    case_data: "CaseDataAccess",
    evidence_id: int,
    threshold: int = 10,
) -> ClusterLoad:
    """
    Group images into clusters based on perceptual hash similarity.

    Uses a greedy clustering algorithm:
    1. Fetch all images with phash from database
    2. Leave out the images whose hash is not 16 hex digits (#192)
    3. Sort the others by the value of the hash, and those with the same
       value by their content (``_cluster_order``, #235)
    4. For each unassigned image, create a cluster with it as representative
    5. Add all unassigned images within threshold Hamming distance

    Args:
        case_data: CaseDataAccess instance for database queries
        evidence_id: Evidence ID
        threshold: Maximum Hamming distance to include in cluster (default 10)

    Returns:
        A ``ClusterLoad``: the clusters, and the number of images whose
        hash is not valid. Each cluster is a dict with keys:
        - cluster_id: Sequential cluster number (1-indexed)
        - count: Number of images in cluster (the length of ``members``)
        - representative: The image the others were compared with
        - members: The images of the cluster with a hamming_distance field,
          the representative among them once, first, with distance 0
        - has_browser_source: True if any member came from browser cache

    An image with a perceptual hash that is not 16 hex digits
    (``phash_to_int`` returns None) is in no cluster: it is not compared,
    and is counted in ``not_valid``. An image with no hash (NULL or empty)
    is not read here.

    ``discovered_by`` is ``images.first_discovered_by``, the extractor that
    stored the image first and whose copy ``rel_path`` names, as in the Grid
    and the Table (#165); the
    v_image_sources view gives ``has_browser_source`` and ``browser_sources``.
    Extracted to separate module from case_data.py.
    """
    # 1. Fetch all images with phash; display_name is the name shown (#158),
    # ts_utc the time worked out from the finds and ts_kind its kind (#193)
    times = image_time_sql("i")
    sql = f"""
        SELECT i.id, i.rel_path, i.filename, i.md5, i.sha256, i.phash,
               {image_name_sql("i").name} AS display_name,
               i.first_discovered_by AS discovered_by,
               {times.time} AS ts_utc, {times.kind} AS ts_kind, i.notes,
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

    # 2. An image whose hash is not valid is in no cluster (#192); one line for all of them
    fetched = len(images)
    images = [img for img in images if phash_to_int(img['phash']) is not None]
    not_valid = fetched - len(images)
    if not_valid:
        LOGGER.warning(
            "Clusters: %d of %d images have a perceptual hash that is not 16 hex digits; "
            "they are not compared and are in no cluster",
            not_valid, fetched,
        )

    if not images:
        return ClusterLoad([], not_valid)

    # 3. Greedy clustering
    clusters: List[Dict[str, Any]] = []
    images.sort(key=_cluster_order)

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

    return ClusterLoad(clusters, not_valid)


def cluster_counts(load: ClusterLoad) -> Tuple[int, int]:
    """The number of images compared, and the number with a hash that is not valid.

    Each image with a valid perceptual hash is a member of exactly one
    cluster, so the first number is the number of members of all clusters
    (#165). The images whose hash is not valid are in no cluster; the
    second number is ``load.not_valid`` (#192).
    """
    compared = sum(len(cluster.get("members", [])) for cluster in load.clusters)
    return compared, load.not_valid


def cluster_count_line(compared: int, without_phash: int, not_valid: int) -> str:
    """The count line of the Clusters view (#165).

    ``1,234 images compared, 12 without a perceptual hash (not in a
    cluster)``; the images with a hash that is not valid, which are in no
    cluster either (#192), are named between the two only when there are
    some: ``1,230 images compared, 4 with a perceptual hash that is not
    valid (not in a cluster), 12 without a perceptual hash (not in a
    cluster)``.
    """
    text = f"{compared:,} image{'' if compared == 1 else 's'} compared"
    if not_valid:
        text += f", {not_valid:,} with a perceptual hash that is not valid (not in a cluster)"
    return text + f", {without_phash:,} without a perceptual hash (not in a cluster)"
