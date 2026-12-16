"""Image query operations for UI layer.

This module provides image-specific queries for the UI:
- Paginated image listing with filtering (tag, source, extension, hash, size)
- Image source and extension dropdown data with caching
- Single image lookup and batch lookup by IDs
- Path resolution for image files across extractor outputs
- Similar image search via perceptual hash (pHash)
- Hash match listing for evidence/images

Extracted from case_data.py for modular repository pattern.
Added find_similar_images and list_hash_matches from case_data.py.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from core.database.helpers.image_names import ImageNameSql, image_name_sql
from core.database.helpers.image_times import ImageTimeSql, image_time_sql
from core.database.helpers.images import count_images_without_phash
from core.database.helpers.sql_utils import LIKE_ESCAPE_CHAR, escape_like
from core.image_paths import resolve_case_image_path, safe_relative_artifact_path
from core.logging import get_logger
from core.phash import SimilarSearch, phash_matches_counted, phash_to_int

from ._base import BaseDataAccess

# Below the "surfsifter" logger, so its lines reach processing.log
logger = get_logger("app.data.images")

# Image ids per query when the full rows of the Find Similar matches are read
# (below the 999-variable limit of older SQLite builds)
_SIMILAR_ROWS_CHUNK = 500

# Issue #74: an image is tagged if it has an association to an existing tag
# of its evidence (the definition of get_artifact_tags_str). CROSS JOIN keeps
# the per-image association seek first, as in the URLs tab (issue #72).
_IMAGE_HAS_TAG_SUBQUERY = """
    SELECT 1 FROM tag_associations ta
    CROSS JOIN tags t ON ta.tag_id = t.id
    WHERE ta.artifact_type = 'image'
    AND ta.artifact_id = i.id
    AND ta.evidence_id = i.evidence_id
    AND t.evidence_id = i.evidence_id
"""


# Name shown, first path on the file system and number of paths of image
# ``i`` (issue #158). An evidence database opened by the application always
# has image_discoveries with partition_index.
_NAMES: ImageNameSql = image_name_sql("i")

# Time of image ``i`` and its kind, worked out from all its finds (issue
# #193); ``images.ts_utc`` is no longer read. A row carries the time as
# ``ts_utc`` and its kind as ``ts_kind``.
_TIMES: ImageTimeSql = image_time_sql("i")

# Sort key of the time: an image without a time sorts as the oldest
_TIME_SORT_KEY = f"COALESCE({_TIMES.sort_key}, -1)"

# Orders of iter_images (the sorts of the Table): the sort key of image ``i``
# and whether it is text, sorted with the letter case of A-Z ignored first.
# The image id breaks ties.
IMAGE_ORDERS = ("name", "size", "sources", "path", "timestamp", "md5")
_ORDER_KEYS: Dict[str, Tuple[str, bool]] = {
    "name": (_NAMES.name, True),
    "size": ("COALESCE(i.size_bytes, 0)", False),
    "sources": (
        "(SELECT COUNT(DISTINCT d.discovered_by) FROM image_discoveries d "
        "WHERE d.evidence_id = i.evidence_id AND d.image_id = i.id)",
        False,
    ),
    "path": (f"COALESCE({_NAMES.first_path}, '')", True),
    "timestamp": (_TIME_SORT_KEY, False),
    "md5": ("COALESCE(i.md5, '')", False),
}


def _sort_key_and_order(order_by: Optional[str], descending: bool) -> Tuple[str, str]:
    """The sort key of image ``i`` and the ORDER BY terms on ``k.sort_key`` and ``k.id``.

    Without ``order_by``: newest timestamp first.
    """
    if order_by is None:
        return _TIME_SORT_KEY, "k.sort_key DESC, k.id"
    if order_by not in _ORDER_KEYS:
        raise ValueError(f"Unknown image order: {order_by!r}")
    key, is_text = _ORDER_KEYS[order_by]
    direction = "DESC" if descending else "ASC"
    terms = [f"k.sort_key {direction}", "k.id"]
    if is_text:
        terms.insert(0, f"k.sort_key COLLATE NOCASE {direction}")
    return key, ", ".join(terms)


def _discovery_like_subquery(column: str) -> str:
    """Subquery: some discovery of image ``i`` has ``column`` matching a literal LIKE.

    A NULL ``column`` never matches, so EXISTS / NOT EXISTS of it are exact
    complements (issue #74).
    """
    return f"""
        SELECT 1 FROM image_discoveries d
        WHERE d.evidence_id = i.evidence_id
        AND d.image_id = i.id
        AND d.{column} LIKE ? ESCAPE '{LIKE_ESCAPE_CHAR}'
    """


class ImageQueryMixin(BaseDataAccess):
    """Mixin providing image query operations for UI views.

    Features:
    - Paginated image listing with 7+ filters
    - Image source/extension/hash dropdown data with caching
    - Single and batch image lookup
    - Path resolution with extractor mapping
    - Similar image search via perceptual hash (every hash compared, #137)
    - Hash match listing for evidence/images

    All methods operate on the evidence database.

    Database tables: images, image_discoveries, hash_matches, v_image_sources (view)

    Extracted from CaseDataAccess for modular architecture.
    Added find_similar_images and list_hash_matches from case_data.py.
    """

    # -------------------------------------------------------------------------
    # Image Queries (Evidence DB)
    # -------------------------------------------------------------------------

    def get_images_by_tag(self, evidence_id: int, tag: str) -> List[Dict[str, Any]]:
        """
        Get all images associated with a specific tag.

        Args:
            evidence_id: Evidence ID
            tag: Tag name to filter by

        Returns:
            List of image dictionaries
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        # Updated to use unified tagging system
        # Alias first_discovered_by AS discovered_by for UI/report compat
        sql = f"""
            SELECT i.id, i.rel_path, i.filename, i.md5, i.sha256, i.phash,
                   i.first_discovered_by AS discovered_by,
                   {_TIMES.time} AS ts_utc, {_TIMES.kind} AS ts_kind, i.notes
            FROM images i
            JOIN tag_associations ta ON i.id = ta.artifact_id
            JOIN tags t ON ta.tag_id = t.id
            WHERE i.evidence_id = ?
              AND ta.artifact_type = 'image'
              AND t.name_normalized = ?
            ORDER BY {_TIME_SORT_KEY} DESC, i.id
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, (evidence_id, tag.lower()))
                return [dict(row) for row in cursor.fetchall()]

    def list_images_by_ids(self, evidence_id: int, image_ids: Sequence[int]) -> List[Dict[str, Any]]:
        """
        Get images by a list of IDs, preserving order.

        Alias first_discovered_by AS discovered_by, join v_image_sources for browser badge.

        Args:
            evidence_id: Evidence ID
            image_ids: Sequence of image IDs to retrieve

        Returns:
            List of image dictionaries in the same order as image_ids
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        ids = [int(image_id) for image_id in image_ids if image_id is not None]
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        sql = f"""
            SELECT i.id, i.evidence_id, i.rel_path, i.filename, i.md5, i.sha256, i.phash,
                   i.first_discovered_by AS discovered_by,
                   {_TIMES.time} AS ts_utc, {_TIMES.kind} AS ts_kind, i.notes,
                   i.exif_json,
                   COALESCE(vis.has_browser_source, 0) AS has_browser_source,
                   vis.browser_sources,
                   GROUP_CONCAT(t.name, ', ') as tags
            FROM images i
            LEFT JOIN v_image_sources vis ON vis.evidence_id = i.evidence_id AND vis.image_id = i.id
            LEFT JOIN tag_associations ta ON ta.artifact_type = 'image' AND ta.artifact_id = i.id
            LEFT JOIN tags t ON ta.tag_id = t.id
            WHERE i.id IN ({placeholders})
            GROUP BY i.id
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, ids)
                rows = [dict(row) for row in cursor.fetchall()]
        rows_by_id = {row["id"]: row for row in rows}
        ordered: List[Dict[str, Any]] = []
        for image_id in ids:
            row = rows_by_id.get(image_id)
            if row:
                ordered.append(row)
        return ordered

    def iter_images(
        self,
        evidence_id: int,
        *,
        tag_like: str = "%",
        discovered_by: Optional[Iterable[str]] = None,
        extension: Optional[str] = None,
        hash_match: Optional[str] = None,
        url_text: Optional[str] = None,
        cache_key_text: Optional[str] = None,
        url_excludes: Optional[str] = None,
        cache_key_excludes: Optional[str] = None,
        untagged: bool = False,
        min_size_bytes: Optional[int] = None,
        max_size_bytes: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
        order_by: Optional[str] = None,
        descending: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Iterate images with optional filtering.

        Every row has ``filename`` (the name of the copy in the case folder),
        ``display_name`` (the name shown, worked out from the finds by
        ``core.database.helpers.image_names``), ``fs_path`` (the first path
        on the file system, by partition and path) and ``fs_path_count``
        (the number of paths on the file system, issue #158), ``ts_utc``
        (the time of the picture, worked out from the finds by
        ``core.database.helpers.image_times``) and ``ts_kind`` (its kind,
        issue #193).

        Updated to use unified tagging system.
        Added size filtering (min_size_bytes, max_size_bytes).
        Added extension filtering and hash_match filtering.

        Args:
            evidence_id: Evidence ID
            tag_like: Tag name filter (SQL LIKE pattern)
            discovered_by: List of source filters
            extension: File extension filter (e.g., 'jpg', 'gif', 'bmp')
            hash_match: Hash list name filter (only show images matching this list)
            url_text: Literal substring some discovery's cache_url must contain
                (ASCII case-insensitive; ``%``, ``_`` and ``\\`` are literal)
            cache_key_text: Literal substring some discovery's cache_key must
                contain, matched like ``url_text``
            url_excludes: Literal substring no discovery's cache_url may contain,
                matched like ``url_text``. Images without a URL are kept, so
                ``url_text=X`` and ``url_excludes=X`` are exact complements.
            cache_key_excludes: Literal substring no discovery's cache_key may
                contain, matched like ``url_text``; images without a cache key
                are kept.
            untagged: Only images without a tag, i.e. without an association to
                an existing tag of this evidence (as ``get_artifact_tags_str``).
                The tab never combines it with ``tag_like``; together they
                only match images whose matching tag or association belongs
                to another evidence (``tag_like`` has no evidence check).
            min_size_bytes: Minimum file size filter (Phase 3)
            max_size_bytes: Maximum file size filter (Phase 3)
            limit: Page size
            offset: Page offset
            order_by: One of ``IMAGE_ORDERS``, sorted over all matching
                images; None: newest timestamp first. The image id breaks
                ties, so the pages do not overlap.
            descending: Reverse the order of ``order_by``
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []
        sort_key, order_sql = _sort_key_and_order(order_by, descending)

        params: List[Any] = [evidence_id]
        where = ["i.evidence_id = ?"]

        # Filter by tags using new tag_associations table
        if tag_like and tag_like != "%":
            where.append("""
                EXISTS (
                    SELECT 1 FROM tag_associations ta
                    JOIN tags t ON ta.tag_id = t.id
                    WHERE ta.artifact_type = 'image'
                    AND ta.artifact_id = i.id
                    AND t.name LIKE ?
                )
            """)
            params.append(tag_like)
        if untagged:
            where.append(f"NOT EXISTS ({_IMAGE_HAS_TAG_SUBQUERY})")

        # Filter by discovered_by via image_discoveries table
        if discovered_by:
            placeholders = ",".join("?" for _ in discovered_by)
            where.append(f"""
                EXISTS (
                    SELECT 1 FROM image_discoveries d
                    WHERE d.evidence_id = i.evidence_id
                    AND d.image_id = i.id
                    AND d.discovered_by IN ({placeholders})
                )
            """)
            params.extend(discovered_by)

        # Extension filter
        if extension:
            where.append("LOWER(i.filename) LIKE ?")
            params.append(f"%.{extension.lower()}")

        # Hash match filter
        # Handle __any__ to match images with any hash list match
        if hash_match == "__any__":
            where.append("""
                EXISTS (
                    SELECT 1 FROM hash_matches hm
                    WHERE hm.image_id = i.id
                    AND hm.evidence_id = i.evidence_id
                )
            """)
        elif hash_match:
            where.append("""
                EXISTS (
                    SELECT 1 FROM hash_matches hm
                    WHERE hm.image_id = i.id
                    AND hm.evidence_id = i.evidence_id
                    AND hm.list_name = ?
                )
            """)
            params.append(hash_match)

        # Phase 3: Size filtering
        # Only filter if size_bytes is not NULL (backward compatible with older data)
        if min_size_bytes is not None:
            where.append("(i.size_bytes IS NULL OR i.size_bytes >= ?)")
            params.append(min_size_bytes)
        if max_size_bytes is not None:
            where.append("(i.size_bytes IS NULL OR i.size_bytes <= ?)")
            params.append(max_size_bytes)

        # URL / Cache Key text filters on image_discoveries: literal substrings,
        # ASCII case-insensitive (issue #74). Include: some discovery matches;
        # exclude: none does.
        for column, text, negate in (
            ("cache_url", url_text, False),
            ("cache_key", cache_key_text, False),
            ("cache_url", url_excludes, True),
            ("cache_key", cache_key_excludes, True),
        ):
            if text:
                exists = f"EXISTS ({_discovery_like_subquery(column)})"
                where.append(f"NOT {exists}" if negate else exists)
                params.append(f"%{escape_like(text)}%")

        # Removed GROUP_CONCAT - tags loaded on-demand via get_artifact_tags_str()
        # Alias first_discovered_by AS discovered_by, join v_image_sources for browser badge
        # The page is chosen first, with the sort key computed once per image
        # ("LIMIT -1" keeps it a step of its own); name, paths and sources
        # are read for the rows of the page only (#158).
        sql = f"""
            SELECT i.id, i.rel_path, i.filename, i.md5, i.sha256, i.phash,
                   i.first_discovered_by AS discovered_by,
                   {_TIMES.time} AS ts_utc, {_TIMES.kind} AS ts_kind,
                   i.notes, i.exif_json, i.size_bytes,
                   {_NAMES.name} AS display_name,
                   {_NAMES.first_path} AS fs_path,
                   {_NAMES.path_count} AS fs_path_count,
                   COALESCE(vis.has_browser_source, 0) AS has_browser_source,
                   vis.browser_sources,
                   vis.sources,
                   vis.source_count
            FROM (
                SELECT k.id, k.sort_key FROM (
                    SELECT i.id AS id, {sort_key} AS sort_key
                    FROM images i
                    WHERE {' AND '.join(where)}
                    LIMIT -1
                ) k
                ORDER BY {order_sql}
                LIMIT ? OFFSET ?
            ) k
            JOIN images i ON i.id = k.id
            LEFT JOIN v_image_sources vis ON vis.evidence_id = i.evidence_id AND vis.image_id = i.id
            ORDER BY {order_sql}
        """
        params.extend([limit, offset])
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, params)
                return [dict(row) for row in cursor.fetchall()]

    def update_image_size(self, evidence_id: int, image_id: int, size_bytes: int) -> None:
        """
        Update size_bytes for an image (used for backfill).

        Args:
            evidence_id: Evidence ID
            image_id: Image ID
            size_bytes: File size in bytes
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                conn.execute(
                    "UPDATE images SET size_bytes = ? WHERE id = ?",
                    (size_bytes, image_id)
                )
                conn.commit()

    def count_images_without_phash(self, evidence_id: int) -> int:
        """Number of images of the evidence that have no perceptual hash (#164)."""
        if not self._evidence_db_exists(evidence_id):
            return 0
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                return count_images_without_phash(conn, evidence_id)

    def list_image_sources(self, evidence_id: int, use_cache: bool = True) -> List[str]:
        """
        List unique discovered_by values for images.

        Added in-memory caching for performance.
        Query image_discoveries table instead of images.
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        cache_key = f"image_sources_{evidence_id}"
        if use_cache:
            cached = self._get_cached(cache_key)
            if cached is not None:
                return cached

        sql = """
            SELECT DISTINCT discovered_by
            FROM image_discoveries
            WHERE evidence_id = ?
            ORDER BY discovered_by
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, (evidence_id,))
                result = [row[0] for row in cursor.fetchall()]

        self._set_cached(cache_key, result)
        return result

    def list_image_sources_counts(self, evidence_id: int, use_cache: bool = True) -> List[Tuple[str, int]]:
        """
        List image sources with counts for provenance filtering.

        Added in-memory caching for performance.
        Query image_discoveries table with COUNT(DISTINCT image_id).
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        cache_key = f"image_sources_counts_{evidence_id}"
        if use_cache:
            cached = self._get_cached(cache_key)
            if cached is not None:
                return cached

        sql = """
            SELECT discovered_by, COUNT(DISTINCT image_id) as count
            FROM image_discoveries
            WHERE evidence_id = ?
            GROUP BY discovered_by
            ORDER BY discovered_by
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, (evidence_id,))
                result = [(row[0], row[1]) for row in cursor.fetchall()]

        self._set_cached(cache_key, result)
        return result

    def list_image_extensions_counts(self, evidence_id: int, use_cache: bool = True) -> List[Tuple[str, int]]:
        """
        List image file extensions with counts for filtering.

        Extracts extension from filename (e.g., 'image.jpg' -> 'jpg').

        Args:
            evidence_id: Evidence ID
            use_cache: Whether to use cached results (default True)

        Returns:
            List of (extension, count) tuples sorted by count descending

        Added in-memory caching for performance.
        Fixed to extract extension after LAST dot, not first (Bug #3 fix).
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        cache_key = f"image_extensions_counts_{evidence_id}"
        if use_cache:
            cached = self._get_cached(cache_key)
            if cached is not None:
                return cached

        # Fixed to extract extension after LAST dot, not first (Bug #3 fix)
        # For 'foo.bar.jpg': REPLACE(filename, '.', '') = 'foobarjpg' (3 chars shorter)
        # LENGTH(filename) - LENGTH(REPLACE(...)) = 3 (number of dots)
        # RTRIM(filename, REPLACE(filename, '.', '')) trims from right until last dot
        # REPLACE(filename, RTRIM_result, '') = '.jpg' (the extension with dot)
        # SUBSTR(..., 2) = 'jpg' (extension without dot)
        sql = """
            SELECT
                LOWER(
                    CASE
                        WHEN INSTR(filename, '.') > 0
                        THEN REPLACE(
                            filename,
                            RTRIM(filename, REPLACE(filename, '.', '')),
                            ''
                        )
                        ELSE ''
                    END
                ) as ext,
                COUNT(*) as count
            FROM images
            WHERE evidence_id = ?
            GROUP BY ext
            HAVING ext != '' AND ext != '.'
            ORDER BY count DESC, ext ASC
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, (evidence_id,))
                result = [(row[0], row[1]) for row in cursor.fetchall()]

        self._set_cached(cache_key, result)
        return result

    def list_hash_match_lists(self, evidence_id: int, use_cache: bool = True) -> List[Tuple[str, int]]:
        """
        List hash match lists with counts for filtering.

        Added for hash match filtering in Images tab.
        Added in-memory caching for performance.

        Args:
            evidence_id: Evidence ID
            use_cache: Whether to use cached results (default True)

        Returns:
            List of (list_name, count) tuples sorted by count descending
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        cache_key = f"hash_match_lists_{evidence_id}"
        if use_cache:
            cached = self._get_cached(cache_key)
            if cached is not None:
                return cached

        sql = """
            SELECT hm.list_name, COUNT(DISTINCT hm.image_id) as count
            FROM hash_matches hm
            WHERE hm.evidence_id = ?
            GROUP BY hm.list_name
            ORDER BY count DESC, hm.list_name ASC
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                cursor = conn.execute(sql, (evidence_id,))
                result = [(row[0], row[1]) for row in cursor.fetchall()]

        self._set_cached(cache_key, result)
        return result

    def get_image(self, evidence_id: int, image_id: int) -> Optional[Dict[str, Any]]:
        """
        Get image by ID.

        Updated to use unified tagging system.
        Use v_image_sources view for first_discovered_by.
        """
        # Guard: return None if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return None

        sql = f"""
            SELECT i.id, i.evidence_id, i.rel_path, i.filename, i.md5, i.sha256,
                   i.phash, v.first_discovered_by as discovered_by,
                   {_TIMES.time} AS ts_utc, {_TIMES.kind} AS ts_kind, i.notes,
                   GROUP_CONCAT(t.name, ', ') as tags
            FROM images i
            LEFT JOIN v_image_sources v ON v.image_id = i.id
            LEFT JOIN tag_associations ta ON ta.artifact_type = 'image' AND ta.artifact_id = i.id
            LEFT JOIN tags t ON ta.tag_id = t.id
            WHERE i.id = ?
            GROUP BY i.id
        """
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                row = conn.execute(sql, (image_id,)).fetchone()
                return dict(row) if row else None

    def resolve_image_path(
        self,
        rel_path: str,
        evidence_id: Optional[int] = None,
        discovered_by: Optional[str] = None,
    ) -> Optional[Path]:
        """
        Resolve an image's relative path to its full filesystem path.

        Args:
            rel_path: Relative path stored in database (e.g., 'jpeg/000/12345.jpg')
            evidence_id: Evidence ID (optional, for evidence-local resolution)
            discovered_by: Source extractor (optional, determines base directory)

        Returns:
            Full path to the image file, or None if the path is not resolvable.
        """
        # If no evidence context, fall back to simple resolution (legacy behavior).
        if evidence_id is None:
            return self._contained_case_image_fallback(rel_path)

        safe_rel = safe_relative_artifact_path(rel_path)
        if safe_rel is None or safe_rel.parts[:1] == ("evidences",):
            return None

        label = self._get_evidence_label(evidence_id)
        resolved = resolve_case_image_path(
            rel_path=rel_path,
            discovered_by=discovered_by,
            case_folder=self.case_folder,
            evidence_id=evidence_id,
            evidence_label=label,
            require_exists=False,
            allow_case_root_fallback=False,
        )
        if resolved is not None:
            return resolved
        return None

    def _contained_case_image_fallback(self, rel_path: str) -> Optional[Path]:
        safe_rel = safe_relative_artifact_path(rel_path)
        if safe_rel is None:
            return None
        try:
            case_root = self.case_folder.resolve()
            candidate = (case_root / safe_rel).resolve()
            candidate.relative_to(case_root)
        except (OSError, ValueError):
            return None
        return candidate

    # -------------------------------------------------------------------------
    # Image Similarity & Hash Matching
    # -------------------------------------------------------------------------

    def find_similar_images(
        self,
        evidence_id: int,
        target_phash: Optional[str],
        threshold: int = 10
    ) -> List[Dict[str, Any]]:
        """
        Find images with perceptual hash similar to target.

        Every image of the evidence that has a perceptual hash is compared
        (#137). The hash of each image is compared with the target by the
        number of differing bits; then the full rows of the matches are read.
        Before #137 only images whose ``phash_prefix`` was within a numeric
        range of the target's were compared, which left out images within
        the threshold. The column is still written but no longer read here.

        A stored hash that is not exactly 16 hex digits is not compared and
        not returned; their number is logged once per search. An empty hash
        counts as no hash.

        Args:
            evidence_id: Evidence ID
            target_phash: Target perceptual hash (16 hex digits). None or an
                invalid hash returns an empty list.
            threshold: Largest Hamming distance in bits that is returned
                (0-64, typically ≤10)

        Returns:
            List of image records (all ``images`` columns plus
            ``display_name``, the name shown, ``ts_kind`` and
            ``hamming_distance``; ``ts_utc`` is the time worked out from the
            finds, issue #193),
            sorted by distance, then by image id
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []
        if target_phash is None:
            return []
        target = phash_to_int(target_phash)
        if target is None:
            logger.warning(
                "Find Similar (evidence %s): the target perceptual hash is not "
                "16 hex digits; no image compared",
                evidence_id,
            )
            return []

        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                results, _compared, skipped = self._similar_image_rows(conn, evidence_id, target, threshold)
        self._log_hashes_not_valid(evidence_id, skipped)
        return results

    def find_similar_to_image(
        self,
        evidence_id: int,
        image_id: int,
        threshold: int = 10,
    ) -> Optional[SimilarSearch]:
        """
        Find the images similar to one image of the evidence (#165).

        The same comparison as ``find_similar_images``: every other image of
        the evidence whose perceptual hash is 16 hex digits is compared with
        the hash of image ``image_id`` (one that is not is counted, not
        compared). The image itself is not among the matches.

        Returns:
            None if the image is not in the evidence. Otherwise a
            ``SimilarSearch``: ``reference`` holds ``id``, ``filename``,
            ``phash``, ``display_name`` (the name shown), ``fs_path`` and
            ``fs_path_count`` of the image; ``matches`` are records as
            ``find_similar_images`` returns them; ``without_phash`` counts
            the images of the evidence without a perceptual hash. When the
            hash of the image is not 16 hex digits, nothing is compared.
        """
        if not self._evidence_db_exists(evidence_id):
            return None
        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                row = conn.execute(
                    f"SELECT i.id, i.filename, i.phash, {_NAMES.name} AS display_name, "
                    f"{_NAMES.first_path} AS fs_path, {_NAMES.path_count} AS fs_path_count "
                    f"FROM images i WHERE i.evidence_id = ? AND i.id = ?",
                    (evidence_id, image_id),
                ).fetchone()
                if row is None:
                    return None
                reference = dict(row)
                without_phash = count_images_without_phash(conn, evidence_id)
                target = phash_to_int(reference.get("phash"))
                if target is None:
                    logger.warning(
                        "Find Similar (evidence %s): the perceptual hash of the selected image "
                        "is not 16 hex digits; no image compared",
                        evidence_id,
                    )
                    return SimilarSearch(reference, [], 0, 0, without_phash)
                results, compared, skipped = self._similar_image_rows(
                    conn, evidence_id, target, threshold, exclude_id=image_id
                )
        self._log_hashes_not_valid(evidence_id, skipped)
        return SimilarSearch(reference, results, compared, skipped, without_phash)

    @staticmethod
    def _log_hashes_not_valid(evidence_id: int, skipped: int) -> None:
        if skipped:
            logger.warning(
                "Find Similar (evidence %s): %d stored perceptual hash(es) are not "
                "16 hex digits and were not compared",
                evidence_id,
                skipped,
            )

    @staticmethod
    def _similar_image_rows(
        conn: Any,
        evidence_id: int,
        target: int,
        threshold: int,
        exclude_id: Optional[int] = None,
    ) -> Tuple[List[Dict[str, Any]], int, int]:
        """The records of the images within ``threshold`` of ``target``.

        Returns:
            The records (all ``images`` columns plus ``display_name``,
            ``ts_kind`` and ``hamming_distance``; ``ts_utc`` is the time
            worked out from the finds), sorted by distance, then by image id; the
            number of hashes compared; the number of hashes not compared
            because they are not 16 hex digits
        """
        # Only id and hash of every image: tuples, not sqlite3.Row
        sql = "SELECT id, phash FROM images WHERE evidence_id = ? AND phash IS NOT NULL AND phash != ''"
        params: List[Any] = [evidence_id]
        if exclude_id is not None:
            sql += " AND id != ?"
            params.append(exclude_id)
        cursor = conn.cursor()
        cursor.row_factory = None
        cursor.execute(sql, params)
        matches, compared, skipped = phash_matches_counted(target, cursor, threshold)

        # Full rows of the matches only
        results: List[Dict[str, Any]] = []
        ids = sorted(matches)
        for start in range(0, len(ids), _SIMILAR_ROWS_CHUNK):
            chunk = ids[start:start + _SIMILAR_ROWS_CHUNK]
            placeholders = ",".join("?" for _ in chunk)
            # The time worked out from the finds replaces the stored
            # ts_utc (a dict of a row keeps the first of two equal names)
            rows = conn.execute(
                f"SELECT i.*, {_NAMES.name} AS display_name, "
                f"{_TIMES.time} AS image_time, {_TIMES.kind} AS ts_kind FROM images i "
                f"WHERE i.evidence_id = ? AND i.id IN ({placeholders})",
                (evidence_id, *chunk),
            )
            for row in rows:
                record = dict(row)
                record["ts_utc"] = record.pop("image_time")
                record["hamming_distance"] = matches[record["id"]]
                results.append(record)

        # Nearest first; equal distances in the order the images were stored
        results.sort(key=lambda record: (record["hamming_distance"], record["id"]))
        return results, compared, skipped

    def list_hash_matches(
        self,
        evidence_id: int,
        image_ids: Optional[List[int]] = None
    ) -> List[Dict[str, Any]]:
        """
        List all hash matches for an evidence.

        Args:
            evidence_id: Evidence ID
            image_ids: Optional list of image IDs to filter by

        Returns:
            List of hash match dictionaries ordered by matched_at_utc DESC
        """
        # Guard: return empty list if evidence DB doesn't exist yet
        if not self._evidence_db_exists(evidence_id):
            return []

        with self._use_evidence_conn(evidence_id):
            with self._connect() as conn:
                query = "SELECT * FROM hash_matches WHERE evidence_id = ?"
                params: List[Any] = [evidence_id]

                if image_ids:
                    placeholders = ",".join("?" * len(image_ids))
                    query += f" AND image_id IN ({placeholders})"
                    params.extend(image_ids)

                query += " ORDER BY matched_at_utc DESC"

                rows = conn.execute(query, params).fetchall()
                return [dict(row) for row in rows]
