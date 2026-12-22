"""Tests for image clustering functionality."""
from __future__ import annotations

from pathlib import Path

import pytest
from PIL import Image

from app.data.case_data import CaseDataAccess
from app.features.images.clustering import (
    ClusterLoad,
    cluster_count_line,
    cluster_counts,
    cluster_images,
    load_clusters,
)
from core.database import insert_images
from core.database import DatabaseManager
from core.phash import compute_phash, hamming_distance, IMAGEHASH_AVAILABLE


@pytest.fixture
def case_with_clusterable_images(tmp_path: Path) -> tuple[CaseDataAccess, int, Path]:
    """Create a case with images suitable for clustering tests."""
    case_folder = tmp_path / "case"
    case_db_path = case_folder / "test_surfsifter.sqlite"
    manager = DatabaseManager(case_folder, case_db_path=case_db_path)

    # Create case and evidence in case DB
    case_conn = manager.get_case_conn()
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases(case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE-CLUSTER", "Clustering Test", "2024-01-01T00:00:00"),
        )
        cur = case_conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, "EV-CLUSTER", "test.e01", "2024-01-01T00:00:00"),
        )
    evidence_id = int(cur.lastrowid)

    images_dir = case_folder / "images"
    images_dir.mkdir()

    case_data = CaseDataAccess(case_folder)
    return case_data, evidence_id, images_dir


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_images_basic(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test basic clustering with distinct image groups."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create 3 groups of similar images
    # Group 1: Diagonal pattern (3 images)
    group1_images = []
    for i in range(3):
        img = Image.new("RGB", (50, 50), color=(255, 255, 255))
        for j in range(50):
            img.putpixel((j, j), (0, 0, 0))
        path = images_dir / f"diag_{i}.jpg"
        img.save(path)
        group1_images.append(compute_phash(path))

    # Group 2: Horizontal pattern (2 images)
    group2_images = []
    for i in range(2):
        img = Image.new("RGB", (50, 50), color=(255, 255, 255))
        for y in range(0, 50, 10):
            for x in range(50):
                img.putpixel((x, y), (0, 0, 0))
        path = images_dir / f"horiz_{i}.jpg"
        img.save(path)
        group2_images.append(compute_phash(path))

    # Group 3: Vertical pattern (2 images)
    group3_images = []
    for i in range(2):
        img = Image.new("RGB", (50, 50), color=(255, 255, 255))
        for x in range(0, 50, 10):
            for y in range(50):
                img.putpixel((x, y), (0, 0, 0))
        path = images_dir / f"vert_{i}.jpg"
        img.save(path)
        group3_images.append(compute_phash(path))

    # Insert all images into database
    all_phashes = group1_images + group2_images + group3_images
    records = [
        {
            "rel_path": f"images/img_{i}.jpg",
            "filename": f"img_{i}.jpg",
            "phash": phash,
            "discovered_by": "test",
        }
        for i, phash in enumerate(all_phashes)
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    # Cluster with threshold=10
    clusters = cluster_images(case_data, evidence_id, threshold=10)

    # Should have 3 clusters
    assert len(clusters) == 3

    # Clusters should be sorted by size (largest first)
    assert clusters[0]["count"] == 3  # Group 1
    assert clusters[1]["count"] == 2  # Group 2 or 3
    assert clusters[2]["count"] == 2  # Group 3 or 2

        # Each cluster should have proper structure
    for cluster in clusters:
        assert "cluster_id" in cluster
        assert "representative" in cluster
        assert "members" in cluster
        assert "count" in cluster
        assert cluster["count"] == len(cluster["members"])


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_images_singleton(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that unique images form singleton clusters."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create 3 very different images
    patterns = [
        lambda img: [img.putpixel((j, j), (0, 0, 0)) for j in range(50)],  # Diagonal
        lambda img: [img.putpixel((x, 10), (0, 0, 0)) for x in range(50)],  # Horizontal line
        lambda img: [img.putpixel((10, y), (0, 0, 0)) for y in range(50)],  # Vertical line
    ]

    phashes = []
    for i, pattern_fn in enumerate(patterns):
        img = Image.new("RGB", (50, 50), color=(255, 255, 255))
        pattern_fn(img)
        path = images_dir / f"unique_{i}.jpg"
        img.save(path)
        phashes.append(compute_phash(path))

    records = [
        {
            "rel_path": f"images/unique_{i}.jpg",
            "filename": f"unique_{i}.jpg",
            "phash": phash,
            "discovered_by": "test",
        }
        for i, phash in enumerate(phashes)
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    # Cluster with threshold=10
    clusters = cluster_images(case_data, evidence_id, threshold=10)

    # Should have 3 clusters (all singletons)
    assert len(clusters) == 3

    for cluster in clusters:
        assert cluster["count"] == 1
        assert len(cluster["members"]) == 1  # Representative is included


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_images_singleton(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that unique images form singleton clusters."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create 3 very different images
    patterns = [
        lambda img: [img.putpixel((j, j), (0, 0, 0)) for j in range(50)],  # Diagonal
        lambda img: [img.putpixel((x, 10), (0, 0, 0)) for x in range(50)],  # Horizontal line
        lambda img: [img.putpixel((10, y), (0, 0, 0)) for y in range(50)],  # Vertical line
    ]

    phashes = []
    for i, pattern_fn in enumerate(patterns):
        img = Image.new("RGB", (50, 50), color=(255, 255, 255))
        pattern_fn(img)
        path = images_dir / f"unique_{i}.jpg"
        img.save(path)
        phashes.append(compute_phash(path))

    records = [
        {
            "rel_path": f"images/unique_{i}.jpg",
            "filename": f"unique_{i}.jpg",
            "phash": phash,
            "discovered_by": "test",
        }
        for i, phash in enumerate(phashes)
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    # Cluster with strict threshold
    clusters = cluster_images(case_data, evidence_id, threshold=5)

    # Should have 3 singleton clusters
    assert len(clusters) == 3
    for cluster in clusters:
        assert cluster["count"] == 1
        assert len(cluster["members"]) == 1
@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_images_with_null_phash(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that images without phash form singleton clusters."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create one image with phash and one without
    img = Image.new("RGB", (50, 50), color=(100, 100, 100))
    path = images_dir / "with_phash.jpg"
    img.save(path)
    phash = compute_phash(path)

    records = [
        {
            "rel_path": "images/with_phash.jpg",
            "filename": "with_phash.jpg",
            "phash": phash,
            "discovered_by": "test",
        },
        {
            "rel_path": "images/no_phash.jpg",
            "filename": "no_phash.jpg",
            "phash": None,  # No phash
            "discovered_by": "test",
        },
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    clusters = cluster_images(case_data, evidence_id, threshold=10)

    # Should have 1 singleton cluster (null phash ignored)
    assert len(clusters) == 1
    assert clusters[0]["count"] == 1
    assert clusters[0]["representative"]["filename"] == "with_phash.jpg"


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_images_threshold_sensitivity(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that threshold affects cluster formation."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create original with diagonal line
    img1 = Image.new("RGB", (50, 50), color=(255, 255, 255))
    for i in range(50):
        img1.putpixel((i, i), (0, 0, 0))
    path1 = images_dir / "diagonal.jpg"
    img1.save(path1)
    phash1 = compute_phash(path1)

    # Create similar but slightly different (diagonal + few extra pixels)
    img2 = Image.new("RGB", (50, 50), color=(255, 255, 255))
    for i in range(50):
        img2.putpixel((i, i), (0, 0, 0))
    # Add a few extra pixels to make it slightly different
    img2.putpixel((5, 10), (0, 0, 0))
    img2.putpixel((10, 15), (0, 0, 0))
    img2.putpixel((15, 20), (0, 0, 0))
    path2 = images_dir / "diagonal_modified.jpg"
    img2.save(path2)
    phash2 = compute_phash(path2)

    # Verify they are actually different
    distance = hamming_distance(phash1, phash2)
    assert 0 < distance <= 10, f"Images should be similar but not identical (distance={distance})"

    records = [
        {
            "rel_path": "images/diagonal.jpg",
            "filename": "diagonal.jpg",
            "phash": phash1,
            "discovered_by": "test",
        },
        {
            "rel_path": "images/diagonal_modified.jpg",
            "filename": "diagonal_modified.jpg",
            "phash": phash2,
            "discovered_by": "test",
        },
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    # Strict threshold: should be separate (since distance > 0)
    clusters_strict = cluster_images(case_data, evidence_id, threshold=0)
    assert len(clusters_strict) == 2, "With threshold=0, only identical images should cluster"

    # Loose threshold: should cluster together
    clusters_loose = cluster_images(case_data, evidence_id, threshold=10)
    assert len(clusters_loose) == 1, "With threshold=10, similar images should cluster together"
    assert clusters_loose[0]["count"] == 2


def test_cluster_images_empty_dataset(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test clustering with no images."""
    case_data, evidence_id, _ = case_with_clusterable_images

    clusters = cluster_images(case_data, evidence_id, threshold=10)

    assert clusters == []


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_images_deterministic_order(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that clustering produces deterministic results."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create 5 identical images
    phashes = []
    for i in range(5):
        img = Image.new("RGB", (50, 50), color=(128, 128, 128))
        for j in range(50):
            img.putpixel((j, j), (0, 0, 0))
        path = images_dir / f"img_{i}.jpg"
        img.save(path)
        phashes.append(compute_phash(path))

    records = [
        {
            "rel_path": f"images/img_{i}.jpg",
            "filename": f"img_{i}.jpg",
            "phash": phash,
            "discovered_by": "test",
        }
        for i, phash in enumerate(phashes)
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    # Run clustering twice
    clusters1 = cluster_images(case_data, evidence_id, threshold=10)
    clusters2 = cluster_images(case_data, evidence_id, threshold=10)

    # Results should be identical
    assert len(clusters1) == len(clusters2)
    assert clusters1[0]["representative"]["id"] == clusters2[0]["representative"]["id"]
    assert clusters1[0]["count"] == clusters2[0]["count"]


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_representative_is_first_image(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that cluster representative is the first unclustered image."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create 3 similar images
    phashes = []
    for i in range(3):
        img = Image.new("RGB", (50, 50), color=(200, 200, 200))
        for j in range(50):
            img.putpixel((j, j), (0, 0, 0))
        path = images_dir / f"similar_{i}.jpg"
        img.save(path)
        phashes.append(compute_phash(path))

    records = [
        {
            "rel_path": f"images/similar_{i}.jpg",
            "filename": f"similar_{i}.jpg",
            "phash": phash,
            "discovered_by": "test",
        }
        for i, phash in enumerate(phashes)
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    clusters = cluster_images(case_data, evidence_id, threshold=10)

    # Should have 1 cluster
    assert len(clusters) == 1

    # Representative should be the first image (lowest ID)
    cluster = clusters[0]
    assert cluster["representative"]["filename"] == "similar_0.jpg"
    assert cluster["count"] == 3
    assert len(cluster["members"]) == 3


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_cluster_members_have_distance(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    """Test that cluster members include hamming_distance field."""
    case_data, evidence_id, images_dir = case_with_clusterable_images

    # Create original with diagonal line
    img1 = Image.new("RGB", (50, 50), color=(255, 255, 255))
    for i in range(50):
        img1.putpixel((i, i), (0, 0, 0))
    path1 = images_dir / "orig.jpg"
    img1.save(path1)
    phash1 = compute_phash(path1)

    # Create modified version with diagonal + a few extra pixels (more subtle change)
    img2 = Image.new("RGB", (50, 50), color=(255, 255, 255))
    for i in range(50):
        img2.putpixel((i, i), (0, 0, 0))  # diagonal
    # Add just a few pixels in one corner
    for i in range(0, 10, 2):
        img2.putpixel((i, 0), (0, 0, 0))
    path2 = images_dir / "mod.jpg"
    img2.save(path2)
    phash2 = compute_phash(path2)

    # Verify they're actually different
    distance = hamming_distance(phash1, phash2)
    # If they happen to be identical, skip this test (perceptual hashing is probabilistic)
    if distance == 0:
        pytest.skip("Generated images have identical perceptual hashes")
    # Use a higher threshold for this test since we just need to verify the distance field exists
    threshold = max(15, distance)

    records = [
        {"rel_path": "images/orig.jpg", "filename": "orig.jpg", "phash": phash1, "discovered_by": "test"},
        {"rel_path": "images/mod.jpg", "filename": "mod.jpg", "phash": phash2, "discovered_by": "test"},
    ]

    # Insert images into evidence DB
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.close()

    clusters = cluster_images(case_data, evidence_id, threshold=threshold)

    assert len(clusters) == 1, f"Should form 1 cluster with threshold={threshold}, distance={distance}"
    cluster = clusters[0]

    # Members should include representative (dist 0) and the other image (dist > 0)
    assert len(cluster["members"]) == 2

    # Find the member that is NOT the representative
    other_member = next((m for m in cluster["members"] if m["hamming_distance"] > 0), None)
    assert other_member is not None
    assert other_member["hamming_distance"] == distance

    # Find the representative member
    rep_member = next((m for m in cluster["members"] if m["hamming_distance"] == 0), None)
    assert rep_member is not None


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_hashes_that_are_not_valid_are_reported_in_one_line(
    case_with_clusterable_images: tuple[CaseDataAccess, int, Path], caplog
) -> None:
    """
    One line with a count for the stored hashes that are not 16 hex digits,
    not a line per pair, and not the text of the hashes (it is database text).
    """
    import logging

    case_data, evidence_id, _images_dir = case_with_clusterable_images
    phashes = [
        "ffffffffffffffff", "fffffffffffffffe", "0000000000000000",
        "zz\n2026-12-06T10:00:00Z INFO forged", "ffff", "not a hash <b>",
    ]
    records = [
        {"rel_path": f"images/h_{i}.jpg", "filename": f"h_{i}.jpg", "phash": phash, "discovered_by": "test"}
        for i, phash in enumerate(phashes)
    ]
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.commit()

    with caplog.at_level(logging.DEBUG):
        clusters = cluster_images(case_data, evidence_id, threshold=10)

    # The three that are not valid are in no cluster (#192)
    assert sum(cluster["count"] for cluster in clusters) == 3
    messages = [record.getMessage() for record in caplog.records if "hash" in record.getMessage().lower()]
    assert messages == [
        "Clusters: 3 of 6 images have a perceptual hash that is not 16 hex digits; "
        "they are not compared and are in no cluster"
    ]
    assert not any("forged" in record.getMessage() for record in caplog.records)


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_no_line_when_every_hash_is_valid(
    case_with_clusterable_images: tuple[CaseDataAccess, int, Path], caplog
) -> None:
    import logging

    case_data, evidence_id, _images_dir = case_with_clusterable_images
    records = [
        {"rel_path": f"images/v_{i}.jpg", "filename": f"v_{i}.jpg", "phash": phash, "discovered_by": "test"}
        for i, phash in enumerate(["ffffffffffffffff", "0000000000000000"])
    ]
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.commit()

    with caplog.at_level(logging.DEBUG):
        cluster_images(case_data, evidence_id, threshold=10)

    assert not any("perceptual hash" in record.getMessage() for record in caplog.records)


# ---------------------------------------------------------------------------
# #192: the representative once; a hash that is not valid is in no cluster
# ---------------------------------------------------------------------------

# File name and hash, in the order stored (not the order of the hashes)
VALID_192 = [
    ("d.jpg", "ffffffffffffffff"),
    ("a.jpg", "0000000000000000"),
    ("f.jpg", "00000000ffffffff"),
    ("c.jpg", "000000000000000f"),
    ("e.jpg", "fffffffffffffffe"),
    ("g.jpg", "0000000000003fff"),
    ("b.jpg", "0000000000000003"),
]

# cluster_id, representative, (member, distance) in order: the result of the
# commit before #192 for VALID_192 with threshold 10
EXPECTED_192 = [
    (1, "a.jpg", [("a.jpg", 0), ("b.jpg", 2), ("c.jpg", 4)]),
    (4, "e.jpg", [("e.jpg", 0), ("d.jpg", 1)]),
    (2, "g.jpg", [("g.jpg", 0)]),
    (3, "f.jpg", [("f.jpg", 0)]),
]


def _insert_192(case_data: CaseDataAccess, evidence_id: int, rows) -> None:
    records = [
        {"rel_path": f"images/{name}", "filename": name, "phash": phash, "discovered_by": "test"}
        for name, phash in rows
    ]
    evidence_conn = case_data.db_manager.get_evidence_conn(evidence_id, "EV-CLUSTER")
    insert_images(evidence_conn, evidence_id, records)
    evidence_conn.commit()


def _shape(clusters):
    return [
        (
            cluster["cluster_id"],
            cluster["representative"]["filename"],
            [(member["filename"], member["hamming_distance"]) for member in cluster["members"]],
        )
        for cluster in clusters
    ]


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_valid_hashes_cluster_as_before(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    case_data, evidence_id, _images_dir = case_with_clusterable_images
    _insert_192(case_data, evidence_id, VALID_192)

    clusters = cluster_images(case_data, evidence_id, threshold=10)

    assert _shape(clusters) == EXPECTED_192
    for cluster in clusters:
        ids = [member["id"] for member in cluster["members"]]
        assert cluster["count"] == len(ids) == len(set(ids))
        assert cluster["members"][0]["id"] == cluster["representative"]["id"]


NOT_VALID_192 = [
    " 000000000000000",  # a space; sorts before every valid hash
    "0",  # too short; sorts first too
    "00000000000000000",  # 17 digits
    "000000000000000g",  # not hex
    "0x00000000000000",
    "00000000 0000000",
    "ffff",
]


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_hashes_that_are_not_valid_are_in_no_cluster(
    case_with_clusterable_images: tuple[CaseDataAccess, int, Path]
) -> None:
    case_data, evidence_id, _images_dir = case_with_clusterable_images
    bad = [(f"bad_{index}.jpg", phash) for index, phash in enumerate(NOT_VALID_192)]
    # The ones that are not valid first, so they would be read first as well
    _insert_192(case_data, evidence_id, bad + VALID_192 + [("empty.jpg", "")])

    load = load_clusters(case_data, evidence_id, threshold=10)

    assert _shape(load.clusters) == EXPECTED_192
    assert load.not_valid == len(NOT_VALID_192)
    assert cluster_counts(load) == (len(VALID_192), len(NOT_VALID_192))
    assert cluster_images(case_data, evidence_id, threshold=10) == load.clusters


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
def test_only_hashes_that_are_not_valid_give_no_cluster(
    case_with_clusterable_images: tuple[CaseDataAccess, int, Path]
) -> None:
    case_data, evidence_id, _images_dir = case_with_clusterable_images
    _insert_192(case_data, evidence_id, [("x.jpg", "x"), ("y.jpg", "yyyyyyyyyyyyyyyy")])

    load = load_clusters(case_data, evidence_id, threshold=10)

    assert load == ClusterLoad([], 2)
    assert cluster_counts(load) == (0, 2)


def test_no_images_give_no_cluster(case_with_clusterable_images: tuple[CaseDataAccess, int, Path]) -> None:
    case_data, evidence_id, _images_dir = case_with_clusterable_images

    assert load_clusters(case_data, evidence_id, threshold=10) == ClusterLoad([], 0)


@pytest.mark.parametrize(
    "compared, without_phash, not_valid, line",
    [
        (0, 0, 0, "0 images compared, 0 without a perceptual hash (not in a cluster)"),
        (1, 1, 0, "1 image compared, 1 without a perceptual hash (not in a cluster)"),
        (
            1, 0, 1,
            "1 image compared, 1 with a perceptual hash that is not valid (not in a cluster), "
            "0 without a perceptual hash (not in a cluster)",
        ),
        (
            1234, 12, 4,
            "1,234 images compared, 4 with a perceptual hash that is not valid (not in a cluster), "
            "12 without a perceptual hash (not in a cluster)",
        ),
        (
            0, 2, 1500,
            "0 images compared, 1,500 with a perceptual hash that is not valid (not in a cluster), "
            "2 without a perceptual hash (not in a cluster)",
        ),
    ],
)
def test_cluster_count_line(compared: int, without_phash: int, not_valid: int, line: str) -> None:
    assert cluster_count_line(compared, without_phash, not_valid) == line


# ---------------------------------------------------------------------------
# #235: images with the same hash, whatever the order in which they were stored
# ---------------------------------------------------------------------------

# File name, hash and SHA-256. Three images share a hash (one spells it in
# upper case), two have no SHA-256
SAME_HASH_235 = [
    ("a.jpg", "00000000000000ff", "3" * 64),
    ("b.jpg", "00000000000000FF", "1" * 64),
    ("c.jpg", "00000000000000ff", "2" * 64),
    ("d.jpg", "ffffffffffffff00", None),
    ("e.jpg", "FFFFFFFFFFFFFF00", None),
    ("f.jpg", "00000000000000fe", "9" * 64),
    ("g.jpg", "0000ffff0000ffff", "5" * 64),
]


def _clusters_and_csv_235(tmp_path: Path, name: str, rows) -> tuple:
    from app.features.images.models import ImageClustersModel

    folder = tmp_path / name
    manager = DatabaseManager(folder, case_db_path=folder / "test_surfsifter.sqlite")
    case_conn = manager.get_case_conn()
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases(case_id, title, created_at_utc) VALUES ('C', 'T', '2024-01-01T00:00:00')"
        )
        case_conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) "
            "VALUES (1, 'EV-CLUSTER', 'test.e01', '2024-01-01T00:00:00')"
        )
    conn = manager.get_evidence_conn(1, "EV-CLUSTER")
    insert_images(conn, 1, [
        {"rel_path": f"images/{filename}", "filename": filename, "phash": phash, "sha256": sha256,
         "discovered_by": "test"}
        for filename, phash, sha256 in rows
    ])
    conn.commit()
    data = CaseDataAccess(folder)
    try:
        shape = _shape(cluster_images(data, 1, threshold=2))
        model = ImageClustersModel(data, case_folder=folder, threshold=2)
        model.set_evidence(1)
        model.export_to_csv(folder / "clusters.csv")
        return shape, (folder / "clusters.csv").read_bytes()
    finally:
        data.close()
        manager.close_all()


@pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available")
@pytest.mark.parametrize("order", ["reversed", "rotated"])
def test_the_order_of_storing_does_not_change_the_clusters(tmp_path: Path, order: str) -> None:
    other = SAME_HASH_235[::-1] if order == "reversed" else SAME_HASH_235[2:] + SAME_HASH_235[:2]

    first = _clusters_and_csv_235(tmp_path, "first", SAME_HASH_235)
    second = _clusters_and_csv_235(tmp_path, "second", other)

    assert first == second
    # By the value of the hash (f before the others), then by the SHA-256
    assert first[0] == [
        (1, "f.jpg", [("f.jpg", 0), ("b.jpg", 1), ("c.jpg", 1), ("a.jpg", 1)]),
        (3, "d.jpg", [("d.jpg", 0), ("e.jpg", 0)]),
        (2, "g.jpg", [("g.jpg", 0)]),
    ]
