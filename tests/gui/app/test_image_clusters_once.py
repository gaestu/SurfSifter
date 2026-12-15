"""Clusters list and count each image once (issue #192).

The members of a cluster hold its representative (first, distance 0). The
member view, its label, the cluster CSV, checking a cluster and Check
Visible put the representative in a second time. A perceptual hash that is
not 16 hex digits was clustered with the others; an image with such a hash
is now in no cluster and is counted on its own in the count line.
"""
from __future__ import annotations

import gc
from pathlib import Path
from typing import List, Optional, Tuple

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, Qt

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.images.clustering import cluster_images
from app.features.images.models import ImageClustersModel
from app.features.images.tab import ImagesTab
from core.database import DatabaseManager, init_db
from core.phash import IMAGEHASH_AVAILABLE

pytestmark = [
    pytest.mark.gui_offscreen,
    pytest.mark.skipif(not IMAGEHASH_AVAILABLE, reason="imagehash not available"),
]

TIMEOUT_MS = 10000
EV = 1
LABEL = "EV-192"

# File name and perceptual hash, in the order stored (not the order of the hashes).
# With threshold 10: {a, b, c} (rep a), {e, d} (rep e), {g}, {f}.
IMAGES: List[Tuple[str, Optional[str]]] = [
    ("d.jpg", "ffffffffffffffff"),
    ("a.jpg", "0000000000000000"),
    ("f.jpg", "00000000ffffffff"),
    ("c.jpg", "000000000000000f"),
    ("e.jpg", "fffffffffffffffe"),
    ("g.jpg", "0000000000003fff"),
    ("b.jpg", "0000000000000003"),
    ("no_hash.jpg", None),
]


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


@pytest.fixture
def clusters_case(tmp_path: Path):
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "CLUSTERS192_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_192", "Clusters once", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, LABEL, "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)
    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label=LABEL)
    with conn:
        for index, (filename, phash) in enumerate(IMAGES, start=1):
            conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, "
                "first_discovered_by, ts_utc, size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (EV, f"images/{filename}", filename, f"{index:032x}", f"{index:064x}", phash,
                 "filesystem_images", "2025-01-01T00:00:00Z", 5000),
            )
    manager.close_all()
    data = CaseDataAccess(case_dir, case_db_path)
    yield data, case_dir
    data.close()
    discard_case_stats_cache(case_db_path)


def _set_phash(data: CaseDataAccess, filename: str, phash: str) -> None:
    with data._use_evidence_conn(EV), data._connect() as conn:
        conn.execute("UPDATE images SET phash = ? WHERE filename = ?", (phash, filename))
        conn.commit()


@pytest.fixture
def tab(qtbot, clusters_case):
    data, case_dir = clusters_case
    tab = ImagesTab(data, case_dir)
    tab.set_evidence(EV, defer_load=True)
    tab._perform_deferred_load()
    qtbot.waitUntil(lambda: tab.source_combo.isEnabled() and tab.hash_match_combo.isEnabled(), timeout=TIMEOUT_MS)
    assert tab._filter_worker is not None and tab._filter_worker.wait(TIMEOUT_MS)
    qtbot.waitUntil(lambda: tab.model.rowCount() == len(IMAGES), timeout=TIMEOUT_MS)
    yield tab
    tab.shutdown()
    tab.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


def _load_clusters(qtbot, tab: ImagesTab) -> None:
    tab.view_tabs.setCurrentIndex(1)
    _settle()
    worker = tab._cluster_worker
    assert worker is not None and worker.wait(TIMEOUT_MS)
    qtbot.waitUntil(lambda: tab.page_label.text() != "Loading clusters...", timeout=TIMEOUT_MS)
    assert tab.cluster_model.rowCount() > 0


def _member_ids(cluster) -> List[int]:
    return [member["id"] for member in cluster["members"]]


def _csv_rows_of(path: Path, cluster_id: int) -> List[List[str]]:
    import csv

    with path.open(encoding="utf-8", newline="") as handle:
        return [row for row in list(csv.reader(handle))[1:] if row[0] == str(cluster_id)]


# ---------------------------------------------------------------------------
# The representative once
# ---------------------------------------------------------------------------


def test_the_member_view_label_count_and_csv_agree(qtbot, tab, tmp_path) -> None:
    _load_clusters(qtbot, tab)
    index = tab.cluster_model.index(0, 0)
    cluster = tab.cluster_model.get_cluster(index)
    assert cluster["representative"]["filename"] == "a.jpg"

    tab._on_cluster_clicked(index)
    _settle()

    model = tab.cluster_members_model
    shown = [model.get_row(model.index(row, 0))["id"] for row in range(model.rowCount())]
    assert shown == _member_ids(cluster)
    assert len(set(shown)) == len(shown) == cluster["count"] == 3
    assert [model.get_row(model.index(row, 0))["filename"] for row in range(model.rowCount())] == [
        "a.jpg", "b.jpg", "c.jpg",
    ]
    assert tab.cluster_members_label.text() == "Cluster 1 — 3 similar images:"

    output = tmp_path / "clusters.csv"
    tab.cluster_model.export_to_csv(output)
    rows = _csv_rows_of(output, cluster["cluster_id"])
    assert len(rows) == cluster["count"]
    assert {row[1] for row in rows} == {str(cluster["count"])}
    assert [(row[2], row[3]) for row in rows] == [
        ("representative", "a.jpg"), ("member", "b.jpg"), ("member", "c.jpg"),
    ]


def test_the_label_of_a_cluster_of_one_image(qtbot, tab) -> None:
    _load_clusters(qtbot, tab)
    last = tab.cluster_model.index(tab.cluster_model.rowCount() - 1, 0)

    tab._on_cluster_clicked(last)
    _settle()

    assert tab.cluster_members_model.rowCount() == 1
    assert tab.cluster_members_label.text() == "Cluster 3 — 1 similar image:"


def test_checking_a_cluster_checks_each_image_once(qtbot, clusters_case) -> None:
    data, case_dir = clusters_case
    model = ImageClustersModel(data, case_folder=case_dir)
    model.set_evidence(EV)
    checked: set = set()
    calls: List[Tuple[int, bool]] = []
    model.set_checked_ids(checked)
    model.set_check_callback(lambda image_id, state: calls.append((image_id, state)))
    index = model.index(0, 0)
    cluster = model.get_cluster(index)

    assert model.setData(index, Qt.Checked, Qt.CheckStateRole)

    assert [image_id for image_id, _state in calls] == _member_ids(cluster)
    assert len(calls) == cluster["count"] == 3
    assert checked == set(_member_ids(cluster))
    assert model.data(index, Qt.CheckStateRole) == Qt.Checked

    calls.clear()
    assert model.setData(index, Qt.Unchecked, Qt.CheckStateRole)
    assert calls == [(image_id, False) for image_id in _member_ids(cluster)]
    assert checked == set()


def test_check_visible_without_a_member_list_takes_each_image_once(qtbot, tab) -> None:
    _load_clusters(qtbot, tab)
    assert tab.cluster_members_model.rowCount() == 0
    clusters = tab.cluster_model._clusters

    rows = tab._get_visible_rows()

    ids = [row["id"] for row in rows]
    assert ids == [image_id for cluster in clusters for image_id in _member_ids(cluster)]
    assert len(set(ids)) == len(ids) == sum(cluster["count"] for cluster in clusters) == 7

    tab._check_visible()
    assert tab.checked_count_label.text() == "7 image(s) checked"


# ---------------------------------------------------------------------------
# The cluster CSV
# ---------------------------------------------------------------------------

EXPECTED_CSV = (
    '"cluster_id","cluster_size","role","filename","rel_path","phash","hamming_distance","md5","sha256"\r\n'
    '"1","3","representative","a.jpg","images/a.jpg","0000000000000000","0",'
    '"00000000000000000000000000000002","0000000000000000000000000000000000000000000000000000000000000002"\r\n'
    '"1","3","member","b.jpg","images/b.jpg","0000000000000003","2",'
    '"00000000000000000000000000000007","0000000000000000000000000000000000000000000000000000000000000007"\r\n'
    '"1","3","member","c.jpg","images/c.jpg","000000000000000f","4",'
    '"00000000000000000000000000000004","0000000000000000000000000000000000000000000000000000000000000004"\r\n'
    '"4","2","representative","e.jpg","images/e.jpg","fffffffffffffffe","0",'
    '"00000000000000000000000000000005","0000000000000000000000000000000000000000000000000000000000000005"\r\n'
    '"4","2","member","d.jpg","images/d.jpg","ffffffffffffffff","1",'
    '"00000000000000000000000000000001","0000000000000000000000000000000000000000000000000000000000000001"\r\n'
    '"2","1","representative","g.jpg","images/g.jpg","0000000000003fff","0",'
    '"00000000000000000000000000000006","0000000000000000000000000000000000000000000000000000000000000006"\r\n'
    '"3","1","representative","f.jpg","images/f.jpg","00000000ffffffff","0",'
    '"00000000000000000000000000000003","0000000000000000000000000000000000000000000000000000000000000003"\r\n'
)


def test_the_cluster_csv_has_one_row_per_image(qtbot, clusters_case, tmp_path) -> None:
    data, case_dir = clusters_case
    model = ImageClustersModel(data, case_folder=case_dir)
    model.set_evidence(EV)
    output = tmp_path / "clusters.csv"

    model.export_to_csv(output)

    assert output.read_bytes() == EXPECTED_CSV.encode("utf-8")


def test_the_csv_finds_the_representative_by_its_id(qtbot, clusters_case, tmp_path) -> None:
    """A list whose first entry is not the representative still writes it first."""
    data, case_dir = clusters_case
    model = ImageClustersModel(data, case_folder=case_dir)
    model.set_evidence(EV)
    first = model._clusters[0]
    first["members"] = first["members"][1:] + first["members"][:1]
    output = tmp_path / "clusters.csv"

    model.export_to_csv(output)

    assert output.read_bytes() == EXPECTED_CSV.encode("utf-8")


# ---------------------------------------------------------------------------
# A hash that is not valid
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "phash",
    [
        "",  # stays "without a perceptual hash" (NULL or empty), as before
        " 000000000000000",  # a space; sorts first, so it would have been a representative
        "0",  # too short; sorts first too
        "00000000000000000",  # 17 digits
        "000000000000000g",  # not hex
        "0x00000000000000",
        "00000000 0000000",
    ],
)
def test_a_hash_that_is_not_valid_is_in_no_cluster_and_counted(qtbot, tab, phash) -> None:
    data = tab.case_data
    before = cluster_images(data, EV, threshold=10)
    _set_phash(data, "no_hash.jpg", phash)

    _load_clusters(qtbot, tab)

    clusters = tab.cluster_model._clusters
    assert [_member_ids(cluster) for cluster in clusters] == [_member_ids(cluster) for cluster in before]
    assert all(member["filename"] != "no_hash.jpg" for cluster in clusters for member in cluster["members"])
    if phash == "":
        assert tab.page_label.text() == "7 images compared, 1 without a perceptual hash (not in a cluster)"
    else:
        assert tab.page_label.text() == (
            "7 images compared, 1 with a perceptual hash that is not valid (not in a cluster), "
            "0 without a perceptual hash (not in a cluster)"
        )


def test_the_count_line_with_several_hashes_that_are_not_valid(qtbot, tab) -> None:
    data = tab.case_data
    _set_phash(data, "no_hash.jpg", "zz")
    _set_phash(data, "a.jpg", "a")

    _load_clusters(qtbot, tab)

    assert tab.page_label.text() == (
        "6 images compared, 2 with a perceptual hash that is not valid (not in a cluster), "
        "0 without a perceptual hash (not in a cluster)"
    )
    shown = {member["filename"] for cluster in tab.cluster_model._clusters for member in cluster["members"]}
    assert shown == {"b.jpg", "c.jpg", "d.jpg", "e.jpg", "f.jpg", "g.jpg"}
