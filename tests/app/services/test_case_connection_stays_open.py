"""A background task leaves the case connection of its thread open (issue #201).

``DatabaseManager.get_case_conn`` hands out one connection per thread. The
download, the processing of the pictures and the timeline closed it after they
had read the name of the evidence, so the next caller on that thread got a
closed connection.
"""
from __future__ import annotations

import pytest
from PIL import Image

from app.config.settings import NetworkSettings
from app.services import workers
from app.services.workers import (
    DownloadPostProcessConfig,
    DownloadPostProcessTask,
    DownloadTask,
    DownloadTaskConfig,
    TimelineBuildConfig,
    TimelineBuildTask,
)


def _download(ctx, manager, tmp_path):  # noqa: ARG001
    return DownloadTask(DownloadTaskConfig(
        case_root=ctx.case_dir, case_db_path=ctx.case_db_path, evidence_id=ctx.evidence_id,
        items=[{"url": "https://a.example/1.jpg", "domain": "a.example", "filename": "1.jpg"}],
        network=NetworkSettings(), db_manager=manager,
    ))


def _post_process(ctx, manager, tmp_path):
    picture = tmp_path / "picture.png"
    Image.new("RGB", (8, 8)).save(picture)
    return DownloadPostProcessTask(DownloadPostProcessConfig(
        case_root=ctx.case_dir, case_db_path=ctx.case_db_path, evidence_id=ctx.evidence_id,
        items=[(1, 1, picture)], db_manager=manager,
    ))


def _timeline(ctx, manager, tmp_path):  # noqa: ARG001
    return TimelineBuildTask(TimelineBuildConfig(
        case_root=ctx.case_dir, db_path=ctx.case_db_path, evidence_id=ctx.evidence_id, db_manager=manager,
    ))


TASKS = pytest.mark.parametrize("make", [_download, _post_process, _timeline])


@pytest.fixture(autouse=True)
def no_download(monkeypatch):
    monkeypatch.setattr(workers, "download_items", lambda requests, **kwargs: [])


@TASKS
def test_the_connection_of_the_application_still_answers(case_context, tmp_path, make):
    conn = case_context.manager.get_case_conn()

    make(case_context, case_context.manager, tmp_path).run_task()

    assert case_context.manager.get_case_conn() is conn
    assert conn.execute("SELECT label FROM evidences").fetchone()[0] == case_context.evidence_label


@TASKS
def test_a_task_without_a_manager_closes_the_one_it_made(case_context, tmp_path, make, monkeypatch):
    made = []

    class Manager(workers.DatabaseManager):
        closed = False

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            made.append(self)

        def close_all(self, *args, **kwargs):
            self.closed = True
            return super().close_all(*args, **kwargs)

    monkeypatch.setattr(workers, "DatabaseManager", Manager)

    make(case_context, None, tmp_path).run_task()

    assert made and made[0].closed


def test_the_label_is_read_with_the_connection_of_the_thread(case_context):
    manager = case_context.manager
    conn = manager.get_case_conn()

    assert manager.get_evidence_label(case_context.evidence_id) == case_context.evidence_label
    assert manager.get_evidence_label(999) is None
    assert manager.get_case_conn() is conn and conn.execute("SELECT 1").fetchone()[0] == 1
