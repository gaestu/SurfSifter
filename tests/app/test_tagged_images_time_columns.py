"""The tagged-image queries read the time worked out from the finds (#193).

``app.data._tags`` lists the columns of ``images`` by hand, without the
stored ``ts_utc``, so that the worked-out time is the ``ts_utc`` of a row (a
row gives the first of two equal names). A column added to ``images`` must
be added to that list.
"""
from __future__ import annotations

from app.data._tags import _IMAGE_COLUMNS_AND_TIME


def test_every_column_of_images_but_the_stored_time_is_listed(evidence_db):
    schema = [row[1] for row in evidence_db.execute("PRAGMA table_info(images)")]
    columns, time = _IMAGE_COLUMNS_AND_TIME.split(", COALESCE(", 1)
    listed = [column.strip() for column in columns.split(",")]

    assert listed == [f"a.{name}" for name in schema if name != "ts_utc"]
    assert " AS ts_utc, " in time
    assert time.rstrip().endswith(" AS ts_kind")
