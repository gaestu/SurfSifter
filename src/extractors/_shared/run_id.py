"""
The run id of an extractor run (issue #168).

One extractor run has one id: its ``process_log`` rows, its manifest, the
rows it writes and its statistics carry it. The worker that starts the run
makes the id with ``new_run_id()`` and passes it in ``config["run_id"]``;
an extractor takes it with ``run_id_for(config)`` and makes none of its own.
An ingestion belongs to the run whose output it reads: it gets the run id of
that output's manifest in ``config["run_id"]``.

The id starts with the time of the run (UTC), so that run folders named by
it (Chromium, Safari and Firefox Cache) sort by time, and ends with eight
random hexadecimal digits: ``20261211T093000_1a2b3c4d``. It is safe as the
name of a folder.
"""
from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

__all__ = ["RUN_ID_FORM", "new_run_id", "run_id_for", "is_run_id"]

# A run id is safe as the name of a folder: letters, digits, "_" and "-",
# starting with a letter or a digit. The ids of earlier versions have this
# form too (Run All: 20261201_090000; the carvers: 20261201_0900_ab12cd34;
# Filesystem Images: fs_20261201_090000_ab12cd34), so the manifest of an
# earlier run can still be ingested under its id.
RUN_ID_FORM = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")


def new_run_id() -> str:
    """A new run id: the time (UTC) and eight random hexadecimal digits."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    return f"{timestamp}_{uuid.uuid4().hex[:8]}"


def is_run_id(value: Any) -> bool:
    """Whether ``value`` is a text in the form of a run id."""
    return isinstance(value, str) and RUN_ID_FORM.match(value) is not None


def run_id_for(config: Optional[Mapping[str, Any]]) -> str:
    """
    The run id of this run: ``config["run_id"]``.

    The worker that starts a run puts it there. Without one (an extractor
    called directly, as in a test) a new id is made here, so that the run
    still has one.

    Raises:
        ValueError: ``config["run_id"]`` is set but is not in the form of a
            run id (it can name a folder).
    """
    value = config.get("run_id") if config else None
    if value is None or value == "":
        return new_run_id()
    if not is_run_id(value):
        raise ValueError(f"Not a run id: {value!r}")
    return value
