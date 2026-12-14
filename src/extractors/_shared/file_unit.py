"""
The writes of one source file of an ingestion: all of them or none (#155).

An ingestion runs inside the ingestion frame: a ``commit()`` on the
evidence connection closes a unit, and a ``rollback()`` goes back to the
last one. The insert helpers of ``core.database.helpers`` commit on their
own, some after every batch, so a file whose third insert fails would keep
the rows of its first two.

``file_unit`` makes the writes of one file one unit (it is
``core.database.helpers.transactions.unit`` under the name extractors use).
Inside the block a ``commit()`` does nothing and a ``rollback()`` goes back
to the start of the block; when the block raises, every row the file wrote
is taken back and the error is raised again. The extractor catches it,
reports the file, and goes on with the next one:

    for file in files:
        try:
            with file_unit(evidence_conn) as conn:
                insert_rows_of(conn, file)
        except Exception as exc:
            callbacks.on_error(f"Failed to ingest {file.name}", str(exc))

Write through the connection the block gets. Outside the frame (a test that
calls an ingestion step with its own connection) the block is a unit all
the same and is committed when it ends.
"""
from __future__ import annotations

from core.database.helpers.transactions import unit as file_unit

__all__ = ["file_unit"]
