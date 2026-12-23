"""
The search of the stored values of one file for URLs, e-mail addresses, tokens
and identifiers, and the writing of what it finds.

A value that cannot be searched, or finds that cannot be written, cost no
stored row: they are counted in the ``UnreadParts`` of the file (#233).
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Tuple

from core.database.helpers.sql_utils import bindable_record
from extractors._shared.file_unit import file_unit
from extractors._shared.unread_parts import TextLimit, UnreadParts

from .analyzer import ExtractedEmail, ExtractedToken, ExtractedUrl, Find, StorageValueAnalyzer

__all__ = ["ValueSearch"]

# Finds kept in memory: a value of some MB can hold very many
FINDS_PER_BATCH = 10_000
# Characters kept of a token. The value of a key with a name such as
# "session" is taken as a token as a whole, whatever its length
MAX_TOKEN_LENGTH = 4096
# What the row of a find takes beside its own texts, for ``TextLimit``: a text
# of a few MB can hold a million short addresses
_ROW_SIZE = 400
# What the finds of one value may still take when the limit of the file is
# used up: one site full of addresses must not cost the finds of the others
_SHARE_OF_VALUE = 64 * 1024

_PART = "URLs, e-mail addresses, tokens and identifiers in the values"


class ValueSearch:
    """
    Searches the values of one file.

    Args:
        conn: Evidence database, inside the ``file_unit`` of the file
        evidence_id: Evidence of the rows
        insert: Table -> its insert helper (``insert_urls`` and so on)
        analyzer: Searches one value
        loc: Manifest entry of the file
        copy_path: Its copy in the case folder
        run_id: Run of the extraction
        storage_type: ``local_storage`` or ``indexeddb``
        discovered_by: Of the URLs and e-mail addresses
        unread: Takes what could not be searched or written
    """

    def __init__(
        self,
        conn: Any,
        evidence_id: int,
        insert: Mapping[str, Callable[..., int]],
        analyzer: StorageValueAnalyzer,
        *,
        loc: Dict[str, Any],
        copy_path: Path,
        run_id: str,
        storage_type: str,
        discovered_by: str,
        unread: UnreadParts,
    ) -> None:
        self._conn = conn
        self._evidence_id = evidence_id
        self._insert = insert
        self._analyzer = analyzer
        self._unread = unread
        # Every find has a row, with the key of its value
        size = copy_path.stat().st_size
        self._limit = TextLimit(size)
        self._reserve = TextLimit(size)
        self._found_in_file = {
            "discovered_by": discovered_by, "source_path": loc.get("logical_path"), "run_id": run_id,
        }
        self._stored_in_file = {
            "run_id": run_id, "browser": loc.get("browser", "firefox"), "profile": loc.get("profile", ""),
            "storage_type": storage_type, "source_path": loc.get("logical_path"),
        }
        self._waiting: Dict[str, List[Dict[str, Any]]] = {}
        # Table -> rows written
        self.written: Counter = Counter()

    def search(self, key: str, value: str, origin: str) -> None:
        """Search one value. What is found before an error is kept."""
        share = _SHARE_OF_VALUE
        try:
            for find in self._analyzer.finds(key, value):
                table, common, record = self._record(find, key, origin)
                record = bindable_record({**common, **record})
                size = _ROW_SIZE + sum(len(text) for text in record.values() if isinstance(text, str))
                try:
                    self._limit.take_size(size)
                except ValueError:
                    if size > share:
                        raise
                    self._reserve.take_size(size)
                    share -= size
                self._waiting.setdefault(table, []).append(record)
                if len(self._waiting[table]) >= FINDS_PER_BATCH:
                    self._write(table)
        except Exception as error:
            self._unread.rows(_PART, "value(s)").add(error)

    def finish(self) -> None:
        """Write what is still in memory."""
        for table in list(self._waiting):
            self._write(table)

    def _write(self, table: str) -> None:
        records = self._waiting.pop(table)
        try:
            # An error takes back this batch only
            with file_unit(self._conn) as conn:
                changed = self._insert[table](conn, self._evidence_id, records)
            # An identifier that is there already is not written again; for the
            # URLs the changes of their search index are counted too
            self.written[table] += min(changed, len(records))
        except Exception as error:
            self._unread.add(f"{len(records)} row(s) for the table {table}", error)

    def _record(self, find: Find, key: str, origin: str) -> Tuple[str, Dict[str, Any], Dict[str, Any]]:
        """The table of a find, what all finds of the file say, and the find."""
        if isinstance(find, ExtractedUrl):
            return "urls", self._found_in_file, {
                "url": find.url,
                "first_seen_utc": find.first_seen_utc,
                "last_seen_utc": find.last_seen_utc,
                "context": find.context,
            }
        if isinstance(find, ExtractedEmail):
            return "emails", self._found_in_file, {"email": find.email, "context": find.context}
        if isinstance(find, ExtractedToken):
            value, notes = find.token_value, find.notes
            if len(value) > MAX_TOKEN_LENGTH:
                notes = "; ".join(filter(None, [notes, f"cut to {MAX_TOKEN_LENGTH} of {len(value)} characters"]))
                value = value[:MAX_TOKEN_LENGTH]
            return "storage_tokens", self._stored_in_file, {
                "origin": origin,
                "storage_key": key,
                "token_type": find.token_type,
                "token_value": value,
                "token_hash": find.token_hash,
                "issuer": find.issuer,
                "subject": find.subject,
                "audience": find.audience,
                "associated_email": find.associated_email,
                "associated_user_id": find.associated_user_id,
                "issued_at_utc": find.issued_at_utc,
                "expires_at_utc": find.expires_at_utc,
                "risk_level": find.risk_level,
                "is_expired": 1 if find.is_expired else 0,
                "notes": notes,
            }
        return "storage_identifiers", self._stored_in_file, {
            "origin": origin,
            "storage_key": key,
            "identifier_type": find.identifier_type,
            "identifier_name": find.identifier_name,
            "identifier_value": find.identifier_value,
            "first_seen_utc": find.first_seen_utc,
            "last_seen_utc": find.last_seen_utc,
        }
