"""
Qt model for cookies table.

Displays parsed cookies with filtering by browser and domain.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional

from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt
from app.common.gui_text import plain_tooltips

from core.database import add_container_texts, get_cookies, get_distinct_cookie_browsers, get_cookie_domains
from core.database import DatabaseManager
from core.logging import get_logger

logger = get_logger(__name__)

NO_EXPIRY_TOOLTIPS = {
    "Session": "Session cookie",
    "Unknown": "The expiry in the cookie file could not be read",
}


def no_expiry_text(row_data: Dict[str, Any]) -> str:
    """What stands for the expiry of a cookie that is stored without one.

    A cookie in Safari's file always has an expiry, so there it could not be
    read (#258). In the other browsers it is a session cookie.
    """
    return "Unknown" if row_data.get("browser") == "safari" else "Session"


class CookiesTableModel(QAbstractTableModel):
    """
    Qt model for cookies table.

    Displays parsed cookies extracted from browser databases.
    """

    # Column definitions
    COLUMNS = [
        "domain",
        "name",
        "value",
        "decrypted_value",
        "browser",
        "profile",
        "container",
        "is_secure",
        "is_httponly",
        "samesite",
        "expires_utc",
        "encrypted",
        "decrypt_status",
        "tags",
    ]

    HEADERS = [
        "Domain",
        "Name",
        "Value",
        "Decrypted Value",
        "Browser",
        "Profile",
        "Container",
        "Secure",
        "HttpOnly",
        "SameSite",
        "Expires",
        "Encrypted",
        "Decrypt",
        "Tags",
    ]

    # Column indexes
    COL_DOMAIN = 0
    COL_NAME = 1
    COL_VALUE = 2
    COL_DECRYPTED = 3
    COL_BROWSER = 4
    COL_PROFILE = 5
    COL_CONTAINER = 6
    COL_SECURE = 7
    COL_HTTPONLY = 8
    COL_SAMESITE = 9
    COL_EXPIRES = 10
    COL_ENCRYPTED = 11
    COL_DECRYPT = 12
    COL_TAGS = 13

    ARTIFACT_TYPE = "cookie"

    def __init__(
        self,
        db_manager: DatabaseManager,
        evidence_id: int,
        evidence_label: str,
        case_data=None,
        parent=None
    ):
        """
        Initialize cookies model.

        Args:
            db_manager: Database manager instance
            evidence_id: Evidence ID
            evidence_label: Evidence label for database path resolution
            parent: Parent widget
        """
        super().__init__(parent)
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.evidence_label = evidence_label
        self.case_data = case_data

        # Data storage
        self._rows: List[Dict[str, Any]] = []
        self._tag_map: Dict[int, str] = {}

        # Filters
        self._browser_filter: str = ""
        self._domain_filter: str = ""

    def load(self, browser_filter: str = "", domain_filter: str = "") -> None:
        """
        Load cookies from database with optional filters.

        Args:
            browser_filter: Browser name filter (empty = all)
            domain_filter: Domain substring filter (empty = all)
        """
        self._browser_filter = browser_filter
        self._domain_filter = domain_filter

        self.beginResetModel()
        try:
            evidence_db_path = self.db_manager.evidence_db_path(
                self.evidence_id, label=self.evidence_label
            )

            with sqlite3.connect(evidence_db_path) as conn:
                conn.row_factory = sqlite3.Row
                self._rows = get_cookies(
                    conn,
                    self.evidence_id,
                    browser=browser_filter or None,
                    domain=domain_filter or None,
                    limit=5000,
                )
                add_container_texts(conn, self.evidence_id, self._rows)
                self._refresh_tags()

            logger.debug(f"Loaded {len(self._rows)} cookies")

        except Exception as e:
            logger.error(f"Failed to load cookies: {e}", exc_info=True)
            self._rows = []
            self._tag_map = {}

        self.endResetModel()

    def _refresh_tags(self) -> None:
        """Refresh tag strings for current rows."""
        if not self.case_data:
            self._tag_map = {}
            return
        ids = [row.get("id") for row in self._rows if row.get("id") is not None]
        self._tag_map = self.case_data.get_tag_strings_for_artifacts(
            self.evidence_id,
            self.ARTIFACT_TYPE,
            ids,
        )

    def get_available_browsers(self) -> List[str]:
        """Get list of browsers that have cookies."""
        try:
            evidence_db_path = self.db_manager.evidence_db_path(
                self.evidence_id, label=self.evidence_label
            )
            with sqlite3.connect(evidence_db_path) as conn:
                conn.row_factory = sqlite3.Row
                return get_distinct_cookie_browsers(conn, self.evidence_id)
        except Exception as e:
            logger.error(f"Failed to get cookie browsers: {e}", exc_info=True)
            return []

    def get_encrypted_count(self) -> int:
        """Return count of encrypted cookies in current dataset."""
        return sum(1 for row in self._rows if row.get("encrypted"))

    def get_row_data(self, index: QModelIndex) -> Dict[str, Any]:
        """Get full row data for given index."""
        if not index.isValid() or not (0 <= index.row() < len(self._rows)):
            return {}
        return self._rows[index.row()]

    # Qt interface methods

    def rowCount(self, parent: QModelIndex = QModelIndex()) -> int:
        """Return number of rows."""
        if parent.isValid():
            return 0
        return len(self._rows)

    def columnCount(self, parent: QModelIndex = QModelIndex()) -> int:
        """Return number of columns."""
        return len(self.HEADERS)

    @plain_tooltips
    def data(self, index: QModelIndex, role: int = Qt.DisplayRole) -> Any:
        """Return data for given index and role."""
        if not index.isValid() or not (0 <= index.row() < len(self._rows)):
            return None

        row_data = self._rows[index.row()]
        col = index.column()

        if role == Qt.DisplayRole:
            if col == self.COL_DOMAIN:
                return row_data.get("domain", "")
            elif col == self.COL_NAME:
                return row_data.get("name") or ""
            elif col == self.COL_VALUE:
                value = row_data.get("value") or ""
                if not value and row_data.get("encrypted"):
                    blob = row_data.get("encrypted_value")
                    if blob and isinstance(blob, (bytes, bytearray)):
                        hex_str = blob.hex()
                        if len(hex_str) > 47:
                            return hex_str[:44] + "..."
                        return hex_str
                    return ""
                if len(value) > 50:
                    return value[:47] + "..."
                return value
            elif col == self.COL_DECRYPTED:
                dv = row_data.get("decrypted_value")
                if not dv:
                    return ""
                return dv[:47] + "..." if len(dv) > 50 else dv
            elif col == self.COL_BROWSER:
                return row_data.get("browser", "").capitalize()
            elif col == self.COL_PROFILE:
                return row_data.get("profile") or ""
            elif col == self.COL_CONTAINER:
                return row_data.get("container") or ""
            elif col == self.COL_SECURE:
                return "Yes" if row_data.get("is_secure") else "No"
            elif col == self.COL_HTTPONLY:
                return "Yes" if row_data.get("is_httponly") else "No"
            elif col == self.COL_SAMESITE:
                return row_data.get("samesite") or "unset"
            elif col == self.COL_EXPIRES:
                expires = row_data.get("expires_utc")
                if expires:
                    # Truncate to date only if long
                    return expires[:10] if len(expires) > 10 else expires
                return no_expiry_text(row_data)
            elif col == self.COL_ENCRYPTED:
                return "Yes" if row_data.get("encrypted") else "No"
            elif col == self.COL_DECRYPT:
                status = row_data.get("decrypt_status") or ""
                if status == "decrypted":
                    return "\U0001f513 Decrypted"
                elif status == "failed":
                    return "\u274c Failed"
                elif status == "no_key":
                    return "\U0001f512 No Key"
                elif status == "not_encrypted":
                    return "\u2014"  # em-dash: not applicable
                return ""  # NULL / not yet attempted
            elif col == self.COL_TAGS:
                return self._tag_map.get(row_data.get("id"), "") or ""

        elif role == Qt.ToolTipRole:
            if col == self.COL_VALUE:
                value = row_data.get("value", "")
                if not value and row_data.get("encrypted"):
                    blob = row_data.get("encrypted_value")
                    if blob and isinstance(blob, (bytes, bytearray)):
                        return blob.hex()
                return value
            elif col == self.COL_DECRYPTED:
                return row_data.get("decrypted_value") or ""
            elif col == self.COL_EXPIRES:
                return row_data.get("expires_utc") or NO_EXPIRY_TOOLTIPS[no_expiry_text(row_data)]
            elif col == self.COL_DECRYPT:
                status = row_data.get("decrypt_status") or ""
                if status == "decrypted":
                    return "Cookie value successfully decrypted"
                elif status == "failed":
                    return "Decryption failed"
                elif status == "no_key":
                    return "DPAPI master key not available"
                return ""
            elif col == self.COL_TAGS:
                return self._tag_map.get(row_data.get("id"), "") or ""

        elif role == Qt.TextAlignmentRole:
            if col in (self.COL_SECURE, self.COL_HTTPONLY, self.COL_ENCRYPTED, self.COL_DECRYPT):
                return Qt.AlignCenter

        return None

    def headerData(self, section: int, orientation, role: int = Qt.DisplayRole):
        """Return header data."""
        if orientation == Qt.Horizontal and role == Qt.DisplayRole:
            return self.HEADERS[section]
        return None
