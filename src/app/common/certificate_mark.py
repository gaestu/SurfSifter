"""
The mark of a page that was opened although its certificate is not trusted.

The Sandbox Viewer can open such a page after the investigator answers its
question with "Open anyway" (issue #184). The viewer, the dialog that saves a
screenshot and the Screenshots tab name the state with the same words. The
report has its own texts (``reports.locales``).
"""
from __future__ import annotations

from typing import Any

__all__ = [
    "CERTIFICATE_NOT_VERIFIED",
    "CERTIFICATE_NOT_VERIFIED_SENTENCE",
    "certificate_mark",
]

CERTIFICATE_NOT_VERIFIED = "Certificate not verified"

CERTIFICATE_NOT_VERIFIED_SENTENCE = (
    "The page was opened although its certificate is not trusted: "
    "it may not come from the host in the URL."
)


def certificate_mark(tls_verified: Any) -> str:
    """The mark for the ``tls_verified`` value of a screenshot row.

    "Certificate not verified" for 0. Empty for 1 (verified) and for None
    (no certificate, or not known).
    """
    if tls_verified is None:
        return ""
    return "" if int(tls_verified) else CERTIFICATE_NOT_VERIFIED
