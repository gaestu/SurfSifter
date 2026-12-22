"""
How the views show whether a download verified TLS certificates.

One place for the text of the state and for the sentence that says what
"verified" does not mean (#201): the Downloads feature and the Audit tab
read both from here. The appendix of the report has the sentence in
``reports.locales`` (``audit_tls_verified_note``).
"""
from __future__ import annotations

from typing import Any

TLS_COLUMN_TOOLTIP = (
    "'verified' means that the download run checked the TLS certificate of "
    "every https:// connection. It does not mean that a certificate was "
    "accepted or that the file came over TLS: a download whose certificate "
    "failed the check has the outcome 'Error' and a reason that starts with "
    "'TLS certificate not verified', and a download from an http:// address, "
    "also after a redirect, used a connection without a certificate."
)


def tls_state_text(tls_verified: Any) -> str:
    """
    Whether the run of a download verified TLS certificates (its setting),
    as the views show it: "verified", "not verified", or "–" where it is not
    known (a row written before #183, or a download that has not run).
    """
    if tls_verified is None:
        return "–"
    return "verified" if int(tls_verified) else "not verified"
