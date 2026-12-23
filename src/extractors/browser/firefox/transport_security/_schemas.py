"""
Firefox Transport Security schema definitions.

This module defines known formats, entry types, and state values for
Firefox SiteSecurityServiceState.txt parsing.

Firefox Format:
    <host>[^<origin attributes>]:<type>\t<score>\t<last_access>\t<expiry_ms>,<state>,<include_subdomains>

- host: cleartext domain name (HIGH forensic value - unlike Chromium hashing)
- origin attributes: a non-default OriginAttributes suffix, URL-encoded
  ('^partitionKey=%28https%2Cnews.example%29', '^firstPartyDomain=...').
  Firefox splits it from the host at the last '^'; a ':' in a value is
  written as '+', so the type is split at the last ':'. Each host + suffix
  + type is its own entry in Firefox.
- type: entry type ('HSTS'; older versions also 'HPKP')
- score: internal scoring value (not forensically significant)
- last_access: days since Unix epoch (PRTime / 86400000000)
- expiry_ms: milliseconds since Unix epoch
- state: 0=SecurityPropertyUnset, 1=SecurityPropertySet (active),
  2=SecurityPropertyKnockout (removed), 3=SecurityPropertyNegative (older Firefox versions)
- include_subdomains: 0 or 1

Initial schema file extraction from extractor.py
"""

from __future__ import annotations

from typing import Dict, Set

# =============================================================================
# Entry Type Constants
# =============================================================================

# Known entry types in SiteSecurityServiceState.txt
# Format: host:TYPE where TYPE is one of these
KNOWN_ENTRY_TYPES: Set[str] = {
    "HSTS",  # HTTP Strict Transport Security (most common)
    "HPKP",  # HTTP Public Key Pinning (older Firefox versions; data field adds the pins)
}

# Human-readable names for entry types
ENTRY_TYPE_NAMES: Dict[str, str] = {
    "HSTS": "HTTP Strict Transport Security",
    "HPKP": "HTTP Public Key Pinning",
}


# =============================================================================
# State Value Constants
# =============================================================================

# Known state values in the data field
# Source: enum SecurityPropertyState in
# https://searchfox.org/mozilla-central/source/security/manager/ssl/nsSiteSecurityService.h
KNOWN_STATE_VALUES: Dict[int, str] = {
    0: "SecurityPropertyUnset",     # No HSTS state for this domain
    1: "SecurityPropertySet",       # HSTS is active for this domain
    2: "SecurityPropertyKnockout",  # HSTS was explicitly removed
    3: "SecurityPropertyNegative",  # Site sent no HSTS header (older Firefox versions)
}

# Map state to mode string for hsts_entries table
STATE_TO_MODE: Dict[int, str] = {
    0: "unset",
    1: "force-https",  # Active HSTS
    2: "knockout",     # Removed
    3: "negative",
}


# =============================================================================
# File Format Constants
# =============================================================================

# Firefox stores last_access as days since Unix epoch
# PRTime is microseconds since epoch, divided by 86400000000 = days
PRTIME_DAYS_TO_SECONDS = 86400  # seconds per day

# Minimum number of tab-separated fields in a valid line
MIN_LINE_FIELDS = 4

# Numbers of comma-separated values in the data field: expiry, state and
# include_subdomains; Firefox 60 and later also write where the entry comes
# from (source)
EXPECTED_DATA_PARTS = (3, 4)


# =============================================================================
# Table Patterns for Warning Discovery
# =============================================================================

# Patterns to identify transport security related files
# Used when discovering unknown file formats
FILE_PATTERNS = [
    "SiteSecurityServiceState",
    "transport_security",
    "hsts",
]


# =============================================================================
# Warning Category Constants
# =============================================================================

# Category for extraction warnings
WARNING_CATEGORY = "text"  # Text file format

# Artifact type for warnings
WARNING_ARTIFACT_TYPE = "transport_security"
