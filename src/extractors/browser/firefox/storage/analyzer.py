"""
Firefox Storage Value Analyzer

Analyzes LocalStorage and IndexedDB values to extract forensically valuable artifacts:
- URLs with timestamps
- Email addresses
- Authentication tokens (JWT, OAuth, session)
- User identifiers (tracking IDs, device IDs)

This module provides pure parsing functions that can be used during ingestion
to extract artifacts from raw storage values.

Removed deduplication for URLs and emails (forensic completeness)
        Tokens still deduplicated by hash (identical tokens have no additional forensic value)
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import string
import urllib.parse
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple, Union

from core.logging import get_logger

LOGGER = get_logger("extractors.browser.firefox.storage.analyzer")


# =============================================================================
# Data Classes
# =============================================================================

@dataclass
class ExtractedUrl:
    """A URL extracted from storage value."""
    url: str
    first_seen_utc: Optional[str] = None
    last_seen_utc: Optional[str] = None
    context: str = ""  # JSON path or key name
    source_key: str = ""  # Original storage key


@dataclass
class ExtractedEmail:
    """An email extracted from storage value."""
    email: str
    context: str = ""
    source_key: str = ""


@dataclass
class ExtractedToken:
    """An authentication token extracted from storage value."""
    token_type: str  # jwt, microsoft_oauth, oauth, session, api_key, unknown
    token_value: str
    token_hash: str  # SHA256 for deduplication

    # JWT claims (if parsed)
    issuer: Optional[str] = None
    subject: Optional[str] = None
    audience: Optional[str] = None
    issued_at_utc: Optional[str] = None
    expires_at_utc: Optional[str] = None

    # Associated data
    associated_email: Optional[str] = None
    associated_user_id: Optional[str] = None

    # Risk assessment
    risk_level: str = "medium"  # high, medium, low
    is_expired: bool = False

    # Context
    source_key: str = ""
    notes: str = ""


@dataclass
class ExtractedIdentifier:
    """A user/device/tracking identifier extracted from storage value."""
    identifier_type: str  # user_id, device_id, tracking_id, visitor_id, session_id, email
    identifier_name: str  # The field name (e.g., "muid", "web_id")
    identifier_value: str
    first_seen_utc: Optional[str] = None
    last_seen_utc: Optional[str] = None
    source_key: str = ""


Find = Union[ExtractedUrl, ExtractedEmail, ExtractedToken, ExtractedIdentifier]


@dataclass
class AnalysisResult:
    """Complete analysis result for a storage value."""
    urls: List[ExtractedUrl] = field(default_factory=list)
    emails: List[ExtractedEmail] = field(default_factory=list)
    tokens: List[ExtractedToken] = field(default_factory=list)
    identifiers: List[ExtractedIdentifier] = field(default_factory=list)

    def is_empty(self) -> bool:
        return not (self.urls or self.emails or self.tokens or self.identifiers)


# =============================================================================
# Regex Patterns
# =============================================================================

# URL patterns (handles URL-encoded too)
URL_PATTERN = re.compile(
    r'https?://[^\s"\'<>\]})\\,]+|'  # Standard URLs
    r'https?%3A%2F%2F[^\s"\'<>\]})\\,]+',  # URL-encoded
    re.IGNORECASE
)

# Email pattern, for a text that starts with an address. To search a text use
# ``find_emails``: this pattern starts again at every letter, which takes hours
# on a value of some MB without a break (a picture in base64)
EMAIL_PATTERN = re.compile(
    r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}',
    re.IGNORECASE
)
_EMAIL_DOMAIN = re.compile(r'[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}', re.IGNORECASE)
# What EMAIL_PATTERN takes before the @; the last four are letters to
# re.IGNORECASE
_EMAIL_NAME_CHARACTERS = string.ascii_letters + string.digits + '._%+-' + '\u0130\u0131\u017f\u212a'

# JWT (base64url encoded header starting with {"alg":...): what follows the
# header. ``find_jwt`` searches one, in one pass as ``find_emails``
_JWT_AFTER_HEADER = re.compile(r'\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*')
_BASE64URL_CHARACTERS = string.ascii_letters + string.digits + '_-'

# Microsoft OAuth tokens (EwA/EwB prefix)
MS_OAUTH_PATTERN = re.compile(r'Ew[AB][A-Za-z0-9+/=_-]{50,}')

# Generic long token pattern (for API keys, session tokens)
LONG_TOKEN_PATTERN = re.compile(r'[A-Za-z0-9_-]{64,}')

# UUID pattern
UUID_PATTERN = re.compile(
    r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}',
    re.IGNORECASE
)


# =============================================================================
# Timestamp Fields to Look For
# =============================================================================

# In this order: the first field with a time gives the time of an object. A set
# has another order in every run of the program
TIMESTAMP_FIELDS = (
    'time', 'timestamp', 'date', 'created', 'modified',
    'previousRequestTime', 'lastActiveTime', 'lastUpdated',
    'visitTime', 'accessTime', 'requestTime', 'expiration',
    'exp', 'iat', 'nbf', 'createdAt', 'updatedAt', 'lastUsed',
    'created_at', 'updated_at', 'last_used', 'expiresAt', 'issuedAt',
    'expires_at', 'issued_at', 'lastAccess', 'last_access',
)

URL_FIELDS = {
    'url', 'href', 'link', 'redirect', 'referrer', 'pageUrl', 'uri',
    'redirectUrl', 'returnUrl', 'callbackUrl', 'targetUrl', 'sourceUrl',
    'imageUrl', 'videoUrl', 'contentUrl', 'baseUrl', 'requestUrl',
}

EMAIL_FIELDS = {
    'email', 'mail', 'upn', 'userPrincipalName', 'user_email',
    'emailAddress', 'email_address', 'userEmail', 'account',
    'preferred_username', 'unique_name',
}

# Precomputed lowercase field sets for fast membership checks
URL_FIELDS_LOWER = {field.lower() for field in URL_FIELDS}
EMAIL_FIELDS_LOWER = {field.lower() for field in EMAIL_FIELDS}

IDENTIFIER_FIELDS = {
    # User IDs
    'user_id': 'user_id', 'userId': 'user_id', 'uid': 'user_id',
    'sub': 'user_id', 'subject': 'user_id', 'oid': 'user_id',
    # Device IDs
    'device_id': 'device_id', 'deviceId': 'device_id', 'did': 'device_id',
    'muid': 'device_id', 'mid': 'device_id', 'machine_id': 'device_id',
    # Tracking IDs
    'tracking_id': 'tracking_id', 'trackingId': 'tracking_id',
    '_ga': 'tracking_id', '_gid': 'tracking_id', 'ga_id': 'tracking_id',
    'web_id': 'tracking_id', 'webId': 'tracking_id',
    'visitor_id': 'visitor_id', 'visitorId': 'visitor_id',
    'client_id': 'tracking_id', 'clientId': 'tracking_id',
    # Session IDs
    'session_id': 'session_id', 'sessionId': 'session_id', 'sid': 'session_id',
}


# Firefox gives a site 5 MB of Local Storage. A longer text is not taken apart
# as JSON: the objects of one made for it take many times its size in memory
MAX_JSON_LENGTH = 5 * 1024 * 1024
# Characters kept of the key or the path in the context of a find
MAX_CONTEXT_LENGTH = 4096
# The longest URL Firefox takes (network.standard-url.max-length)
MAX_URL_LENGTH = 1024 * 1024
# The longest host name that is not ASCII: ``urllib.parse`` normalises it, and
# a Python without the fix of CVE-2026-3276 takes hours for a long one that is
# made for it. A real host name has at most 253 characters
MAX_HOST_LENGTH = 4096
_HOST = re.compile(r'https?://([^/?#]*)')
# ``urllib.parse`` keeps the last URLs and their parts; longer ones are not
# left there
_CACHED_URL_LENGTH = 8192
# Claims of a JSON Web Token that are read; a server takes some KB at most
MAX_CLAIMS_LENGTH = 64 * 1024
# What ``strptime`` could read as a date: most texts are none, and trying the
# formats takes long
_DATE_START = re.compile(r'\d{4}-\d{1,2}-[ \d]')


def find_emails(text: str) -> Iterator[str]:
    """What ``EMAIL_PATTERN`` finds in ``text``, in one pass over it."""
    start = 0
    while (at := text.find('@', start)) >= 0:
        name = text[start:at]
        begin = start + len(name.rstrip(_EMAIL_NAME_CHARACTERS))
        domain = _EMAIL_DOMAIN.match(text, at + 1) if begin < at else None
        start = domain.end() if domain else at + 1
        if domain:
            yield text[begin:start]


def find_jwt(text: str) -> Optional[str]:
    """The first JSON Web Token in ``text``, found in one pass over it."""
    start = 0
    while (dot := text.find('.eyJ', start)) >= 0:
        before = text[start:dot]
        header = before[len(before.rstrip(_BASE64URL_CHARACTERS)):]
        begin = header.find('eyJ')
        if 0 <= begin < len(header) - 3:
            rest = _JWT_AFTER_HEADER.match(text, dot)
            if rest:
                return header[begin:] + rest.group()
        start = dot + 1
    return None


def _cut_context(text: str) -> str:
    return text if len(text) <= MAX_CONTEXT_LENGTH else text[:MAX_CONTEXT_LENGTH]


# =============================================================================
# Storage Value Analyzer
# =============================================================================

class StorageValueAnalyzer:
    """Analyzes storage values to extract forensic artifacts."""

    def __init__(
        self,
        extract_urls: bool = True,
        extract_emails: bool = True,
        detect_tokens: bool = True,
        extract_identifiers: bool = True,
    ):
        self.extract_urls = extract_urls
        self.extract_emails = extract_emails
        self.detect_tokens = detect_tokens
        self.extract_identifiers = extract_identifiers

    def analyze_value(
        self,
        key: str,
        value: str,
        origin: str = "",
    ) -> AnalysisResult:
        """Analyze a storage key-value pair for forensic artifacts.

        Args:
            key: The storage key name
            value: The storage value (string)
            origin: The site origin (e.g., https://example.com)

        Returns:
            AnalysisResult with extracted artifacts

        Raises:
            ValueError, RecursionError: As ``finds``
        """
        result = AnalysisResult()
        for find in self.finds(key, value):
            if isinstance(find, ExtractedUrl):
                result.urls.append(find)
            elif isinstance(find, ExtractedEmail):
                result.emails.append(find)
            elif isinstance(find, ExtractedToken):
                result.tokens.append(find)
            else:
                result.identifiers.append(find)
        return result

    def finds(self, key: str, value: str) -> Iterator[Find]:
        """
        The artifacts of a value, one after the other: a value of some MB can
        hold very many.

        A token is given once per value: an identical one says nothing more.
        URLs, e-mail addresses and identifiers are all given, also one that
        the JSON fields and the search of the text both find: each place can
        matter (another context, time or key).

        Raises:
            ValueError, RecursionError: The value is JSON that cannot be
                taken apart (too long, nested too deep, a number of thousands
                of digits), or holds a URL that is too long. The first of
                them is raised at the end: what else is found is given before.
        """
        if not value:
            return

        errors: List[Exception] = []
        json_data = None
        try:
            json_data = self._load_json(value)
        except (ValueError, RecursionError) as error:
            errors.append(error)

        seen_tokens = set()
        for finds in (
            self._json_finds(key, json_data, errors),
            # Always: a search of the text, for what the fields do not give
            self._text_finds(key, value, errors),
        ):
            for find in finds:
                if isinstance(find, ExtractedToken):
                    if find.token_hash in seen_tokens:
                        continue
                    seen_tokens.add(find.token_hash)
                yield find

        if errors:
            raise errors[0]

    @staticmethod
    def _load_json(value: str) -> Any:
        """The JSON of a value; None for a text that is no JSON."""
        if len(value) > MAX_JSON_LENGTH:
            if value.lstrip()[:1] not in ('{', '['):
                return None
            raise ValueError(f"a text of {len(value)} characters is too long to be read as JSON")
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return None

    def _json_finds(self, key: str, data: Any, errors: List[Exception]) -> Iterator[Find]:
        """The artifacts in the fields of JSON data, in the order of the text."""
        # The objects and lists that are open, the innermost last
        open_items = [self._items(data, "")]
        while open_items:
            for path, name, item, parent, time_of in open_items[-1]:
                if isinstance(item, (dict, list)):
                    if not item:
                        continue
                    open_items.append(self._items(item, path))
                    break
                if parent is not None and isinstance(item, str):
                    yield from self._field_finds(key, path, name, item, parent, time_of, errors)
            else:
                open_items.pop()

    def _items(
        self, data: Any, path: str
    ) -> Iterator[Tuple[str, str, Any, Optional[Dict[str, Any]], Optional[Callable[[], Optional[str]]]]]:
        """Path, name and value of every item of an object or a list; for an
        object also the object itself and what gives its time. The time is
        looked for once, and only for an object with a find."""
        if isinstance(data, dict):
            time_of = lru_cache(maxsize=1)(lambda: self._find_timestamp_in_dict(data))
            for name, item in data.items():
                yield _cut_context(f"{path}.{name}" if path else name), name, item, data, time_of
        elif isinstance(data, list):
            for index, item in enumerate(data):
                yield _cut_context(f"{path}[{index}]"), "", item, None, None

    def _field_finds(
        self, key: str, path: str, name: str, value: str, data: Dict[str, Any],
        time_of: Callable[[], Optional[str]], errors: List[Exception],
    ) -> Iterator[Find]:
        """The artifacts in a text field ``name`` of the object ``data``."""
        name_lower = name.lower()
        # Check for URLs
        if self.extract_urls and name_lower in URL_FIELDS_LOWER:
            url = self._clean_url(value, errors)
            if url:
                yield ExtractedUrl(
                    url=url,
                    first_seen_utc=time_of(),
                    last_seen_utc=time_of(),
                    context=f"json:{path}",
                    source_key=key,
                )

        # Check for emails
        if self.extract_emails and name_lower in EMAIL_FIELDS_LOWER:
            if EMAIL_PATTERN.match(value):
                yield ExtractedEmail(
                    email=value.lower(),
                    context=f"json:{path}",
                    source_key=key,
                )

        # Check for identifiers
        if self.extract_identifiers and name in IDENTIFIER_FIELDS:
            yield ExtractedIdentifier(
                identifier_type=IDENTIFIER_FIELDS[name],
                identifier_name=name,
                identifier_value=value,
                first_seen_utc=time_of(),
                last_seen_utc=time_of(),
                source_key=key,
            )

        # Check for tokens
        if self.detect_tokens:
            token = self._detect_token(name, value, data, errors)
            if token:
                token.source_key = key
                yield token

    def _text_finds(self, key: str, value: str, errors: List[Exception]) -> Iterator[Find]:
        """The artifacts a search of the text finds."""
        context = f"regex:key={_cut_context(key)}"

        # Extract URLs
        if self.extract_urls:
            # Fast pre-checks to avoid expensive regex scans on long strings
            if (
                "http" in value
                or "HTTP" in value
                or "%3A%2F%2F" in value
                or "%3a%2f%2f" in value
            ):
                for match in URL_PATTERN.finditer(value):
                    url = self._clean_url(match.group(), errors)
                    if url:
                        # Try to find a nearby timestamp
                        timestamp = self._find_nearby_timestamp(value, match.start())
                        yield ExtractedUrl(
                            url=url,
                            first_seen_utc=timestamp,
                            last_seen_utc=timestamp,
                            context=context,
                            source_key=key,
                        )

        # Extract emails
        if self.extract_emails:
            for found in find_emails(value):
                email = found.lower()
                # Filter out common false positives
                if not self._is_false_positive_email(email):
                    yield ExtractedEmail(
                        email=email,
                        context=context,
                        source_key=key,
                    )

        # Detect tokens based on key name patterns
        if self.detect_tokens:
            key_lower = key.lower()
            is_token_key = any(kw in key_lower for kw in [
                'token', 'auth', 'session', 'jwt', 'oauth', 'access', 'refresh',
                'credential', 'secret', 'apikey', 'api_key', 'bearer',
            ])

            if is_token_key:
                token = self._detect_token(key, value, {}, errors)
                if token:
                    token.source_key = key
                    yield token

    def _find_timestamp_in_dict(self, data: Dict[str, Any]) -> Optional[str]:
        """Find and parse a timestamp from a dictionary."""
        in_lower_case: Dict[str, List[str]] = {}
        for name in data:
            in_lower_case.setdefault(name.lower(), []).append(name)
        for field in TIMESTAMP_FIELDS:
            # The field as it is written, then in any case
            for name in sorted(in_lower_case.get(field.lower(), ()), key=lambda name: name != field):
                ts = self._parse_timestamp(data[name])
                if ts:
                    return ts
        return None

    def _find_nearby_timestamp(self, value: str, position: int) -> Optional[str]:
        """Try to find a timestamp near the given position in a string."""
        # Look for Unix milliseconds (13 digits) or seconds (10 digits)
        # within ~200 chars of the position
        start = max(0, position - 200)
        end = min(len(value), position + 200)
        window = value[start:end]

        # Look for numbers that could be timestamps
        for match in re.finditer(r'\b(\d{13})\b', window):
            ts = self._parse_timestamp(int(match.group(1)))
            if ts:
                return ts

        for match in re.finditer(r'\b(\d{10})\b', window):
            ts = self._parse_timestamp(int(match.group(1)))
            if ts:
                return ts

        # Look for ISO 8601 dates
        iso_pattern = r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}'
        match = re.search(iso_pattern, window)
        if match:
            return self._parse_timestamp(match.group())

        return None

    def _parse_timestamp(self, value: Any) -> Optional[str]:
        """Parse various timestamp formats to ISO 8601 UTC."""
        if value is None:
            return None

        try:
            if isinstance(value, str):
                # ISO 8601 format
                if _DATE_START.match(value):
                    if 'T' in value or 't' in value:
                        formats = ['%Y-%m-%dT%H:%M:%S.%f' if '.' in value else '%Y-%m-%dT%H:%M:%S']
                    else:
                        formats = ['%Y-%m-%d %H:%M:%S', '%Y-%m-%d']
                    for fmt in formats:
                        try:
                            dt = datetime.strptime(value.replace('+00:00', 'Z').rstrip('Z'), fmt)
                            return dt.replace(tzinfo=timezone.utc).isoformat()
                        except ValueError:
                            continue

                # Try as numeric string
                try:
                    value = int(value)
                except ValueError:
                    try:
                        value = float(value)
                    except ValueError:
                        return None

            if isinstance(value, (int, float)):
                # Determine if milliseconds or seconds
                if value > 1e12:  # Milliseconds
                    dt = datetime.fromtimestamp(value / 1000, tz=timezone.utc)
                elif value > 1e9:  # Seconds
                    dt = datetime.fromtimestamp(value, tz=timezone.utc)
                else:
                    return None

                # Sanity check: should be between 2000 and 2050
                if 2000 <= dt.year <= 2050:
                    return dt.isoformat()

        except (OSError, OverflowError, ValueError):
            pass

        return None

    def _clean_url(self, url: str, errors: List[Exception]) -> Optional[str]:
        """Clean and validate a URL. One that is too long goes into ``errors``."""
        if not url:
            return None

        encoded = '%3A%2F%2F' in url or '%3a%2f%2f' in url
        if len(url) > MAX_URL_LENGTH:
            if encoded or url.startswith(('http://', 'https://')):
                errors.append(ValueError(f"a URL of {len(url)} characters is too long"))
            return None

        # URL decode if needed
        if encoded:
            url = urllib.parse.unquote(url)

        # Basic validation
        if not url.startswith(('http://', 'https://')):
            return None

        host = _HOST.match(url).group(1)
        if len(host) > MAX_HOST_LENGTH and not host.isascii():
            errors.append(ValueError(f"a URL with a host name of {len(host)} characters"))
            return None

        # Remove trailing garbage
        url = url.rstrip('.,;:!?)]\'"')

        # Check for valid structure
        try:
            parsed = urllib.parse.urlparse(url)
            if not parsed.netloc:
                return None
            # Reconstruct clean URL
            return urllib.parse.urlunparse(parsed)
        except Exception:
            return None
        finally:
            if len(url) > _CACHED_URL_LENGTH:
                urllib.parse.clear_cache()

    def _is_false_positive_email(self, email: str) -> bool:
        """Check if an email is likely a false positive."""
        # Common false positives
        false_positives = {
            'example@example.com',
            'user@example.com',
            'test@test.com',
            'noreply@',
            '@example.',
            '@localhost',
        }

        email_lower = email.lower()
        for fp in false_positives:
            if fp in email_lower:
                return True

        # Too short domain
        parts = email.split('@')
        if len(parts) == 2 and len(parts[1]) < 4:
            return True

        return False

    def _detect_token(
        self,
        key: str,
        value: str,
        context_data: Dict[str, Any],
        errors: List[Exception],
    ) -> Optional[ExtractedToken]:
        """Detect and parse authentication tokens. Claims that are too long
        go into ``errors``."""
        if not value or len(value) < 20:
            return None

        token_type = None
        risk_level = "medium"
        issuer = None
        subject = None
        audience = None
        issued_at = None
        expires_at = None
        associated_email = None
        associated_user_id = None
        is_expired = False
        notes = ""

        # JWT detection
        jwt_token = find_jwt(value)
        if jwt_token:
            token_type = "jwt"
            risk_level = "high"

            # Try to decode JWT claims (without verification)
            claims = self._decode_jwt_claims(jwt_token)
            if claims is None and len(jwt_token.split('.', 2)[1]) > MAX_CLAIMS_LENGTH:
                notes = "claims not read: they are too long"
                errors.append(ValueError("the claims of a token are too long"))
            if claims:
                issuer = claims.get('iss')
                subject = claims.get('sub')
                audience = claims.get('aud')
                if isinstance(audience, list):
                    audience = ', '.join(map(str, audience))

                if 'iat' in claims:
                    issued_at = self._parse_timestamp(claims['iat'])
                if 'exp' in claims:
                    expires_at = self._parse_timestamp(claims['exp'])
                    # Check if expired
                    if expires_at:
                        try:
                            exp_dt = datetime.fromisoformat(expires_at.replace('Z', '+00:00'))
                            is_expired = exp_dt < datetime.now(timezone.utc)
                        except Exception:
                            pass

                # Extract email from common claims
                associated_email = (
                    claims.get('email') or
                    claims.get('upn') or
                    claims.get('preferred_username') or
                    claims.get('unique_name')
                )
                associated_user_id = claims.get('sub') or claims.get('oid')

        # Microsoft OAuth detection
        elif MS_OAUTH_PATTERN.search(value):
            token_type = "microsoft_oauth"
            risk_level = "high"
            notes = "Microsoft OAuth access/refresh token"

            # Try to get associated email from context
            if context_data:
                associated_email = (
                    context_data.get('email') or
                    context_data.get('upn') or
                    context_data.get('userPrincipalName')
                )

        # Key-based detection
        elif any(kw in key.lower() for kw in ['token', 'auth', 'session', 'bearer', 'access', 'refresh']):
            # Check if it looks like a token (long alphanumeric)
            if LONG_TOKEN_PATTERN.match(value) or len(value) > 32:
                if 'refresh' in key.lower():
                    token_type = "refresh_token"
                    risk_level = "high"
                elif 'access' in key.lower():
                    token_type = "access_token"
                    risk_level = "high"
                elif 'session' in key.lower():
                    token_type = "session"
                    risk_level = "medium"
                else:
                    token_type = "unknown"
                    risk_level = "low"

        if not token_type:
            return None

        # Generate hash for deduplication
        # (JSON can hold half a surrogate pair)
        token_hash = hashlib.sha256(value.encode('utf-8', 'surrogatepass')).hexdigest()

        return ExtractedToken(
            token_type=token_type,
            token_value=value,
            token_hash=token_hash,
            issuer=issuer,
            subject=subject,
            audience=audience,
            issued_at_utc=issued_at,
            expires_at_utc=expires_at,
            associated_email=associated_email,
            associated_user_id=associated_user_id,
            risk_level=risk_level,
            is_expired=is_expired,
            notes=notes,
        )

    def _decode_jwt_claims(self, token: str) -> Optional[Dict[str, Any]]:
        """Decode JWT payload without verification."""
        try:
            parts = token.split('.')
            if len(parts) < 2:
                return None

            # Decode payload (second part)
            payload = parts[1]
            if len(payload) > MAX_CLAIMS_LENGTH:
                return None
            # Add padding if needed
            padding = 4 - len(payload) % 4
            if padding != 4:
                payload += '=' * padding

            # Replace URL-safe chars
            payload = payload.replace('-', '+').replace('_', '/')

            decoded = base64.b64decode(payload)
            claims = json.loads(decoded)
            return claims if isinstance(claims, dict) else None
        except Exception:
            return None
