"""
Local times of a Windows system and their UTC (#187).

Windows writes some registry times in the local time of the system, not in
UTC: ``DateCreated`` and ``DateLastConnected`` of the network profiles
(``SOFTWARE\\Microsoft\\Windows NT\\CurrentVersion\\NetworkList\\Profiles``)
are SYSTEMTIME structures in local time, with daylight saving time. The
parser stores such a time as it was read (``timestamp_local``). This module
works out its UTC with the time zone rules stored in the evidence itself, the
rules Windows used to write the time:

- the SYSTEM hive: ``Select\\Current`` names the control set, and its
  ``Control\\TimeZoneInformation`` names the zone (``TimeZoneKeyName``) and
  holds ``Bias``, ``StandardBias``, ``DaylightBias``, ``StandardStart``,
  ``DaylightStart`` and ``DynamicDaylightTimeDisabled``;
- the SOFTWARE hive: ``Microsoft\\Windows NT\\CurrentVersion\\Time Zones\\
  <TimeZoneKeyName>`` holds the rule of the zone (``TZI``, a
  ``REG_TZI_FORMAT``) and its ``Dynamic DST`` the rule of each year from
  ``FirstEntry`` to ``LastEntry`` (a ``REG_TZI_FORMAT`` per year).

The dates of the transitions are read from ``TZI`` and ``Dynamic DST`` only.
``StandardStart`` and ``DaylightStart`` of ``TimeZoneInformation`` are not
laid out as the SYSTEMTIME of ``TIME_ZONE_INFORMATION`` on real systems: for
the last Sunday of October at 03:00 they hold ``00 00 0a 00 05 00 03 00 00
00 …`` (month, week, hour), where ``TZI`` holds ``00 00 0a 00 00 00 05 00 03
00 …`` (month, day of the week, week, hour). Of these two values only the
month is used, which is the second WORD in both: a month of 0 means the
system does not use daylight saving time ("Adjust for daylight saving time
automatically" turned off, ``DynamicDaylightTimeDisabled`` set), and the
UTC is then ``local time + Bias + StandardBias``. With ``Dynamic DST`` on, a
month of 0 is a zone without daylight saving time today, whose
``Dynamic DST`` may hold earlier years with it: its rule of the year is used.
The biases and the months of ``TimeZoneInformation`` must agree with
``TZI``.

The rule of a year is the ``Dynamic DST`` entry of that year (the first entry
before ``FirstEntry``, the last after ``LastEntry``), or ``TZI`` when the
zone has no ``Dynamic DST`` or ``DynamicDaylightTimeDisabled`` is set.
``UTC = local time + Bias + StandardBias`` in standard time and ``+ Bias +
DaylightBias`` in daylight saving time (minutes).

No UTC is worked out (``timestamp_utc_missing`` says why) when:

- no SYSTEM hive of the same system was exported, or it has no readable
  ``TimeZoneInformation`` (``time_zone_unknown``);
- the rule of the year cannot be used: the zone has no name or no readable
  ``TZI`` in the SOFTWARE hive of the same system, ``TZI`` does not agree
  with ``TimeZoneInformation``, a value is out of range (also an offset of
  more than a day), a year is missing between ``FirstEntry`` and
  ``LastEntry``, or a transition has an absolute date (``wYear`` not 0)
  (``rule_unreadable``);
- the local time lies in the hour that occurs twice when daylight saving time
  ends (``repeated_hour``) or in the hour that is skipped when it starts
  (``skipped_hour``).

The UTC is worked out with the time zone the system had when it was
acquired. A system whose time zone was changed later (a journey, a new
setting) wrote its earlier times in another zone; the record therefore says
which rule was used and from which key it was read.

Nothing here uses the clock: the same hives give the same values.
"""

from __future__ import annotations

import calendar
import json
import struct
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from core.logging import get_logger
from .names import iter_named_values

LOGGER = get_logger("extractors.system.registry.local_time")

# Indicators whose value is a time in the local time of the system
LOCAL_TIME_INDICATORS = frozenset({
    "network:profile_created",
    "network:profile_last_connected",
})

# What ``timestamp_local`` is
READ_AS_LOCAL = "local_time_of_system"

# Reasons for a missing UTC (``timestamp_utc_missing``)
TIME_ZONE_UNKNOWN = "time_zone_unknown"
RULE_UNREADABLE = "rule_unreadable"
REPEATED_HOUR = "repeated_hour"
SKIPPED_HOUR = "skipped_hour"

_MISSING_TEXT = {
    TIME_ZONE_UNKNOWN: "time zone unknown",
    RULE_UNREADABLE: "time zone rule not readable",
    REPEATED_HOUR: "hour repeated at the end of daylight saving time",
    SKIPPED_HOUR: "hour skipped at the start of daylight saving time",
}

_TIME_ZONES_KEY = "Microsoft\\Windows NT\\CurrentVersion\\Time Zones"
_TEXT_FORMAT = "%Y-%m-%d %H:%M:%S"
_MAX_OFFSET_MINUTES = 24 * 60
_NO_DATE = (0,) * 8

# Names of the rules (``time_zone_rule``)
RULE_NO_DAYLIGHT_TIME = "TimeZoneInformation (no daylight saving time)"
RULE_TZI = "TZI"


class RuleUnreadable(ValueError):
    """A time zone rule that cannot be used for a year."""


# =============================================================================
# Rules
# =============================================================================

@dataclass(frozen=True)
class ZoneRule:
    """One ``TIME_ZONE_INFORMATION`` rule (biases in minutes).

    ``standard_date`` and ``daylight_date`` are the 8 WORDs of a SYSTEMTIME:
    year, month, day of the week, day (the week of the month, 5 = last),
    hour, minute, second, milliseconds. A month of 0 in either means the
    rule has no daylight saving time.
    """

    bias: int
    standard_bias: int
    daylight_bias: int
    standard_date: Tuple[int, ...]
    daylight_date: Tuple[int, ...]

    @property
    def has_daylight_time(self) -> bool:
        return self.standard_date[1] != 0 and self.daylight_date[1] != 0


@dataclass(frozen=True)
class TimeZoneRules:
    """The time zone rules of one system, as stored in its hives.

    ``unusable`` names why no rule can be used (the rules are still recorded
    with the zone's name).
    """

    key_name: Optional[str]
    static_rule: Optional[ZoneRule]
    static_name: str
    static_source: str
    dynamic_disabled: bool = False
    dynamic_rules: Dict[int, ZoneRule] = field(default_factory=dict)
    dynamic_first: Optional[int] = None
    dynamic_last: Optional[int] = None
    dynamic_source: Optional[str] = None
    unusable: Optional[str] = None

    def rule_for_year(self, year: int) -> Tuple[ZoneRule, str, str]:
        """Return the rule of ``year``, its name and the key it was read from.

        Raises:
            RuleUnreadable: no rule can be used, or the ``Dynamic DST`` of
                the zone has no entry for a year between its first and its
                last entry
        """
        if self.unusable or self.static_rule is None:
            raise RuleUnreadable(self.unusable or "no rule")
        if (
            self.dynamic_disabled
            or self.dynamic_source is None
            or self.dynamic_first is None
            or self.dynamic_last is None
        ):
            return self.static_rule, self.static_name, self.static_source
        entry_year = min(max(year, self.dynamic_first), self.dynamic_last)
        rule = self.dynamic_rules.get(entry_year)
        if rule is None:
            raise RuleUnreadable(f"Dynamic DST has no entry for {entry_year}")
        return rule, f"Dynamic DST {entry_year}", self.dynamic_source


def _signed32(value: int) -> int:
    value &= 0xFFFFFFFF
    return value - 0x100000000 if value >= 0x80000000 else value


def parse_tzi(data: Any) -> ZoneRule:
    """Read a ``REG_TZI_FORMAT`` (44 bytes): Bias, StandardBias, DaylightBias,
    StandardDate, DaylightDate."""
    if not isinstance(data, bytes) or len(data) != 44:
        raise RuleUnreadable("TZI value is not 44 bytes")
    words = struct.unpack("<3l16H", data)
    return ZoneRule(
        bias=words[0],
        standard_bias=words[1],
        daylight_bias=words[2],
        standard_date=tuple(words[3:11]),
        daylight_date=tuple(words[11:19]),
    )


def _text(value: Any) -> Optional[str]:
    if isinstance(value, bytes):
        from .parser import coerce_reg_string

        value = coerce_reg_string(value)
    if not isinstance(value, str):
        return None
    text = value.split("\x00", 1)[0].strip()
    return text or None


def _month_of(data: Any) -> int:
    """The month (second WORD) of ``StandardStart`` / ``DaylightStart``."""
    if not isinstance(data, bytes) or len(data) != 16:
        raise RuleUnreadable("transition date is not 16 bytes")
    return struct.unpack_from("<H", data, 2)[0]


def rules_from_values(
    tz_values: Dict[str, Any],
    tz_source: str,
    tzi: Any = None,
    tzi_source: Optional[str] = None,
    dynamic_values: Optional[Dict[str, Any]] = None,
    dynamic_source: Optional[str] = None,
) -> Optional[TimeZoneRules]:
    """Build the rules of a system from the values read from its hives.

    ``tz_values`` are the values of ``TimeZoneInformation`` by lower-case
    name; ``tzi`` the ``TZI`` value of the zone (None if not read);
    ``dynamic_values`` the values of its ``Dynamic DST`` (None if not read).
    Returns None when ``TimeZoneInformation`` has no readable biases and
    transition months.
    """
    try:
        bias = _signed32(tz_values["bias"])
        standard_bias = _signed32(tz_values["standardbias"])
        daylight_bias = _signed32(tz_values["daylightbias"])
        months = (_month_of(tz_values["standardstart"]), _month_of(tz_values["daylightstart"]))
    except (KeyError, TypeError, RuleUnreadable) as exc:
        LOGGER.info("No readable time zone in %s: %s", tz_source, exc)
        return None
    key_name = _text(tz_values.get("timezonekeyname"))
    disabled = tz_values.get("dynamicdaylighttimedisabled")
    dynamic_disabled = isinstance(disabled, int) and disabled != 0

    if 0 in months and dynamic_disabled:
        # "Adjust for daylight saving time automatically" turned off: no
        # daylight saving time, the transition dates are not needed. (A
        # month of 0 with Dynamic DST on is a zone without daylight saving
        # time today; its Dynamic DST may hold earlier years with it.)
        return TimeZoneRules(
            key_name=key_name,
            static_rule=ZoneRule(bias, standard_bias, daylight_bias, _NO_DATE, _NO_DATE),
            static_name=RULE_NO_DAYLIGHT_TIME,
            static_source=tz_source,
            dynamic_disabled=True,
        )

    def unusable(reason: str) -> TimeZoneRules:
        LOGGER.info("Time zone rule of %s not usable: %s", tz_source, reason)
        return TimeZoneRules(
            key_name=key_name, static_rule=None, static_name=RULE_TZI,
            static_source=tzi_source or tz_source, unusable=reason,
        )

    if not key_name:
        return unusable("no TimeZoneKeyName")
    if tzi is None:
        return unusable("no TZI of the zone")
    try:
        static_rule = parse_tzi(tzi)
    except RuleUnreadable as exc:
        return unusable(str(exc))
    agrees = (
        (static_rule.standard_date[1], static_rule.daylight_date[1]) == months
        and (static_rule.bias, static_rule.standard_bias) == (bias, standard_bias)
        # The daylight bias of a zone without daylight saving time is not used
        and (0 in months or static_rule.daylight_bias == daylight_bias)
    )
    if not agrees:
        return unusable("TZI does not agree with TimeZoneInformation")

    rules = TimeZoneRules(
        key_name=key_name,
        static_rule=static_rule,
        static_name=RULE_TZI,
        static_source=tzi_source or "",
        dynamic_disabled=dynamic_disabled,
    )
    if dynamic_disabled or dynamic_values is None:
        return rules
    first, last = dynamic_values.get("firstentry"), dynamic_values.get("lastentry")
    if not isinstance(first, int) or not isinstance(last, int) or first > last:
        LOGGER.info("Dynamic DST of %s has no usable FirstEntry/LastEntry", key_name)
        return rules
    dynamic_rules: Dict[int, ZoneRule] = {}
    for name, data in dynamic_values.items():
        if name.isdigit():
            try:
                dynamic_rules[int(name)] = parse_tzi(data)
            except RuleUnreadable as exc:
                LOGGER.info("Dynamic DST %s of %s not readable: %s", name, key_name, exc)
    return TimeZoneRules(
        key_name=key_name,
        static_rule=static_rule,
        static_name=RULE_TZI,
        static_source=rules.static_source,
        dynamic_disabled=False,
        dynamic_rules=dynamic_rules,
        dynamic_first=first,
        dynamic_last=last,
        dynamic_source=dynamic_source,
    )


def _values_of(key) -> Dict[str, Any]:
    """The values of ``key`` by lower-case name, data untrimmed."""
    values: Dict[str, Any] = {}
    for val, name in iter_named_values(key, trim_values=False):
        values.setdefault(str(name).lower(), val.value)
    return values


def _current_control_set(system_hive) -> str:
    from .parser import _get_key_robust

    try:
        current = _values_of(_get_key_robust(system_hive, "Select")).get("current")
        if isinstance(current, int) and 0 < current < 1000:
            return f"ControlSet{current:03d}"
    except Exception as exc:  # no Select key: the control set of the rules
        LOGGER.debug("No Select\\Current in SYSTEM hive: %s", exc)
    return "ControlSet001"


def read_time_zone_rules(system_hive_path: Path, software_hive_path: Optional[Path]) -> Optional[TimeZoneRules]:
    """Read the time zone rules of a system from its exported hives.

    Returns None when the SYSTEM hive has no readable ``TimeZoneInformation``.
    A ``Dynamic DST`` that cannot be read is left out (``TZI`` is used), and
    logged.
    """
    from regipy.registry import RegistryHive  # type: ignore

    from .parser import _get_key_robust

    system_hive = RegistryHive(str(system_hive_path))
    tz_path = f"{_current_control_set(system_hive)}\\Control\\TimeZoneInformation"
    try:
        tz_values = _values_of(_get_key_robust(system_hive, tz_path))
    except Exception as exc:
        LOGGER.info("No TimeZoneInformation in %s: %s", system_hive_path, exc)
        return None

    key_name = _text(tz_values.get("timezonekeyname"))
    tzi = tzi_source = dynamic_values = dynamic_source = None
    if key_name and software_hive_path is not None:
        zone_path = f"{_TIME_ZONES_KEY}\\{key_name}"
        try:
            software_hive = RegistryHive(str(software_hive_path))
            tzi = _values_of(_get_key_robust(software_hive, zone_path)).get("tzi")
            tzi_source = f"SOFTWARE\\{zone_path}\\TZI"
        except Exception as exc:
            LOGGER.info("No time zone %s in %s: %s", key_name, software_hive_path, exc)
        else:
            try:
                dynamic_values = _values_of(
                    _get_key_robust(software_hive, f"{zone_path}\\Dynamic DST")
                )
                dynamic_source = f"SOFTWARE\\{zone_path}\\Dynamic DST"
            except Exception as exc:  # the zone has no Dynamic DST
                LOGGER.debug("No Dynamic DST for %s: %s", key_name, exc)

    return rules_from_values(
        tz_values, f"SYSTEM\\{tz_path}", tzi, tzi_source, dynamic_values, dynamic_source
    )


# =============================================================================
# Conversion
# =============================================================================

def transition_in_year(date: Tuple[int, ...], year: int) -> datetime:
    """The local wall time at which a rule's transition happens in ``year``.

    ``date`` is a SYSTEMTIME in the "day-in-month" form of
    ``TIME_ZONE_INFORMATION``: month, day of the week (0 = Sunday) and the
    week of the month (1 to 5, 5 = the last such day of the month).
    """
    w_year, month, day_of_week, week, hour, minute, second, ms = date
    if w_year != 0:
        raise RuleUnreadable("transition with an absolute date")
    if not (1 <= month <= 12 and 0 <= day_of_week <= 6 and 1 <= week <= 5):
        raise RuleUnreadable("transition date out of range")
    if hour > 23 or minute > 59 or second > 59 or ms > 999:
        raise RuleUnreadable("transition time out of range")
    first_weekday = (calendar.weekday(year, month, 1) + 1) % 7  # 0 = Sunday
    day = 1 + (day_of_week - first_weekday) % 7 + (week - 1) * 7
    days_in_month = calendar.monthrange(year, month)[1]
    while day > days_in_month:
        day -= 7
    return datetime(year, month, day, hour, minute, second, ms * 1000)


def _in_daylight_time(utc: datetime, rule: ZoneRule, year: int) -> bool:
    # DaylightDate is given in standard time, StandardDate in daylight time
    daylight_start = transition_in_year(rule.daylight_date, year) + timedelta(
        minutes=rule.bias + rule.standard_bias
    )
    standard_start = transition_in_year(rule.standard_date, year) + timedelta(
        minutes=rule.bias + rule.daylight_bias
    )
    if daylight_start < standard_start:  # northern hemisphere
        return daylight_start <= utc < standard_start
    return not (standard_start <= utc < daylight_start)


def local_to_utc(local: datetime, rule: ZoneRule) -> Tuple[Optional[datetime], Optional[str]]:
    """Work out the UTC of a local wall time with ``rule`` of its year.

    Returns ``(utc, None)``, without a zone, or ``(None, reason)``.
    """
    # The biases come from the evidence: an offset of more than a day is no
    # time zone (Windows has offsets from -14 to +12 hours)
    if any(
        abs(rule.bias + extra) > _MAX_OFFSET_MINUTES
        for extra in (rule.standard_bias, rule.daylight_bias)
    ):
        return None, RULE_UNREADABLE
    try:
        standard = local + timedelta(minutes=rule.bias + rule.standard_bias)
        if not rule.has_daylight_time:
            return standard, None
        daylight = local + timedelta(minutes=rule.bias + rule.daylight_bias)
        candidates = []
        if not _in_daylight_time(standard, rule, local.year):
            candidates.append(standard)
        if _in_daylight_time(daylight, rule, local.year):
            candidates.append(daylight)
    except (RuleUnreadable, ValueError, OverflowError):
        return None, RULE_UNREADABLE
    if len(candidates) == 1:
        return candidates[0], None
    if candidates:
        return None, REPEATED_HOUR
    return None, SKIPPED_HOUR


# =============================================================================
# Findings
# =============================================================================

def local_value_text(local: datetime, missing: str) -> str:
    """The value of a finding whose UTC is not known."""
    return (
        f"{local.strftime(_TEXT_FORMAT)} local time of the system "
        f"(no UTC: {_MISSING_TEXT.get(missing, missing)})"
    )


def utc_value_text(utc: datetime, local: datetime) -> str:
    """The value of a finding whose UTC was worked out."""
    return (
        f"{utc.strftime(_TEXT_FORMAT)} UTC "
        f"(local time of the system: {local.strftime(_TEXT_FORMAT)})"
    )


def local_time_extra(local: datetime) -> Dict[str, Any]:
    """The ``extra_json`` keys of a local time as read, before any UTC."""
    return {
        "timestamp_local": local.isoformat(),
        "timestamp_read_as": READ_AS_LOCAL,
        "timestamp_utc_missing": TIME_ZONE_UNKNOWN,
    }


def _hive_kind_and_folder(path: str) -> Tuple[str, str]:
    normalized = (path or "").replace("\\", "/")
    folder, _, name = normalized.rpartition("/")
    return name.upper(), folder.lower()


@dataclass(frozen=True)
class ExportedHive:
    """An exported hive: its path in the evidence, partition and copy."""

    source_path: str
    partition_index: Optional[int]
    local_path: Path


def add_utc_to_local_times(findings: Iterable[Tuple[Any, Optional[int]]], hives: List[ExportedHive]) -> int:
    """Work out the UTC of the local-time findings of each system.

    ``findings`` are ``(RegistryFinding, partition_index)`` pairs whose
    ``hive`` is the path of the hive in the evidence. A SOFTWARE hive is
    paired with the SYSTEM hive of the same folder and partition. The value
    and ``extra_json`` of a finding of ``LOCAL_TIME_INDICATORS`` are
    rewritten in place.

    Returns the number of findings that got a UTC.
    """
    by_folder: Dict[Tuple[Optional[int], str], Dict[str, Path]] = {}
    for hive in hives:
        kind, folder = _hive_kind_and_folder(hive.source_path)
        by_folder.setdefault((hive.partition_index, folder), {})[kind] = hive.local_path

    rules_cache: Dict[Tuple[Optional[int], str], Optional[TimeZoneRules]] = {}
    worked_out = 0
    for finding, partition_index in findings:
        if finding.name not in LOCAL_TIME_INDICATORS or not finding.extra_json:
            continue
        try:
            extra = json.loads(finding.extra_json)
            local = datetime.fromisoformat(extra["timestamp_local"])
        except (ValueError, KeyError, TypeError):
            continue

        _, folder = _hive_kind_and_folder(finding.hive)
        pair_key = (partition_index, folder)
        if pair_key not in rules_cache:
            pair = by_folder.get(pair_key, {})
            rules = None
            if "SYSTEM" in pair:
                try:
                    rules = read_time_zone_rules(pair["SYSTEM"], pair.get("SOFTWARE"))
                except Exception as exc:
                    LOGGER.warning("Time zone of %s not readable: %s", pair["SYSTEM"], exc)
            rules_cache[pair_key] = rules
        rules = rules_cache[pair_key]

        utc, missing, rule_name, source = None, TIME_ZONE_UNKNOWN, None, None
        if rules is not None:
            try:
                rule, rule_name, source = rules.rule_for_year(local.year)
                utc, missing = local_to_utc(local, rule)
            except RuleUnreadable:
                missing = RULE_UNREADABLE

        for key in ("timestamp_utc", "timestamp_utc_missing", "utc_offset_minutes",
                    "time_zone_key_name", "time_zone_rule", "time_zone_source"):
            extra.pop(key, None)
        if rules is not None:
            extra["time_zone_key_name"] = rules.key_name
            if rule_name is not None:
                extra["time_zone_rule"] = rule_name
                extra["time_zone_source"] = source
        if utc is not None:
            extra["timestamp_utc"] = utc.replace(tzinfo=timezone.utc).isoformat()
            extra["utc_offset_minutes"] = int((local - utc).total_seconds() // 60)
            finding.value = utc_value_text(utc, local)
            worked_out += 1
        else:
            extra["timestamp_utc_missing"] = missing
            finding.value = local_value_text(local, missing)
        finding.extra_json = json.dumps(extra, default=str)
    return worked_out
