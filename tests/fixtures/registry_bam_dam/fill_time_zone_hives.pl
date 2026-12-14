#!/usr/bin/perl
# Fill the two empty hives written by make_fixture.py (argument 1: SYSTEM,
# argument 2: SOFTWARE) with the keys and values of the tests of #187: the
# time zone of a system and network profiles whose DateCreated and
# DateLastConnected Windows writes in the local time of the system. Needs
# Win::Hivex; the tests do not.
#
# The time zone is "W. Europe Standard Time" (UTC+1, daylight saving time
# UTC+2 from the last Sunday of March 02:00 to the last Sunday of October
# 03:00), laid out as Windows stores it. StandardStart and DaylightStart of
# TimeZoneInformation have the layout found on real systems (month, week,
# hour: 00 00 0a 00 05 00 03 00 ...), which is not the SYSTEMTIME layout of
# the TZI value (month, day of the week, week, hour). Its Dynamic DST has the years 2006
# and 2007; the entry of 2006 is made up and differs from the static rule
# (daylight saving time starts on the first Sunday of April), so a test can
# see which rule of which year was used. Everything is made up: GUIDs,
# profile names, times.
use strict;
use warnings;
use utf8;
use Encode qw(encode);
use Win::Hivex;

my ($system_file, $software_file) = @ARGV;
die "usage: fill_time_zone_hives.pl <SYSTEM hive> <SOFTWARE hive>\n"
    unless $system_file && $software_file;

my ($SZ, $BINARY, $DWORD) = (1, 3, 4);

sub value {
    my ($name, $type, $data) = @_;
    return { key => encode("UTF-8", $name), t => $type, value => $data };
}

sub utf16z { return encode("UTF-16LE", join("", @_)) . "\0\0"; }

sub dword { return pack("l<", $_[0]); }

# SYSTEMTIME: year, month, day of week, day, hour, minute, second, ms
sub systemtime { return pack("v8", @_); }

# REG_TZI_FORMAT: Bias, StandardBias, DaylightBias, StandardDate, DaylightDate
sub tzi {
    my ($bias, $std_bias, $dl_bias, $std_date, $dl_date) = @_;
    return pack("l<3", $bias, $std_bias, $dl_bias) . $std_date . $dl_date;
}

my $KEY_NAME = "W. Europe Standard Time";
# Last Sunday of October 03:00, last Sunday of March 02:00
my $STD_DATE = systemtime(0, 10, 0, 5, 3, 0, 0, 0);
my $DL_DATE = systemtime(0, 3, 0, 5, 2, 0, 0, 0);
# As TimeZoneInformation holds them on real systems
my $STD_START = pack("v8", 0, 10, 5, 3, 0, 0, 0, 0);
my $DL_START = pack("v8", 0, 3, 5, 2, 0, 0, 0, 0);
# Made up for 2006: first Sunday of April 02:00
my $DL_DATE_2006 = systemtime(0, 4, 0, 1, 2, 0, 0, 0);

sub open_hive {
    my ($file) = @_;
    my $h = Win::Hivex->open($file, write => 1) or die "cannot open $file\n";
    return $h;
}

sub key_at {
    my ($h, @path) = @_;
    my $node = $h->root();
    for my $name (@path) {
        my $bytes = encode("UTF-8", $name);
        $node = $h->node_get_child($node, $bytes) || $h->node_add_child($node, $bytes);
    }
    return $node;
}

# --- SYSTEM: Select\Current names ControlSet001; its TimeZoneInformation
my $system = open_hive($system_file);
$system->node_set_values(key_at($system, "Select"), [
    value("Current", $DWORD, dword(1)),
    value("Default", $DWORD, dword(1)),
]);
$system->node_set_values(key_at($system, "ControlSet001", "Control", "TimeZoneInformation"), [
    value("Bias", $DWORD, dword(-60)),
    value("DaylightBias", $DWORD, dword(-60)),
    value("DaylightName", $SZ, utf16z('@tzres.dll,-321')),
    value("DaylightStart", $BINARY, $DL_START),
    value("DynamicDaylightTimeDisabled", $DWORD, dword(0)),
    value("StandardBias", $DWORD, dword(0)),
    value("StandardName", $SZ, utf16z('@tzres.dll,-322')),
    value("StandardStart", $BINARY, $STD_START),
    value("TimeZoneKeyName", $SZ, utf16z($KEY_NAME)),
]);
$system->commit(undef);

# --- SOFTWARE: Dynamic DST of the zone and the network profiles
my $software = open_hive($software_file);
my @TZ = ("Microsoft", "Windows NT", "CurrentVersion", "Time Zones", $KEY_NAME);
$software->node_set_values(key_at($software, @TZ), [
    value("TZI", $BINARY, tzi(-60, 0, -60, $STD_DATE, $DL_DATE)),
]);
$software->node_set_values(key_at($software, @TZ, "Dynamic DST"), [
    value("2006", $BINARY, tzi(-60, 0, -60, $STD_DATE, $DL_DATE_2006)),
    value("2007", $BINARY, tzi(-60, 0, -60, $STD_DATE, $DL_DATE)),
    value("FirstEntry", $DWORD, dword(2006)),
    value("LastEntry", $DWORD, dword(2007)),
]);

# Profiles: name => [DateCreated, DateLastConnected]
my %PROFILES = (
    # winter (UTC+1) and summer (UTC+2) of a year after LastEntry
    "{11111111-0000-0000-0000-000000000001}" => [
        "Winter Summer",
        systemtime(2024, 1, 1, 15, 10, 0, 0, 0),
        systemtime(2025, 7, 2, 1, 14, 30, 15, 250),
    ],
    # 2006-04-01 is standard time by the made-up 2006 rule, daylight time by
    # the static rule
    "{11111111-0000-0000-0000-000000000002}" => [
        "Dynamic DST 2006",
        systemtime(2006, 4, 6, 1, 12, 0, 0, 0),
        systemtime(2005, 7, 5, 1, 12, 0, 0, 0),
    ],
    # in the repeated hour (2025-10-26 02:30) and the skipped hour
    # (2025-03-30 02:30)
    "{11111111-0000-0000-0000-000000000003}" => [
        "Repeated Skipped",
        systemtime(2025, 3, 0, 30, 2, 30, 0, 0),
        systemtime(2025, 10, 0, 26, 2, 30, 0, 0),
    ],
);
my @PROFILES_KEY = ("Microsoft", "Windows NT", "CurrentVersion", "NetworkList", "Profiles");
for my $guid (sort keys %PROFILES) {
    my ($name, $created, $last) = @{ $PROFILES{$guid} };
    $software->node_set_values(key_at($software, @PROFILES_KEY, $guid), [
        value("Category", $DWORD, dword(1)),
        value("DateCreated", $BINARY, $created),
        value("DateLastConnected", $BINARY, $last),
        value("NameType", $DWORD, dword(71)),
        value("ProfileName", $SZ, utf16z($name)),
    ]);
}
$software->commit(undef);
