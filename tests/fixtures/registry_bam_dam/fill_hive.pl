#!/usr/bin/perl
# Fill the empty hive written by make_fixture.py (argument 1) with the BAM
# and DAM keys of the tests of #19. Needs Win::Hivex; the tests do not.
#
# Everything is made up: SIDs, names and times. hivex stores a name whose
# characters are all at most U+00FF in the 1-byte form of the hive and any
# other name as UTF-16; the names below are given as UTF-8.
use strict;
use warnings;
use utf8;
use Encode qw(encode);
use Win::Hivex;

my $file = shift or die "usage: fill_hive.pl <hive>\n";
my $h = Win::Hivex->open($file, write => 1) or die "cannot open $file\n";
my $root = $h->root();

sub child {
    my ($parent, $name) = @_;
    my $bytes = encode("UTF-8", $name);
    return $h->node_get_child($parent, $bytes) || $h->node_add_child($parent, $bytes);
}

sub key_at {
    my $node = $root;
    $node = child($node, $_) for @_;
    return $node;
}

# A value: name (UTF-8), registry type, data
sub value {
    my ($name, $type, $data) = @_;
    return { key => encode("UTF-8", $name), t => $type, value => $data };
}

sub utf16z { return encode("UTF-16LE", join("", @_)) . "\0\0"; }

# 24 bytes as winreg-kb gives them: FILETIME, 8 bytes, flag, 4 bytes (2)
sub entry24 { my ($ft) = @_; return pack("Q<", $ft) . ("\0" x 8) . pack("VV", 0, 2); }

my ($NONE, $SZ, $BINARY, $DWORD, $MULTI_SZ, $QWORD) = (0, 1, 3, 4, 7, 11);

my $FT_A    = 133666049661234567;   # 2024-07-28 01:49:26.1234567
my $FT_B    = 133000000000000000;   # 2022-06-18 04:26:40
my $FT_EDGE = 133666049669999996;   # 2024-07-28 01:49:26.9999996
my $FT_LAST = 2650467743999999999;  # 9999-12-31 23:59:59.9999999, the last that gives a date
my $FT_OUT  = 2650467744000000000;  # the first that does not

my $SID_A = "S-1-5-21-1000000001-1000000002-1000000003-1001";
my $SID_B = "S-1-5-21-1000000001-1000000002-1000000003-1002";
# A key name with a character from U+0080 to U+00FF, stored in the 1-byte form
my $SID_LATIN1 = "S-1-5-21-1000000001-1000000002-1000000003-1003-é";
my $CMD = "\\Device\\HarddiskVolume3\\Windows\\System32\\cmd.exe";

# Every case of the tests, in this order (the damage test of the tests
# breaks the record of len7.exe: the values before it stay readable)
$h->node_set_values(key_at("ControlSet001", "Services", "bam", "State", "UserSettings", $SID_A), [
    value("Version", $DWORD, pack("V", 1)),
    value("SequenceNumber", $DWORD, pack("V", 9)),
    value("", $BINARY, entry24($FT_A)),             # the unnamed default value
    value("(default)", $BINARY, entry24($FT_A)),    # a value named so
    value($CMD, $BINARY, entry24($FT_A)),
    value("len0.exe", $BINARY, ""),
    value("len2.exe", $BINARY, "\xAA\xBB"),
    value("len4.exe", $BINARY, "\x01\x02\x03\x04"),
    value("len7.exe", $BINARY, "\x01\x02\x03\x04\x05\x06\x07"),
    value("len8.exe", $BINARY, pack("Q<", $FT_A)),
    value("large.exe", $BINARY, entry24($FT_A) . join("", map { chr($_ % 256) } 0 .. 275)),
    value("ft_zero.exe", $BINARY, entry24(0)),
    value("ft_out_of_range.exe", $BINARY, entry24($FT_OUT)),
    value("ft_last.exe", $BINARY, entry24($FT_LAST)),
    value("ft_one.exe", $BINARY, entry24(1)),
    value("ft_edge.exe", $BINARY, entry24($FT_EDGE)),
    # A text that is valid hex of a 24-byte entry
    value("sz.exe", $SZ, utf16z(unpack("H*", entry24($FT_A)))),
    value("dword.exe", $DWORD, pack("V", 5)),
    value("qword.exe", $QWORD, pack("Q<", $FT_A)),
    value("none.exe", $NONE, entry24($FT_A)),
    value("none_short.exe", $NONE, "\x01\x02"),
    value("multi.exe", $MULTI_SZ, utf16z("a", "\0", "b", "\0")),
    # Two names that differ only in a character from U+0080 to U+00FF, 1-byte form
    value("\\Device\\HarddiskVolume3\\Users\\Jörg\\tool.exe", $BINARY, entry24($FT_A)),
    value("\\Device\\HarddiskVolume3\\Users\\Jürg\\tool.exe", $BINARY, entry24($FT_B)),
    # A name with characters above U+00FF, stored as UTF-16
    value("\\Device\\HarddiskVolume3\\Users\\Пётр\\文件.exe", $BINARY, entry24($FT_A)),
]);

$h->node_set_values(key_at("ControlSet001", "Services", "bam", "State", "UserSettings", $SID_B), [
    value($CMD, $BINARY, entry24($FT_B)),
]);
$h->node_set_values(key_at("ControlSet001", "Services", "bam", "State", "UserSettings", $SID_LATIN1), [
    value("latin1_key.exe", $BINARY, entry24($FT_B)),
]);
$h->node_set_values(key_at("ControlSet001", "Services", "dam", "State", "UserSettings", $SID_A), [
    value("Version", $DWORD, pack("V", 1)),
    value("\\Device\\HarddiskVolume3\\Windows\\explorer.exe", $BINARY, entry24($FT_A)),
]);
$h->node_set_values(key_at("ControlSet001", "Services", "dam", "UserSettings", $SID_B), [
    value("\\Device\\HarddiskVolume3\\Windows\\notepad.exe", $BINARY, entry24($FT_B)),
]);
$h->node_set_values(key_at("ControlSet002", "Services", "bam", "State", "UserSettings", $SID_A), [
    value($CMD, $BINARY, entry24($FT_B)),
]);
$h->node_set_values(key_at("ControlSet002", "Services", "bam", "UserSettings", $SID_A), [
    value("\\Device\\HarddiskVolume2\\Windows\\System32\\cmd.exe", $BINARY, entry24($FT_B)),
]);
# A root key that is no control set, with the same subtree
$h->node_set_values(key_at("Backup", "Services", "bam", "State", "UserSettings", $SID_A), [
    value("must_not_be_read.exe", $BINARY, entry24($FT_A)),
]);
$h->node_set_values(key_at("Select"), [value("Current", $DWORD, pack("V", 1))]);

$h->commit(undef);
