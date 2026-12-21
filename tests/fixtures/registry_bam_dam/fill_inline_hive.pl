#!/usr/bin/perl
# Fill the empty hive written by make_fixture.py (argument 1) with the keys
# and values of the tests of #244: data of at most 4 bytes, which the hive
# keeps in the value record itself and regipy hands over as the number made
# of those 4 bytes for the types REG_SZ, REG_EXPAND_SZ, REG_BINARY and
# REG_NONE. hivex keeps data of at most 4 bytes in the value record, as
# Windows does. Needs Win::Hivex; the tests do not.
#
# The hive holds the paths of two hives side by side (SOFTWARE and NTUSER);
# the tests hand each reader the key it reads. Everything is made up: names,
# versions, URLs, data.
use strict;
use warnings;
use utf8;
use Encode qw(encode);
use Win::Hivex;

my $file = shift or die "usage: fill_inline_hive.pl <hive>\n";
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

sub value {
    my ($name, $type, $data) = @_;
    return { key => encode("UTF-8", $name), t => $type, value => $data };
}

sub utf16z { return encode("UTF-16LE", join("", @_)) . "\0\0"; }

my ($NONE, $SZ, $EXPAND_SZ, $BINARY, $DWORD) = (0, 1, 2, 3, 4);

# --- SOFTWARE: named values of the rule of Microsoft\Windows NT\CurrentVersion
$h->node_set_values(key_at("Microsoft", "Windows NT", "CurrentVersion"), [
    # An empty text: its terminator, 2 bytes
    value("ProductName", $SZ, utf16z("")),
    # One character and its terminator, 4 bytes
    value("CurrentBuild", $SZ, utf16z("7")),
    value("RegisteredOwner", $EXPAND_SZ, utf16z("Q")),
    # A number: stays the number (2023-04-25 16:46:38 UTC as Unix time)
    value("InstallDate", $DWORD, pack("V", 1682441198)),
    # Longer than 4 bytes: in a cell of its own, as before
    value("DisplayVersion", $SZ, utf16z("23H2")),
]);

# --- SOFTWARE: a key read with extract_all_values
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "RunOnce"), [
    value("empty_sz", $SZ, utf16z("")),
    value("zero_length_sz", $SZ, ""),
    value("one_char_sz", $SZ, utf16z("1")),
    value("one_char_expand_sz", $EXPAND_SZ, utf16z("C")),
    # Two characters without a terminator, 4 bytes
    value("two_chars_no_terminator", $SZ, encode("UTF-16LE", "AB")),
    # A lone high surrogate and its terminator: not valid UTF-16
    value("lone_surrogate_sz", $SZ, "\x00\xd8\x00\x00"),
    value("binary_two", $BINARY, "\x01\x02"),
    value("binary_four", $BINARY, "\x1a\x00\x00\x00"),
    value("binary_empty", $BINARY, ""),
    value("none_four", $NONE, "\xde\xad\xbe\xef"),
    value("dword", $DWORD, pack("V", 55)),
    value("text_long", $SZ, utf16z("C:\\Tools\\tool.exe")),
]);

# --- SOFTWARE: the Uninstall key of a made-up program
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "Uninstall", "MadeUpTool"), [
    value("DisplayName", $SZ, utf16z("Made-up Tool")),
    value("Publisher", $SZ, utf16z("Example Publisher")),
    value("DisplayVersion", $SZ, utf16z("1")),
    value("InstallDate", $SZ, utf16z("20240728")),
    value("InstallLocation", $SZ, utf16z("")),
    value("Comments", $EXPAND_SZ, utf16z("")),
    value("URLInfoAbout", $BINARY, "\x01\x02\x03"),
    value("EstimatedSize", $DWORD, pack("V", 42)),
]);

# A program whose size is binary data of 4 bytes, not a number
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "Uninstall", "MadeUpBinarySize"), [
    value("DisplayName", $SZ, utf16z("Made-up Binary Size")),
    value("EstimatedSize", $BINARY, "\x1a\x00\x00\x00"),
]);
# An Uninstall key whose DisplayName is an empty text: no row, as a key
# without DisplayName
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "Uninstall", "MadeUpEmptyName"), [
    value("DisplayName", $SZ, utf16z("")),
    value("Publisher", $SZ, utf16z("Example Publisher")),
]);

# --- NTUSER: TypedURLs (no TypedURLsTime) and Internet Explorer Main
$h->node_set_values(key_at("Software", "Microsoft", "Internet Explorer", "TypedURLs"), [
    value("url1", $SZ, utf16z("a")),
    value("url2", $SZ, utf16z("http://example.com/")),
]);
$h->node_set_values(key_at("Software", "Microsoft", "Internet Explorer", "Main"), [
    value("Start Page", $BINARY, "\x1a\x00"),
    value("Search Page", $NONE, "\x01\x02\x03\x04"),
]);

$h->commit(undef);
