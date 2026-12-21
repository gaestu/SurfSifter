#!/usr/bin/perl
# Fill the empty hive written by make_fixture.py (argument 1) with the keys
# and values of the tests of #219: binary data that regipy hands over as hex
# text cut after 128 bytes, and texts that it cuts after 256 characters,
# unless it is called with trim_values=False. Needs Win::Hivex; the tests do
# not.
#
# The hive holds the paths of several hives side by side (NTUSER, SOFTWARE
# and SECURITY); the tests hand each reader the key it reads. Everything is
# made up: names, URLs, times, data.
use strict;
use warnings;
use utf8;
use Encode qw(encode);
use Win::Hivex;

my $file = shift or die "usage: fill_values_hive.pl <hive>\n";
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

# MRUListEx: the positions as 4-byte numbers, ended by 0xFFFFFFFF
sub mru { return pack("V*", @_, 0xFFFFFFFF); }

# Bytes 0, 1, ..., n-1, each modulo 256
sub counting { my ($n) = @_; return join("", map { chr($_ % 256) } 0 .. $n - 1); }

# The rest of a RecentDocs value after the file name (a shell item of the
# file; its contents are not read)
my $SHELL_ITEM = "\x14\x00\x1f\x50\xe0\x4f\xd0\x20\xea\x3a\x69\x10\xa2\xd8\x08\x00\x2b\x30\x30\x9d\x00\x00";

my ($NONE, $SZ, $BINARY) = (0, 1, 3);
my $FT_A = 133666049661234567;   # 2024-07-28 01:49:26.1234567
my $FT_B = 133000000000000000;   # 2022-06-18 04:26:40

# 75 characters, 152 bytes as UTF-16 with its end: over 128 bytes
my $LONG_TERM = "Rechnung Lieferant Nummer 2024-0815 Mahnung zweite Stufe Betreibung Antwort";
my $LONG_FILE = "Protokoll der Sitzung vom 18. Juni 2022 mit allen Beilagen und Fotos.jpg";
# 300 characters: over 256
my $LONG_URL = "http://example.com/search?q=" . ("a" x 272);
my $LONG_TEXT = "C:\\Tools\\long.exe " . ("-x " x 94);

# UTF-16LE with a lone high surrogate (00 D8) in place of the third
# character, which Windows does not check: "Su?che" and "Bild?.jpg"
my $BROKEN_TERM = "S\x00u\x00\x00\xd8c\x00h\x00e\x00\x00\x00";
my $BROKEN_FILE = "B\x00i\x00l\x00d\x00\x00\xd8.\x00j\x00p\x00g\x00\x00\x00";

my $EXPLORER = ["Software", "Microsoft", "Windows", "CurrentVersion", "Explorer"];

# --- NTUSER: WordWheelQuery, RecentDocs, TypedURLs and TypedURLsTime
$h->node_set_values(key_at(@$EXPLORER, "WordWheelQuery"), [
    value("MRUListEx", $BINARY, mru(4, 3, 2, 1, 0)),
    value("0", $BINARY, utf16z("Rechnung 2024")),
    value("1", $BINARY, utf16z($LONG_TERM)),
    value("2", $BINARY, $BROKEN_TERM),
    # "AB" and its end, with a last byte too many: an odd length
    value("3", $BINARY, "A\x00B\x00\x00\x00\x00"),
    # A search for one letter: "a" and its end, 4 bytes, which the hive keeps
    # in the value record itself (regipy hands them over as a number, #216)
    value("4", $BINARY, utf16z("a")),
]);
$h->node_set_values(key_at(@$EXPLORER, "RecentDocs", ".jpg"), [
    value("MRUListEx", $BINARY, mru(2, 1, 0)),
    value("0", $BINARY, utf16z("Vertrag.jpg") . $SHELL_ITEM),
    value("1", $BINARY, utf16z($LONG_FILE) . $SHELL_ITEM),
    value("2", $BINARY, $BROKEN_FILE . $SHELL_ITEM),
]);
$h->node_set_values(key_at("Software", "Microsoft", "Internet Explorer", "TypedURLs"), [
    value("url1", $SZ, utf16z("http://example.com/")),
    value("url2", $SZ, utf16z($LONG_URL)),
]);
$h->node_set_values(key_at("Software", "Microsoft", "Internet Explorer", "TypedURLsTime"), [
    value("url1", $BINARY, pack("Q<", $FT_A)),
    value("url2", $BINARY, pack("Q<", $FT_B)),
]);

# --- SOFTWARE: a key read with extract_all_values
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "Run"), [
    value("binary_long", $BINARY, counting(300)),
    value("binary_short", $BINARY, counting(10)),
    value("none_long", $NONE, counting(200)),
    # REG_RESOURCE_LIST (8), which regipy hands over as it does REG_BINARY
    value("resource_list", 8, utf16z("Text-like data")),
    value("text_long", $SZ, utf16z($LONG_TEXT)),
    value("text_short", $SZ, utf16z("C:\\Tools\\short.exe")),
]);

# --- SECURITY: the values Policy\PolEKList and the CurrVal of DPAPI_SYSTEM,
#     named "(Default)": get_value("(default)") does not find them, the
#     fallbacks of core/dpapi/_lsa.py do
$h->node_set_values(key_at("Policy", "PolEKList"), [
    value("(Default)", $BINARY, counting(200)),
]);
$h->node_set_values(key_at("Policy", "Secrets", "DPAPI_SYSTEM", "CurrVal"), [
    value("(Default)", $BINARY, counting(180)),
]);

$h->commit(undef);
