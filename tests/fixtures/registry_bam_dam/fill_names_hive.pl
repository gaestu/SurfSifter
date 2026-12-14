#!/usr/bin/perl
# Fill the empty hive written by make_fixture.py (argument 1) with the keys
# and values of the tests of #213: names of keys and values with letters from
# U+0080 to U+00FF, which hivex stores in the 1-byte form of the hive, names
# with letters above U+00FF (stored as UTF-16), and names that make_fixture.py
# makes unreadable afterwards. Needs Win::Hivex; the tests do not.
#
# The hive holds the paths of several rules side by side (SOFTWARE, NTUSER,
# SAM and SYSTEM); the tests hand each rule to the parser with this hive.
# Everything is made up: names, SIDs, times. Names are given as UTF-8.
use strict;
use warnings;
use utf8;
use Encode qw(encode);
use Win::Hivex;

my $file = shift or die "usage: fill_names_hive.pl <hive>\n";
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

sub entry24 { my ($ft) = @_; return pack("Q<", $ft) . ("\0" x 8) . pack("VV", 0, 2); }

# UserAssist data of version 5 (72 bytes): run count at 4, focus count at 8,
# focus time in ms at 12, last run (FILETIME) at 60
sub user_assist72 {
    my ($runs, $ft) = @_;
    my $data = pack("VVVV", 0, $runs, 2, 1000) . ("\0" x 44) . pack("Q<", $ft) . ("\0" x 4);
    die "UserAssist data is not 72 bytes" unless length($data) == 72;
    return $data;
}

sub rot13 { my ($text) = @_; $text =~ tr/A-Za-z/N-ZA-Mn-za-m/; return $text; }

my ($SZ, $BINARY) = (1, 3);
my $FT_A = 133666049661234567;   # 2024-07-28 01:49:26.1234567
my $FT_B = 133000000000000000;   # 2022-06-18 04:26:40

# "XЖQ" is written as UTF-16 (Ж is above U+00FF); make_fixture.py then puts
# a lone high surrogate in place of Ж, so that the name cannot be decoded
my $BROKEN = "XЖQ";

# --- SOFTWARE: Run (all values), Uninstall\* (a key name), StartMenuInternet\*
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "Run"), [
    value("Größe-Prüfer", $SZ, utf16z("C:\\Tools\\pruefer.exe")),
    value("ascii-tool", $SZ, utf16z("C:\\Tools\\ascii.exe")),
    # U+0080, U+009F, U+00A0, U+00FF: the bytes 80 9F A0 FF in the 1-byte form
    value("c1-\x{80}\x{9F}\x{A0}\x{FF}", $SZ, utf16z("C:\\Tools\\c1.exe")),
    value("Пётр-tool", $SZ, utf16z("C:\\Tools\\petr.exe")),
]);
$h->node_set_values(key_at("Microsoft", "Windows", "CurrentVersion", "Uninstall", "Bücher-Verwaltung-é"), [
    value("DisplayName", $SZ, utf16z("Bücherverwaltung")),
    value("Publisher", $SZ, utf16z("Ärger & Söhne")),
]);
key_at("Clients", "StartMenuInternet", "Blätterer-é.exe");

# --- NTUSER: UserAssist below a GUID key with letters, TypedURLs, RecentDocs,
#     WordWheelQuery, and a key reached by a literal path
my $UA = "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\UserAssist";
$h->node_set_values(key_at(split(/\\/, $UA), "{CEBFF5CD-ÄÖÜÉ-0000-0000-000000000001}", "Count"), [
    value(rot13("C:\\Users\\Jörg\\Bücher\\Ärger-ä-é.exe"), $BINARY, user_assist72(5, $FT_A)),
    value(rot13("C:\\Users\\Пётр\\x.exe"), $BINARY, user_assist72(3, $FT_B)),
]);
$h->node_set_values(key_at("Software", "Microsoft", "Internet Explorer", "TypedURLs"), [
    value("url1", $SZ, utf16z("http://example.com/")),
    value("urlä", $SZ, utf16z("http://example.org/ä")),
    # Differs from "urlä" only in a letter above U+007F
    value("urlö", $SZ, utf16z("http://example.net/ö")),
]);
$h->node_set_values(key_at("Software", "Microsoft", "Internet Explorer", "TypedURLsTime"), [
    value("url1", $BINARY, pack("Q<", $FT_B)),
    value("urlä", $BINARY, pack("Q<", $FT_A)),
]);
my @RECENT = ("Software", "Microsoft", "Windows", "CurrentVersion", "Explorer", "RecentDocs");
$h->node_set_values(key_at(@RECENT, ".jpg"), [
    value("ä0", $BINARY, utf16z("Bild-ö.jpg") . "\x01\x02\x03\x04"),
]);
$h->node_set_values(key_at(@RECENT, ".jpé"), [
    value("0", $BINARY, utf16z("Bild.jpé") . "\x01\x02\x03\x04"),
]);
$h->node_set_values(key_at("Software", "Microsoft", "Windows", "CurrentVersion", "Explorer", "WordWheelQuery"), [
    value("ü1", $BINARY, utf16z("Suche nach Größe")),
]);
$h->node_set_values(key_at("Software", "Jörg", "Ärger"), [
    value("Wert-é", $SZ, utf16z("x")),
]);

# --- SAM: local user names (key names)
key_at("SAM", "Domains", "Account", "Users", "Names", $_)
    for ("Jörg-Müller-ä-é", "Пётр", "Administrator");

# --- SYSTEM: BAM keys
my @USERS = ("ControlSet001", "Services", "bam", "State", "UserSettings");
my $SID = "S-1-5-21-2000000001-2000000002-2000000003";
$h->node_set_values(key_at(@USERS, "$SID-1001-äöüé"), [
    value("\\Device\\HarddiskVolume3\\Users\\Jörg\\Bücher\\Ärger-é.exe", $BINARY, entry24($FT_A)),
]);
$h->node_set_values(key_at(@USERS, "$SID-1002"), [
    value("\\Device\\HarddiskVolume3\\Users\\Ünal\\ä.exe", $BINARY, entry24($FT_A)),
    value("\\Device\\HarddiskVolume3\\Users\\Пётр\\x.exe", $BINARY, entry24($FT_A)),
    value("\\Device\\HarddiskVolume3\\Users\\$BROKEN\\broken.exe", $BINARY, entry24($FT_A)),
    # U+FFFD as it is stored in the name (UTF-16)
    value("\\Device\\HarddiskVolume3\\Users\\stored-\x{FFFD}\\x.exe", $BINARY, entry24($FT_A)),
    value("\\Device\\HarddiskVolume3\\Users\\Öznur\\after.exe", $BINARY, entry24($FT_B)),
]);
$h->node_set_values(key_at(@USERS, "$SID-1003-$BROKEN"), [
    value("\\Device\\HarddiskVolume3\\Windows\\a.exe", $BINARY, entry24($FT_A)),
]);

$h->commit(undef);
