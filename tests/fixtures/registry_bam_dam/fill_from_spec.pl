#!/usr/bin/perl
# Fill the empty hive written by make_fixture.py (argument 1) with the keys
# and values of a specification (argument 2), which make_fixture.py writes
# for the hives whose value data is built in Python (the AppCompatCache
# values of #18, the shell items of #17). Needs Win::Hivex; the tests do not.
#
# A line of the specification, its fields separated by a tab:
#   K <name> <name> ...       a key, by the names from the root down
#   V <type> <name> <hex>     a value of the key of the last K line: the
#                             number of its type, its name, its data as hex
# Everything in the hives is made up.
use strict;
use warnings;
use utf8;
use Encode qw(encode);
use Win::Hivex;

my $file = shift or die "usage: fill_from_spec.pl <hive> <specification>\n";
my $spec = shift or die "usage: fill_from_spec.pl <hive> <specification>\n";
my $h = Win::Hivex->open($file, write => 1) or die "cannot open $file\n";
my $root = $h->root();

sub child {
    my ($parent, $name) = @_;
    my $bytes = encode("UTF-8", $name);
    return $h->node_get_child($parent, $bytes) || $h->node_add_child($parent, $bytes);
}

my $node;
my @values;

sub flush_values {
    $h->node_set_values($node, [@values]) if defined $node && @values;
    @values = ();
}

open(my $in, "<:encoding(UTF-8)", $spec) or die "cannot open $spec\n";
while (my $line = <$in>) {
    chomp $line;
    next if $line eq "";
    my ($kind, @fields) = split /\t/, $line, -1;
    if ($kind eq "K") {
        flush_values();
        $node = $root;
        $node = child($node, $_) for @fields;
    } elsif ($kind eq "V") {
        my ($type, $name, $hex) = @fields;
        push @values, { key => encode("UTF-8", $name), t => $type + 0, value => pack("H*", $hex // "") };
    } else {
        die "unknown line: $line\n";
    }
}
flush_values();
close($in);

$h->commit(undef);
