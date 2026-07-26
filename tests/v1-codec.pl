#!/usr/bin/env perl
#
# Deliberately naive reference implementation of the AD stream format,
# used only by the test suite as a format oracle.
#
# It is the simplest thing that can possibly work: no coalescing, no
# buffering, no adaptivity -- one chunk per block, always. Because it is
# independent of swiss-cheese-compress.pl, running streams through it in
# both directions pins the on-disk format:
#
#   encode | swiss decompress   proves we still read v1 streams
#   swiss compress | decode     proves v1 readers still read our streams
#
# Do not "optimise" this file. Its value is that it is boring.

use strict;
use warnings;

my $BS = $ENV{SWISS_BLOCK_SIZE} || 4096;

sub encode {
    binmode(STDIN); binmode(STDOUT);
    print "AD", pack('N', $BS);
    my %dict; my $next_id = 0;
    my $zero = "\0" x $BS;
    local $/ = \$BS;
    while (defined(my $blk = <STDIN>)) {
        if (length($blk) < $BS) {          # tail literal
            print 'D', pack('N', length($blk)), $blk;
        } elsif ($blk eq $zero) {
            print 'Z', pack('N', $BS);
        } elsif (exists $dict{$blk}) {
            print 'P', pack('N', $dict{$blk});
        } else {
            print 'D', pack('N', $BS), $blk;
            $dict{$blk} = $next_id++;
        }
    }
}

sub decode {
    binmode(STDIN); binmode(STDOUT);
    read(STDIN, my $hdr, 6) == 6 or die "short header\n";
    my ($sig, $bs) = unpack('a2 N', $hdr);
    die "bad magic\n" unless $sig eq 'AD';
    my @dict; my $enabled = 1;
    while (read(STDIN, my $ch, 5) == 5) {
        my ($type, $val) = unpack('a N', $ch);
        if ($type eq 'Z') {
            print "\0" x $val;
        } elsif ($type eq 'D') {
            read(STDIN, my $data, $val) == $val or die "short D chunk\n";
            print $data;
            push @dict, $data if $enabled && $val == $bs;
        } elsif ($type eq 'P') {
            die "P chunk with dictionary disabled\n" unless $enabled;
            die "bad dict id $val\n" if $val > $#dict;
            print $dict[$val];
        } elsif ($type eq 'C') {
            @dict = ();
        } elsif ($type eq 'F') {
            @dict = (); $enabled = 0;
        } else {
            die "unknown chunk type '$type'\n";
        }
    }
}

my $mode = shift @ARGV || '';
if    ($mode eq 'encode') { encode() }
elsif ($mode eq 'decode') { decode() }
else { die "Usage: $0 {encode|decode}\n" }
