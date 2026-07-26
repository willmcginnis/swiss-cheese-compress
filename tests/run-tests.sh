#!/usr/bin/env bash
#
# Test suite for swiss-cheese-compress.pl
#
#   tests/run-tests.sh            run everything
#
# Exits non-zero if any test fails.

set -u

HERE="$(cd "$(dirname "$0")" && pwd)"
SWISS="$HERE/../swiss-cheese-compress.pl"
V1="$HERE/v1-codec.pl"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

PASS=0
FAIL=0

ok()   { PASS=$((PASS+1)); printf '  ok   %s\n' "$1"; }
bad()  { FAIL=$((FAIL+1)); printf '  FAIL %s\n' "$1"; [ $# -gt 1 ] && printf '       %s\n' "$2"; }
head_() { printf '\n== %s ==\n' "$1"; }

swiss()  { perl "$SWISS" "$@"; }
digest() { perl -MDigest::MD5 -e 'binmode STDIN; print Digest::MD5->new->addfile(\*STDIN)->hexdigest' < "$1"; }

# ---------------------------------------------------------------
# fixtures
# ---------------------------------------------------------------
gen() {
    # gen <name> <perl-expression-printing-the-data>
    perl -e "binmode STDOUT; $2" > "$WORK/$1"
}

gen empty          ''
gen one_byte       'print "x"'
gen sub_block      'print "a" x 100'
gen exact_block    'print "b" x 4096'
gen block_plus_one 'print "c" x 4097'
gen two_blocks     'print "d" x 8192'
gen all_zero       'print "\0" x (4096*300)'
gen zero_tail      'print "z" x 4096, "\0" x (4096*50)'
gen zero_partial   'print "z" x 4096, "\0" x 100'
gen zero_ragged    'print "\0" x (4096*10 + 77)'
gen tiny_zero      'print "\0" x 100'
gen lead_zero      'print "\0" x (4096*8), "q" x 4096'
gen dup            'my $b = pack("N",7) . ("m" x 4092); print $b for 1..500'
gen random         'srand(1); print pack("C*", map { int(rand(256)) } 1..(4096*300))'
gen mixed          'srand(2);
                    my @b = map { join("", map { chr(int(rand(256))) } 1..4096) } 1..16;
                    for my $i (1..600) {
                      print $i % 3 == 0 ? "\0" x 4096 : $b[int(rand(16))];
                    }'
gen text           'print "the quick brown fox\n" x 40000'

FIXTURES="empty one_byte sub_block exact_block block_plus_one two_blocks
          all_zero zero_tail zero_partial zero_ragged tiny_zero lead_zero
          dup random mixed text"

# ---------------------------------------------------------------
head_ "round trip: seekable output"
# ---------------------------------------------------------------
for f in $FIXTURES; do
    if ! swiss compress < "$WORK/$f" > "$WORK/$f.ad" 2>"$WORK/err"; then
        bad "$f (compress)" "$(cat "$WORK/err")"; continue
    fi
    if ! swiss decompress < "$WORK/$f.ad" > "$WORK/$f.out" 2>"$WORK/err"; then
        bad "$f (decompress)" "$(cat "$WORK/err")"; continue
    fi
    if [ "$(digest "$WORK/$f")" = "$(digest "$WORK/$f.out")" ]; then
        ok "$f  $(stat -c %s "$WORK/$f") -> $(stat -c %s "$WORK/$f.ad") bytes"
    else
        bad "$f" "content mismatch ($(stat -c %s "$WORK/$f") vs $(stat -c %s "$WORK/$f.out") bytes)"
    fi
done

# ---------------------------------------------------------------
head_ "round trip: non-seekable output (pipe)"
# ---------------------------------------------------------------
# Exercises the decompressor's write-real-zeros path instead of sysseek().
for f in $FIXTURES; do
    swiss compress < "$WORK/$f" | cat > "$WORK/$f.ad2" 2>/dev/null
    swiss decompress < "$WORK/$f.ad2" | cat > "$WORK/$f.out2" 2>/dev/null
    if [ "$(digest "$WORK/$f")" = "$(digest "$WORK/$f.out2")" ]; then
        ok "$f (piped)"
    else
        bad "$f (piped)" "content mismatch"
    fi
done

# ---------------------------------------------------------------
head_ "zero runs collapse"
# ---------------------------------------------------------------
# 300 zero blocks must not cost 300 chunks.
sz=$(stat -c %s "$WORK/all_zero.ad")
if [ "$sz" -le 32 ]; then
    ok "1.2 MiB of zeros -> $sz bytes"
else
    bad "zero coalescing" "expected <= 32 bytes, got $sz"
fi

# A stream ending in a hole must still produce a correctly sized file.
if [ "$(stat -c %s "$WORK/zero_tail.out")" = "$(stat -c %s "$WORK/zero_tail")" ]; then
    ok "trailing hole preserves file size"
else
    bad "trailing hole" "size $(stat -c %s "$WORK/zero_tail.out") != $(stat -c %s "$WORK/zero_tail")"
fi

# Sparseness is filesystem dependent, so this is informational only.
alloc=$(stat -c %b "$WORK/all_zero.out")
apparent=$(stat -c %s "$WORK/all_zero.out")
printf '  info decompressed zeros: %s bytes apparent, %s 512B blocks allocated\n' "$apparent" "$alloc"

# ---------------------------------------------------------------
head_ "literal runs collapse once dedupe freezes"
# ---------------------------------------------------------------
# Incompressible input should cost far less than 5 bytes per block.
in=$(stat -c %s "$WORK/random")
out=$(stat -c %s "$WORK/random.ad")
overhead=$((out - in))
budget=$((in / 200))          # 0.5%
if [ "$overhead" -ge 0 ] && [ "$overhead" -le "$budget" ]; then
    ok "incompressible overhead $overhead bytes (<= $budget)"
else
    bad "incompressible overhead" "$overhead bytes, budget $budget"
fi

# Dedupe must not be frozen just because a file *starts* incompressible.
gen late_dup 'srand(3);
              print pack("C*", map { int(rand(256)) } 1..(4096*1100));
              my $b = pack("N",9) . ("k" x 4092); print $b for 1..2000'
swiss compress < "$WORK/late_dup" > "$WORK/late_dup.ad"
swiss decompress < "$WORK/late_dup.ad" > "$WORK/late_dup.out"
if [ "$(digest "$WORK/late_dup")" != "$(digest "$WORK/late_dup.out")" ]; then
    bad "late_dup" "round trip mismatch"
elif [ "$(stat -c %s "$WORK/late_dup.ad")" -lt "$(stat -c %s "$WORK/late_dup")" ]; then
    ok "duplicates after an incompressible head are still deduped"
else
    bad "late duplicates" "stream grew: $(stat -c %s "$WORK/late_dup.ad") >= $(stat -c %s "$WORK/late_dup")"
fi

# ---------------------------------------------------------------
head_ "dictionary rollover"
# ---------------------------------------------------------------
# A tiny dictionary forces the 'C' (clear) chunk, which is otherwise only
# reachable after 128 MiB of distinct blocks.
gen rollover 'srand(4);
              my @p;
              for my $i (1..900) {
                if (@p && rand() < 0.3) { print $p[int(rand(scalar @p))]; next }
                my $b = pack("N",$i) . join("", map { chr(int(rand(256))) } 1..4092);
                push @p, $b; print $b;
              }'
SWISS_MAX_DICT_BLOCKS=64 swiss compress < "$WORK/rollover" > "$WORK/rollover.ad"
nclear=$(perl -e '
    open(my $f, "<", $ARGV[0]) or die; binmode $f;
    read($f, my $h, 6); my $n = 0;
    while (read($f, my $c, 5) == 5) {
        my ($t, $v) = unpack("a N", $c);
        $n++ if $t eq "C";
        read($f, my $d, $v) if $t eq "D";
    }
    print $n;' "$WORK/rollover.ad")
swiss decompress < "$WORK/rollover.ad" > "$WORK/rollover.out"
if [ "$nclear" -gt 0 ] && [ "$(digest "$WORK/rollover")" = "$(digest "$WORK/rollover.out")" ]; then
    ok "dictionary reset $nclear time(s), stream still round trips"
else
    bad "dictionary rollover" "C chunks=$nclear, digests $(digest "$WORK/rollover") / $(digest "$WORK/rollover.out")"
fi

# ---------------------------------------------------------------
head_ "non-default block size"
# ---------------------------------------------------------------
for bs in 512 1024 65536; do
    SWISS_BLOCK_SIZE=$bs swiss compress < "$WORK/mixed" > "$WORK/bs.ad"
    # No env var on the way back: the block size must travel in the header.
    swiss decompress < "$WORK/bs.ad" > "$WORK/bs.out"
    if [ "$(digest "$WORK/mixed")" = "$(digest "$WORK/bs.out")" ]; then
        ok "block size $bs (header carries it back)"
    else
        bad "block size $bs" "round trip mismatch"
    fi
done

# ---------------------------------------------------------------
head_ "format compatibility with the v1 reference codec"
# ---------------------------------------------------------------
for f in $FIXTURES; do
    # our encoder -> reference decoder
    if swiss compress < "$WORK/$f" 2>/dev/null | perl "$V1" decode > "$WORK/$f.v1out" 2>"$WORK/err"; then
        [ "$(digest "$WORK/$f")" = "$(digest "$WORK/$f.v1out")" ] \
            && ok "$f: swiss -> v1 decoder" \
            || bad "$f: swiss -> v1 decoder" "content mismatch"
    else
        bad "$f: swiss -> v1 decoder" "$(cat "$WORK/err")"
    fi
    # reference encoder -> our decoder
    if perl "$V1" encode < "$WORK/$f" 2>/dev/null | swiss decompress > "$WORK/$f.v1in" 2>"$WORK/err"; then
        [ "$(digest "$WORK/$f")" = "$(digest "$WORK/$f.v1in")" ] \
            && ok "$f: v1 encoder -> swiss" \
            || bad "$f: v1 encoder -> swiss" "content mismatch"
    else
        bad "$f: v1 encoder -> swiss" "$(cat "$WORK/err")"
    fi
done

# ---------------------------------------------------------------
head_ "malformed input is rejected, not obeyed"
# ---------------------------------------------------------------
# Each case must exit non-zero, promptly, without a huge allocation.
# Each case must exit non-zero, promptly, with a diagnostic that names the
# problem -- an out-of-memory crash is a failure, not a rejection. The
# address-space cap is what turns "allocates whatever the header claims"
# into an observable failure.
reject() {
    local name="$1" want="$2" expr="$3"
    perl -e "binmode STDOUT; $expr" > "$WORK/bad.ad"
    local out rc
    out=$( (ulimit -v 1048576; timeout 20 perl "$SWISS" decompress < "$WORK/bad.ad" > /dev/null) 2>&1 )
    rc=$?
    if [ "$rc" -eq 124 ]; then
        bad "$name" "timed out"
    elif [ "$rc" -eq 0 ]; then
        bad "$name" "accepted a malformed stream"
    elif ! printf '%s' "$out" | grep -qi -- "$want"; then
        bad "$name" "expected /$want/, got: $(printf '%s' "$out" | head -1)"
    else
        ok "$name -> $(printf '%s' "$out" | head -1)"
    fi
}

reject "empty input"            'truncated header'  ''
reject "truncated header"       'Unexpected EOF'    'print "AD\0"'
reject "bad magic"              'Not an AD stream'  'print "XX", pack("N",4096)'
reject "zero block size"        'Invalid block size' 'print "AD", pack("N",0)'
reject "absurd block size"      'Invalid block size' 'print "AD", pack("N",0xFFFFFFFF)'
reject "truncated chunk header" 'Unexpected EOF'    'print "AD", pack("N",4096), "D\0\0"'
reject "truncated D payload"    'Unexpected EOF'    'print "AD", pack("N",4096), "D", pack("N",4096), "x" x 10'
reject "oversized D chunk"      'exceeds'           'print "AD", pack("N",4096), "D", pack("N",0xFFFFFFFF)'
reject "unknown chunk type"     "Unknown chunk type" 'print "AD", pack("N",4096), "Q", pack("N",0)'
reject "dict id out of range"   'Invalid dictionary' 'print "AD", pack("N",4096), "P", pack("N",0)'
reject "P after F"              'Dictionary disabled' 'print "AD", pack("N",4096), "D", pack("N",4096), "x" x 4096,
                                       "F", pack("N",0), "P", pack("N",0)'
reject "P after C"              'Invalid dictionary' 'print "AD", pack("N",4096), "D", pack("N",4096), "x" x 4096,
                                       "C", pack("N",0), "P", pack("N",0)'

# ---------------------------------------------------------------
head_ "command line"
# ---------------------------------------------------------------
cli() {
    local name="$1" want="$2"; shift 2
    perl "$SWISS" "$@" < /dev/null > /dev/null 2>&1
    local rc=$?
    [ "$rc" = "$want" ] && ok "$name (exit $rc)" || bad "$name" "expected exit $want, got $rc"
}
cli "no arguments"      2
cli "unknown mode"      2 frobnicate
cli "extra arguments"   2 compress extra
cli "--help"            0 --help
cli "-h"                0 -h

perl "$SWISS" --help 2>/dev/null | grep -q 'Usage:' \
    && ok "--help prints usage on stdout" \
    || bad "--help" "no usage text on stdout"


# ---------------------------------------------------------------
head_ "a non-blocking stdin does not truncate the stream"
# ---------------------------------------------------------------
# O_NONBLOCK lives on the open file description and is inherited across
# fork+exec, so a pipeline can hand us a stdin where sysread() returns
# undef/EAGAIN every time the writer is momentarily behind. Treating that
# as clean EOF loses data *and still exits 0*, which is the worst failure
# mode a compressor can have.
perl -e '
    use strict; use warnings;
    use Fcntl qw(F_GETFL F_SETFL O_NONBLOCK);
    use Time::HiRes qw(usleep);
    $SIG{PIPE} = "IGNORE";
    my ($script, $out) = @ARGV;
    pipe(my $r, my $w) or die "pipe: $!";
    my $fl = fcntl($r, F_GETFL, 0) or die "fcntl: $!";
    fcntl($r, F_SETFL, $fl | O_NONBLOCK) or die "fcntl set: $!";
    my $pid = fork() // die "fork: $!";
    if (!$pid) {
        close $w;
        open(STDIN, "<&", $r) or die;
        open(STDOUT, ">", $out) or die;
        exec("perl", $script, "compress") or die "exec: $!";
    }
    close $r;
    binmode $w;
    my $blk = pack("C*", map { $_ % 251 } 1..4096);
    for (1 .. 200) {
        print $w $blk;
        usleep(500) if $_ % 20 == 0;   # let the reader drain and hit EAGAIN
    }
    close $w;
    waitpid($pid, 0);
' "$SWISS" "$WORK/nb.ad" 2>/dev/null
got=$(swiss decompress < "$WORK/nb.ad" 2>/dev/null | wc -c)
want=$((4096*200))
if [ "$got" = "$want" ]; then
    ok "non-blocking stdin preserves all $got bytes"
else
    bad "non-blocking stdin" "expected $want bytes, got $got (silent truncation)"
fi

# ---------------------------------------------------------------
printf '\n%s\n' "----------------------------------------"
printf 'passed: %d   failed: %d\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ] || exit 1
