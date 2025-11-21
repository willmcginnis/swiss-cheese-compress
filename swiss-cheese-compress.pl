#!/usr/bin/env perl
use strict;
use warnings;
use Fcntl qw(SEEK_CUR);

# ============================================================
# CONFIGURATION
# ============================================================

# Dedupe / zero-block size (bytes)
my $BLOCK_SIZE      = 4096;

# Streaming read size
my $READ_SIZE       = 4 * 1024 * 1024;   # 4 MiB

# Max distinct blocks in dictionary before we clear it
# MAX_DICT_BLOCKS * BLOCK_SIZE  ≈ dictionary payload RAM
my $MAX_DICT_BLOCKS = 32768;            # ~128 MiB of raw block payload

# One-shot adaptive warm-up
my $WARM_BLOCKS     = 1024;             # number of full non-zero blocks to sample
my $MIN_HIT_RATE    = 0.05;             # require 5% hits to keep dedupe ON

# ============================================================
# I/O HELPERS
# ============================================================

sub write_all {
    my ($fh, $data_ref) = @_;
    my $len = length($$data_ref);
    my $off = 0;
    while ($len > 0) {
        my $w = syswrite($fh, $$data_ref, $len, $off);
        die "syswrite failed: $!" unless defined $w;
        die "syswrite wrote 0 bytes (pipe closed?)" if $w == 0;
        $len  -= $w;
        $off  += $w;
    }
}

# Read exactly $len bytes, or:
#   - return undef if clean EOF before any bytes
#   - die if EOF occurs mid-chunk or sysread fails
sub read_n {
    my ($fh, $len) = @_;
    my $buf = '';
    my $got = 0;
    while ($got < $len) {
        my $r = sysread($fh, $buf, $len - $got, $got);
        die "sysread failed: $!" unless defined $r;
        if ($r == 0) {
            return undef if $got == 0;
            die "Unexpected EOF (wanted $len bytes, got $got)";
        }
        $got += $r;
    }
    return $buf;
}

# Chunk emitters ---------------------------------------------

sub emit_z {
    my ($fh, $len) = @_;
    my $hdr = 'Z' . pack('N', $len);
    write_all($fh, \$hdr);
}

sub emit_d {
    my ($fh, $buf_ref, $off, $len) = @_;
    my $hdr = 'D' . pack('N', $len);
    write_all($fh, \$hdr);
    my $chunk = substr($$buf_ref, $off, $len);
    write_all($fh, \$chunk);
}

sub emit_p {
    my ($fh, $id) = @_;
    my $hdr = 'P' . pack('N', $id);
    write_all($fh, \$hdr);
}

sub emit_c {
    my ($fh) = @_;
    my $hdr = 'C' . pack('N', 0);
    write_all($fh, \$hdr);
}

# 'F' = freeze dictionary (permanently disable dedupe)
sub emit_f {
    my ($fh) = @_;
    my $hdr = 'F' . pack('N', 0);
    write_all($fh, \$hdr);
}

# ============================================================
# COMPRESSOR - ONE-SHOT ADAPTIVITY
# ============================================================

sub compress_stream {
    my ($in, $out) = @_;
    binmode($in);
    binmode($out);

    # Header: "AD" + block size
    my $header = "AD" . pack('N', $BLOCK_SIZE);
    write_all($out, \$header);

    my %dict;                        # block string -> id
    my $next_id     = 0;
    my $zero_block  = "\0" x $BLOCK_SIZE;

    # Adaptive state:
    #   'unknown' : warm-up phase (measuring hit-rate)
    #   'on'      : dedupe always on
    #   'off'     : dedupe permanently disabled (no dict)
    my $dedupe_state = 'unknown';
    my $warm_seen    = 0;
    my $warm_hits    = 0;

    my $carry = '';
    my $buf;

    while (1) {
        my $r = sysread($in, $buf, $READ_SIZE);
        last unless defined $r && $r > 0;
        $carry .= $buf;

        my $off   = 0;
        my $total = length($carry);

        while ($total - $off >= $BLOCK_SIZE) {
            my $block = substr($carry, $off, $BLOCK_SIZE);

            # Zero-block fast path (never enters dictionary)
            if ($block eq $zero_block) {
                emit_z($out, $BLOCK_SIZE);
                $off += $BLOCK_SIZE;
                next;
            }

            # If dedupe permanently off, emit literal and move on
            if ($dedupe_state eq 'off') {
                emit_d($out, \$carry, $off, $BLOCK_SIZE);
                $off += $BLOCK_SIZE;
                next;
            }

            # dedupe_state is 'unknown' or 'on' here
            my $hit = exists $dict{$block};

            # Warm-up accounting (only while 'unknown')
            if ($dedupe_state eq 'unknown') {
                $warm_seen++;
                $warm_hits++ if $hit;

                if ($warm_seen >= $WARM_BLOCKS) {
                    my $rate = $warm_seen ? ($warm_hits / $warm_seen) : 0;
                    if ($rate >= $MIN_HIT_RATE) {
                        $dedupe_state = 'on';
                    } else {
                        # Dedupe permanently OFF: clear local dict and tell decoder
                        $dedupe_state = 'off';
                        %dict    = ();
                        $next_id = 0;
                        emit_f($out);   # freeze dictionary on decode side
                        # For this very block, we now treat it as a plain literal
                        emit_d($out, \$carry, $off, $BLOCK_SIZE);
                        $off += $BLOCK_SIZE;
                        next;
                    }
                }
            }

            # If we get here, dedupe_state is 'unknown' or 'on'
            if ($hit) {
                emit_p($out, $dict{$block});
            } else {
                emit_d($out, \$carry, $off, $BLOCK_SIZE);
                $dict{$block} = $next_id++;
                if ($next_id >= $MAX_DICT_BLOCKS) {
                    emit_c($out);
                    %dict    = ();
                    $next_id = 0;
                }
            }

            $off += $BLOCK_SIZE;
        }

        # Preserve tail for next read
        if ($off > 0) {
            $carry = substr($carry, $off);
        }
    }

    # Tail (< BLOCK_SIZE) is a simple literal (never in dictionary)
    if (length $carry) {
        emit_d($out, \$carry, 0, length($carry));
    }
}

# ============================================================
# DECOMPRESSOR
# ============================================================

sub decompress_stream {
    my ($in, $out) = @_;
    binmode($in);
    binmode($out);

    # Header: "AD" + 4-byte block size
    my $hdr = read_n($in, 6);
    die "Missing or truncated header" unless defined $hdr && length($hdr) == 6;
    my ($sig, $bs_raw) = unpack('a2 a4', $hdr);
    die "Not an AD stream" unless $sig eq 'AD';
    my $bs = unpack('N', $bs_raw);
    die "Invalid block size in header: $bs" unless $bs > 0;
    $BLOCK_SIZE = $bs;

    my @dict;
    my $dict_enabled = 1;  # becomes 0 if we see 'F'

    while (1) {
        my $ch_hdr = read_n($in, 5);
        last unless defined $ch_hdr;            # clean EOF
        die "Truncated chunk header" unless length($ch_hdr) == 5;

        my ($type, $raw) = unpack('a a4', $ch_hdr);
        my $val = unpack('N', $raw);

        if ($type eq 'Z') {
            my $len = $val;
            my $pos = sysseek($out, 0, SEEK_CUR);
            if (defined $pos) {
                # Seekable: create sparse hole
                sysseek($out, $len, SEEK_CUR) or die "Seek failed: $!";
            } else {
                # Not seekable: write actual zeros
                my $remain = $len;
                my $chunk  = "\0" x $BLOCK_SIZE;
                while ($remain > 0) {
                    my $w     = $remain > $BLOCK_SIZE ? $BLOCK_SIZE : $remain;
                    my $piece = substr($chunk, 0, $w);
                    write_all($out, \$piece);
                    $remain -= $w;
                }
            }

        } elsif ($type eq 'D') {
            my $len  = $val;
            my $data = read_n($in, $len);
            die "Truncated D chunk (expected $len bytes)"
                unless defined $data && length($data) == $len;

            write_all($out, \$data);
            # Only store full-block literals in the dictionary if dict is enabled
            push @dict, $data if $dict_enabled && $len == $BLOCK_SIZE;

        } elsif ($type eq 'P') {
            die "Dictionary disabled but P chunk encountered"
                unless $dict_enabled;
            my $id = $val;
            die "Invalid dictionary id $id" if $id > $#dict;
            my $blk = $dict[$id];
            write_all($out, \$blk);

        } elsif ($type eq 'C') {
            @dict = ();

        } elsif ($type eq 'F') {
            # Freeze dictionary permanently: clear and disable
            @dict         = ();
            $dict_enabled = 0;

        } else {
            die "Unknown chunk type '$type'";
        }
    }

    # If writing to a seekable file, ensure final size is correct
    my $pos = sysseek($out, 0, SEEK_CUR);
    if (defined $pos) {
        truncate($out, $pos) or die "truncate failed: $!";
    }
}

# ============================================================
# MAIN (STREAM FILTER)
# ============================================================

binmode(STDIN);
binmode(STDOUT);

my $mode = shift @ARGV || '';
if    ($mode eq 'compress')   { compress_stream(\*STDIN, \*STDOUT); }
elsif ($mode eq 'decompress') { decompress_stream(\*STDIN, \*STDOUT); }
else {
    die "Usage: $0 {compress|decompress} < in > out\n";
}
