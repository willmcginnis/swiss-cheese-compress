#!/usr/bin/env perl
use strict;
use warnings;
use Errno ();
use Fcntl qw(SEEK_CUR);

# ============================================================
# CONFIGURATION
#
# Every knob can be overridden from the environment (SWISS_*),
# which keeps the defaults honest and makes the rare code paths
# (dictionary rollover, warm-up freeze) cheap to test.
# ============================================================

sub cfg_num {
    my ($name, $default) = @_;
    my $v = $ENV{"SWISS_$name"};
    return $default unless defined $v && $v ne '';
    die "SWISS_$name: expected a number, got '$v'\n"
        unless $v =~ /\A[0-9]+(?:\.[0-9]+)?\z/;
    return $v + 0;
}

# Dedupe / zero-block size (bytes)
my $BLOCK_SIZE      = cfg_num('BLOCK_SIZE', 4096);

# Streaming read size
my $READ_SIZE       = cfg_num('READ_SIZE', 4 * 1024 * 1024);   # 4 MiB

# Output is batched into this many bytes before hitting syswrite()
my $WRITE_BUF_SIZE  = cfg_num('WRITE_BUF_SIZE', 1024 * 1024);  # 1 MiB

# A zero read size would look exactly like a clean EOF, which is a silent
# truncation rather than an error, so reject it up front.
die "SWISS_READ_SIZE must be positive\n"      unless $READ_SIZE > 0;
die "SWISS_WRITE_BUF_SIZE must be positive\n" unless $WRITE_BUF_SIZE > 0;

# Max distinct blocks in dictionary before we clear it.
# Both sides hold the block payloads -- the compressor to compare against,
# the decoder to resolve back-references -- so this bounds dictionary RAM
# at MAX_DICT_BLOCKS * BLOCK_SIZE (~128 MiB) on each side.
my $MAX_DICT_BLOCKS = cfg_num('MAX_DICT_BLOCKS', 32768);

# Adaptive warm-up: sample WARM_BLOCKS full non-zero blocks at a time and
# require MIN_HIT_RATE duplicates to keep dedupe on. Dedupe is only frozen
# after WARM_STRIKES consecutive windows come back cold, so a file that
# merely *starts* with incompressible data still gets deduped.
my $WARM_BLOCKS     = cfg_num('WARM_BLOCKS', 1024);
my $MIN_HIT_RATE    = cfg_num('MIN_HIT_RATE', 0.05);
my $WARM_STRIKES    = cfg_num('WARM_STRIKES', 3);

# Coalescing limits. A 'Z' or 'D' length field is 32-bit, and the decoder
# buffers a whole 'D' payload in memory, so both runs stay well bounded.
my $MAX_ZERO_RUN    = 1024 * 1024 * 1024;      # 1 GiB per Z chunk
my $MAX_LITERAL_RUN = 1024 * 1024;             # 1 MiB per coalesced D chunk

# Limits applied to *untrusted* input while decompressing, so a corrupt or
# hostile stream can't talk us into a multi-gigabyte allocation.
my $MAX_BLOCK_SIZE  = 64 * 1024 * 1024;
my $MAX_CHUNK_BYTES = 64 * 1024 * 1024;

# ============================================================
# I/O HELPERS
#
# sysread/syswrite can fail with EINTR (any signal) or EAGAIN (a
# non-blocking stdin/stdout, which pipelines do hand us). Treating either
# as end-of-stream silently truncates the output, so both are retried and
# every other error is fatal.
# ============================================================

sub wait_io {
    my ($fh, $for_write) = @_;
    my $vec = '';
    vec($vec, fileno($fh), 1) = 1;
    if ($for_write) { select(undef, $vec, undef, undef) }
    else            { select($vec, undef, undef, undef) }
}

sub write_all {
    my ($fh, $data_ref) = @_;
    my $len = length($$data_ref);
    my $off = 0;
    while ($len > 0) {
        my $w = syswrite($fh, $$data_ref, $len, $off);
        unless (defined $w) {
            next if $!{EINTR};
            if ($!{EAGAIN}) { wait_io($fh, 1); next }
            die "syswrite failed: $!\n";
        }
        die "syswrite wrote 0 bytes (pipe closed?)\n" if $w == 0;
        $len -= $w;
        $off += $w;
    }
}

# One sysread attempt, retried through EINTR/EAGAIN. Returns bytes read
# (0 at EOF); dies on any real error.
sub read_some {
    my ($fh, $buf_ref, $len, $off) = @_;
    while (1) {
        my $r = defined $off ? sysread($fh, $$buf_ref, $len, $off)
                             : sysread($fh, $$buf_ref, $len);
        return $r if defined $r;
        next if $!{EINTR};
        if ($!{EAGAIN}) { wait_io($fh, 0); next }
        die "sysread failed: $!\n";
    }
}

# Read exactly $len bytes, or:
#   - return undef if clean EOF before any bytes
#   - die if EOF occurs mid-chunk
sub read_n {
    my ($fh, $len) = @_;
    my $buf = '';
    my $got = 0;
    while ($got < $len) {
        my $r = read_some($fh, \$buf, $len - $got, $got);
        if ($r == 0) {
            return undef if $got == 0;
            die "Unexpected EOF (wanted $len bytes, got $got)\n";
        }
        $got += $r;
    }
    return $buf;
}

# Buffered writer ---------------------------------------------
#
# A 4 KiB block costs a 5-byte header plus a payload write. Issuing those
# as two syswrite() calls each makes the whole program syscall-bound, so
# chunks are batched and flushed at $WRITE_BUF_SIZE.

sub wr_new { my ($fh) = @_; return { fh => $fh, buf => '' } }

sub wr_flush {
    my ($w) = @_;
    return unless length $w->{buf};
    write_all($w->{fh}, \$w->{buf});
    $w->{buf} = '';
}

sub wr_put {
    my ($w, $data) = @_;
    $w->{buf} .= $data;
    wr_flush($w) if length($w->{buf}) >= $WRITE_BUF_SIZE;
}

sub wr_put_slice {
    my ($w, $src_ref, $off, $len) = @_;
    $w->{buf} .= substr($$src_ref, $off, $len);
    wr_flush($w) if length($w->{buf}) >= $WRITE_BUF_SIZE;
}

# Chunk emitters ---------------------------------------------

sub emit_z {
    my ($w, $len) = @_;
    wr_put($w, 'Z' . pack('N', $len));
}

sub emit_d {
    my ($w, $buf_ref, $off, $len) = @_;
    wr_put($w, 'D' . pack('N', $len));
    wr_put_slice($w, $buf_ref, $off, $len);
}

sub emit_p {
    my ($w, $id) = @_;
    wr_put($w, 'P' . pack('N', $id));
}

sub emit_c {
    my ($w) = @_;
    wr_put($w, 'C' . pack('N', 0));
}

# 'F' = freeze dictionary (permanently disable dedupe)
sub emit_f {
    my ($w) = @_;
    wr_put($w, 'F' . pack('N', 0));
}

# ============================================================
# COMPRESSOR
# ============================================================

sub compress_stream {
    my ($in, $out) = @_;
    binmode($in);
    binmode($out);

    die "Invalid block size: $BLOCK_SIZE\n"
        unless $BLOCK_SIZE > 0 && $BLOCK_SIZE <= $MAX_BLOCK_SIZE;

    my $w = wr_new($out);

    # Header: "AD" + block size
    wr_put($w, "AD" . pack('N', $BLOCK_SIZE));

    my %dict;                        # block string -> id
    my $next_id    = 0;
    my $zero_block = "\0" x $BLOCK_SIZE;

    # Adaptive state:
    #   'unknown' : warm-up phase (measuring hit-rate)
    #   'on'      : dedupe always on
    #   'off'     : dedupe permanently disabled (no dict)
    my $dedupe_state = 'unknown';
    my $warm_seen    = 0;
    my $warm_hits    = 0;
    my $warm_strikes = 0;

    my $carry = '';
    my $buf   = '';

    # Consecutive zero blocks collapse into one Z chunk, and (once dedupe
    # is frozen off) consecutive literal blocks collapse into one D chunk.
    # Both save 5 bytes per block and, more importantly, keep the chunk
    # count proportional to the *structure* of the data rather than its
    # length.
    my $zero_run = 0;
    my $lit_off  = 0;
    my $lit_len  = 0;

    my $flush_zero = sub {
        return unless $zero_run;
        emit_z($w, $zero_run);
        $zero_run = 0;
    };
    my $flush_lit = sub {
        return unless $lit_len;
        emit_d($w, \$carry, $lit_off, $lit_len);
        $lit_len = 0;
    };

    while (1) {
        my $r = read_some($in, \$buf, $READ_SIZE);
        last if $r == 0;
        $carry .= $buf;

        my $off   = 0;
        my $total = length($carry);

        while ($total - $off >= $BLOCK_SIZE) {
            my $block = substr($carry, $off, $BLOCK_SIZE);

            # Zero-block fast path (never enters dictionary)
            if ($block eq $zero_block) {
                $flush_lit->()  if $lit_len;
                $zero_run += $BLOCK_SIZE;
                $flush_zero->() if $zero_run >= $MAX_ZERO_RUN;
                $off += $BLOCK_SIZE;
                next;
            }

            $flush_zero->() if $zero_run;

            # If dedupe is permanently off, accumulate a literal run.
            if ($dedupe_state eq 'off') {
                $lit_off = $off unless $lit_len;   # start of a fresh run
                $lit_len += $BLOCK_SIZE;
                $flush_lit->() if $lit_len >= $MAX_LITERAL_RUN;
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
                    if ($warm_hits / $warm_seen >= $MIN_HIT_RATE) {
                        $dedupe_state = 'on';
                    }
                    elsif (++$warm_strikes >= $WARM_STRIKES) {
                        # Dedupe permanently OFF: drop the dictionary and
                        # tell the decoder to do the same.
                        $dedupe_state = 'off';
                        %dict    = ();
                        $next_id = 0;
                        emit_f($w);
                        $lit_off = $off;
                        $lit_len = $BLOCK_SIZE;
                        $off += $BLOCK_SIZE;
                        next;
                    }
                    else {
                        # Cold window, but not enough to give up yet.
                        # Keep the dictionary: the next window measures
                        # whether dedupe pays off *from here on*.
                        $warm_seen = 0;
                        $warm_hits = 0;
                    }
                }
            }

            if ($hit) {
                emit_p($w, $dict{$block});
            } else {
                emit_d($w, \$carry, $off, $BLOCK_SIZE);
                $dict{$block} = $next_id++;
                if ($next_id >= $MAX_DICT_BLOCKS) {
                    emit_c($w);
                    %dict    = ();
                    $next_id = 0;
                }
            }

            $off += $BLOCK_SIZE;
        }

        # Pending literals point into $carry, so they must be emitted
        # before it is re-sliced.
        $flush_lit->() if $lit_len;

        # Preserve tail for next read
        if ($off > 0) {
            $carry = substr($carry, $off);
        }
    }

    # Tail (< BLOCK_SIZE) is a simple literal (never in the dictionary),
    # unless it is all zeros, in which case it extends the zero run.
    if (length $carry) {
        if ($carry !~ /[^\0]/) {
            $zero_run += length($carry);
        } else {
            $flush_zero->();
            emit_d($w, \$carry, 0, length($carry));
        }
    }
    $flush_zero->();

    wr_flush($w);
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
    die "Missing or truncated header\n" unless defined $hdr;
    my ($sig, $bs_raw) = unpack('a2 a4', $hdr);
    die "Not an AD stream\n" unless $sig eq 'AD';
    my $block_size = unpack('N', $bs_raw);
    die "Invalid block size in header: $block_size\n"
        unless $block_size > 0 && $block_size <= $MAX_BLOCK_SIZE;

    my $w = wr_new($out);

    # Probe seekability once rather than per zero-run.
    my $seekable   = defined sysseek($out, 0, SEEK_CUR);
    my $zero_chunk = $seekable ? '' : "\0" x $WRITE_BUF_SIZE;

    my @dict;
    my $dict_enabled = 1;  # becomes 0 if we see 'F'

    while (1) {
        my $ch_hdr = read_n($in, 5);
        last unless defined $ch_hdr;            # clean EOF

        my ($type, $raw) = unpack('a a4', $ch_hdr);
        my $val = unpack('N', $raw);

        if ($type eq 'Z') {
            my $len = $val;
            next unless $len;
            if ($seekable) {
                # Buffered bytes have to land before we move the cursor.
                wr_flush($w);
                defined sysseek($out, $len, SEEK_CUR)
                    or die "Seek failed: $!\n";
            } else {
                my $remain = $len;
                while ($remain > 0) {
                    my $n = $remain > length($zero_chunk)
                          ? length($zero_chunk) : $remain;
                    wr_put_slice($w, \$zero_chunk, 0, $n);
                    $remain -= $n;
                }
            }

        } elsif ($type eq 'D') {
            my $len = $val;
            die "D chunk of $len bytes exceeds the $MAX_CHUNK_BYTES limit\n"
                if $len > $MAX_CHUNK_BYTES;
            if ($len) {
                my $data = read_n($in, $len);
                die "Truncated D chunk (expected $len bytes)\n"
                    unless defined $data;
                wr_put($w, $data);
                # A literal only enters the dictionary if it is exactly one
                # block; coalesced runs are only emitted once the encoder
                # has frozen the dictionary, so the two sides stay in step.
                push @dict, $data if $dict_enabled && $len == $block_size;
            }

        } elsif ($type eq 'P') {
            die "Dictionary disabled but P chunk encountered\n"
                unless $dict_enabled;
            die "Invalid dictionary id $val\n" if $val > $#dict;
            wr_put($w, $dict[$val]);

        } elsif ($type eq 'C') {
            @dict = ();

        } elsif ($type eq 'F') {
            # Freeze dictionary permanently: clear and disable
            @dict         = ();
            $dict_enabled = 0;

        } else {
            die "Unknown chunk type '$type'\n";
        }
    }

    wr_flush($w);

    # A stream ending in a hole leaves the cursor past EOF, so a regular
    # file needs an explicit extend. Character devices and pipes neither
    # need nor support this.
    if ($seekable && -f $out) {
        my $pos = sysseek($out, 0, SEEK_CUR);
        die "Failed to read output position: $!\n" unless defined $pos;
        truncate($out, $pos) or die "truncate failed: $!\n";
    }
}

# ============================================================
# MAIN (STREAM FILTER)
# ============================================================

sub usage {
    my ($fh, $code) = @_;
    print $fh <<"END";
Usage: $0 {compress|decompress} < in > out

A block-level "swiss cheese" compressor: runs of zero blocks become holes,
repeated blocks become back-references, everything else is stored as-is.
Reads stdin, writes stdout.

Options:
  -h, --help   show this message

Environment overrides (compression only; the block size travels in the
stream header, so decompression always follows the file):
  SWISS_BLOCK_SIZE=$BLOCK_SIZE       dedupe/zero block size in bytes
  SWISS_MAX_DICT_BLOCKS=$MAX_DICT_BLOCKS  dictionary entries before a reset
  SWISS_WARM_BLOCKS=$WARM_BLOCKS       blocks sampled per warm-up window
  SWISS_MIN_HIT_RATE=$MIN_HIT_RATE      duplicate rate needed to keep dedupe on
  SWISS_WARM_STRIKES=$WARM_STRIKES         cold windows before dedupe is frozen off
  SWISS_READ_SIZE=$READ_SIZE     streaming read size in bytes
  SWISS_WRITE_BUF_SIZE=$WRITE_BUF_SIZE  output batched before each syswrite

See README.md for the stream format and tuning notes.
END
    exit $code;
}

binmode(STDIN);
binmode(STDOUT);

my $mode = @ARGV ? shift @ARGV : '';
usage(\*STDOUT, 0) if $mode eq '-h' || $mode eq '--help';
usage(\*STDERR, 2) if @ARGV;

if    ($mode eq 'compress')   { compress_stream(\*STDIN, \*STDOUT) }
elsif ($mode eq 'decompress') { decompress_stream(\*STDIN, \*STDOUT) }
else                          { usage(\*STDERR, 2) }
