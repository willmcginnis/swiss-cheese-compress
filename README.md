# swiss-cheese-compress

A block-level compressor for data that is mostly holes and repeats — disk
images, VM volumes, sparse backups. It does three things and nothing else:

* runs of zero blocks become a length, not data;
* blocks it has seen before become a back-reference;
* everything else is stored verbatim.

That makes it fast and streaming (single pass, bounded memory, no seeking on
input), and useless on data that is already compressed. It is not a
replacement for gzip/zstd — it is the pass you run *before* one of those, or
instead of one when you care about throughput more than ratio.

## Usage

```sh
swiss-cheese-compress.pl compress   < disk.img > disk.img.ad
swiss-cheese-compress.pl decompress < disk.img.ad > disk.img
```

It is a plain stdin→stdout filter, so it composes:

```sh
dd if=/dev/sda | swiss-cheese-compress.pl compress | zstd > sda.ad.zst
```

Decompressing to a **seekable** file recreates zero runs as real filesystem
holes (`sysseek` past them), so the result is sparse. Decompressing to a pipe
writes the zeros out for real.

### Tuning

The defaults are reasonable; every knob is an environment variable, and they
apply to compression only. The block size travels in the stream header, so
decompression always follows the file rather than the environment.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SWISS_BLOCK_SIZE` | 4096 | dedupe/zero block size in bytes |
| `SWISS_MAX_DICT_BLOCKS` | 32768 | dictionary entries before it is reset |
| `SWISS_WARM_BLOCKS` | 1024 | blocks sampled per warm-up window |
| `SWISS_MIN_HIT_RATE` | 0.05 | duplicate rate needed to keep dedupe on |
| `SWISS_WARM_STRIKES` | 3 | cold windows before dedupe is frozen off |
| `SWISS_READ_SIZE` | 4 MiB | streaming read size |
| `SWISS_WRITE_BUF_SIZE` | 1 MiB | output batched before each `syswrite` |

Dictionary memory is `MAX_DICT_BLOCKS * BLOCK_SIZE` (~128 MiB by default) on
*both* sides — the compressor holds blocks to compare against, the decoder
holds them to resolve back-references. Lowering either knob lowers both.

### Adaptivity

Dedupe costs a hash lookup and a dictionary entry per block, which is wasted
on incompressible input. The compressor samples `WARM_BLOCKS` non-zero blocks
at a time and measures the duplicate rate:

* a window at or above `MIN_HIT_RATE` → dedupe stays on for the whole stream;
* `WARM_STRIKES` consecutive windows below it → dedupe is frozen off, the
  dictionary is dropped on both sides, and literals start coalescing.

The strike count matters: a single cold window is not enough to give up,
because plenty of real files (an encrypted header followed by sparse payload,
a tarball that starts with a compressed member) only become repetitive later.

## Stream format

All integers are big-endian unsigned 32-bit (`pack('N')`).

```
header   "AD" <block_size:4>
chunk    <type:1> <value:4> [payload]
```

The stream is a header followed by chunks until EOF. There is no trailer and
no checksum — see *Limitations*.

| Type | Value | Payload | Meaning |
| --- | --- | --- | --- |
| `Z` | byte count | — | that many zero bytes (a hole) |
| `D` | byte length | that many bytes | literal data |
| `P` | dictionary id | — | re-emit dictionary entry `id` |
| `C` | 0 | — | clear the dictionary |
| `F` | 0 | — | clear the dictionary and disable it permanently |

The dictionary is implicit and must stay in lockstep on both sides. The single
rule that keeps it there:

> A `D` chunk enters the dictionary if and only if the dictionary is enabled
> and its length is exactly `block_size`, and it is assigned the next
> sequential id starting from 0.

So sub-block literals (the file's tail) and coalesced literal runs never
consume an id. The encoder only coalesces literals *after* emitting `F`, which
is what makes that safe.

`Z` and `D` lengths are not required to be a multiple of `block_size`, which
is what lets consecutive zero blocks collapse into one `Z`.

### Compatibility

The format is unchanged from the original implementation, in both directions:
streams written by this version decode with a v1 reader, and v1 streams decode
here. `tests/v1-codec.pl` is a deliberately naive independent implementation
of the format, and the suite pushes every fixture through both directions
against it to keep that honest.

## Tests

```sh
tests/run-tests.sh
```

Covers round trips (seekable and piped) across ~16 fixtures, zero/literal
coalescing, dictionary rollover, non-default block sizes, both directions of
v1 format compatibility, malformed-input rejection, the CLI, and the
non-blocking-stdin case described below.

## Limitations

* **No integrity check.** The format carries no checksum and no total length,
  so silent corruption in a stored `.ad` file decodes to silently corrupt
  output. If that matters, wrap it (`... | zstd`, which does checksum) or add
  a trailer chunk — note that a new chunk type breaks v1 readers.
* **Ratio only comes from holes and exact block repeats.** Insert one byte
  near the front of a file and every subsequent block shifts out of alignment,
  so nothing dedupes. Content-defined chunking would fix this and is a format
  change.
* **Dictionary reset is all-or-nothing.** When it fills, it is cleared
  entirely rather than evicted from, so a long stream repeatedly forgets
  everything. An LRU policy would need a format change to express eviction.
* **`F` is permanent.** Once dedupe is frozen off it cannot come back on for
  that stream, because the format has no "re-enable" chunk.

## License

MIT — see [LICENSE](LICENSE).
