# Roadmap — what's left

Feature by feature, in the order they should land. [DESIGN.md](../DESIGN.md) is why; this is what
and when. One section per feature: what it is, why now, where it goes, and the check that says
it's done.

Ordering rule: **anything a real feed needs before anything a service needs.** The pipeline is
correct and fast on a demo feed; it cannot yet read a feed behind a header. That is a day of
work. The queue/Kafka/worker tier is weeks, and nothing is asking for it yet.

## State at HEAD (verified, not remembered)

| Piece | State |
|---|---|
| `run()` pipeline, batching, metrics, issue reporting | done, 173 tests green — gzip unzips itself |
| CSV + XML parsers, no deps | done — `encoding` takes any TextDecoder label, stated not sniffed |
| `@gristmill/coerce` money/date/int/stock | done |
| `SourceReader` over `fetch` | done — no headers, no auth. One round trip: `open()` returns its own stat |
| `SourceReader` over the filesystem | done — ranged, etag from `size:mtimeMs`, `example:file` runs on it |
| Fixture server + generator | done |
| Resume, S3, ingress, events, JSONL | not started |

Two corrections worth recording, because both were believed otherwise:

- `run()` **never passes a range.** `open(ref)` is called with one argument
  ([pipeline.ts:104](../packages/core/src/pipeline.ts#L104)), so the `SourceReader` range parameter,
  `SourceStat.acceptsRanges` and `RangeUnsupported` are a port with no caller. Resume is not
  half-built; it is unbuilt.
- The encoding / `decompress` / file-source work described in an earlier session **was not in this
  tree**. No commit, no stash, no recoverable blob. All three have since been rebuilt from scratch,
  as features 1 to 3.

---

## Tier 1 — read the feeds that exist (days)

Sized against 16 real affiliate providers (Awin, Bol, Rakuten, TradeTracker, Partnerize,
Skimlinks, Google Merchant). The parsers already handle every one of their XML/CSV *shapes*. Every
remaining failure is transport or decode.

### 1. File `SourceReader` — **done**

`packages/sources/src/file.ts`. `example:file` imports 250k rows off `/tmp`, and a ranged open
splices back into the whole file byte for byte.

Two things the plan did not say, both found while building it:

- **A range starting past the end has to throw.** `createReadStream` answers it with an empty
  stream, and a resume that reads zero bytes looks exactly like a feed that finished.
- **`@gristmill/adapter-file` was never created.** The split that matters is dependency weight,
  not adapter count: `fetch` and `node:fs` are both already there, so `adapter-fetch` became
  `@gristmill/sources` and holds both. S3 still gets its own package — nobody should install the
  AWS SDK to read a file.

### 2. `encoding` on the parsers — **done**

One option and one constructor argument each, as planned. `iso-8859-1`, `windows-1252` and
`utf-16le` all work, an unknown label throws `RangeError` rather than falling back to UTF-8, and
the declaration is still never consulted.

Three notes from building it:

- **The fixture `charset=` param was not built.** Its only consumer would have been a test weaker
  than the one that replaced it: the parser suites assert on hand-built bytes, which pin exactly
  where a chunk boundary lands and let a 1-byte chunk split every UTF-16 unit. A server round trip
  cannot do either. `Buffer` also has no windows-1252 encoder, so the generator could not have
  produced the one charset that distinguishes itself from latin-1.
- **The value is in the negative assertion.** Each encoding test also decodes the same bytes as
  UTF-8 and asserts the result is *wrong but not an error* — that silence is the whole reason the
  label is caller-stated.
- **csv.ts never flushed its decoder.** `xml.ts` ended with `decoder.decode()` to recover a
  character split across the last chunk; `csv.ts` dropped those bytes silently. Now both keep the
  replacement character, which says the feed was truncated.

### 3. `decompress` on `run()` — **done**

**A gzipped body is unzipped, always, with nothing to configure.** `run()` peeks two bytes for
`1f 8b` after the byte counter — so `mbPerSec` stays wire bytes — and passes anything else through
untouched. A provider that ships `.gz` some days and plain others needs no option and no branch.
Unlike a charset, that magic is a definitive marker rather than a guess, which is why reading it is
not the sniffing feature 2 refuses.

`decompress: "gzip" | "deflate" | "deflate-raw"` remains for the bodies detection cannot identify.
Deflate has no header, so it has to be named; naming a format that isn't there fails the run. The
option started as a four-member union with `"auto"` in it, which was the wrong shape — the caller
who could correctly choose between `"auto"` and `"gzip"` already knows what today's file is, and
the caller who doesn't was the reason for the feature.

It lives in `run()` rather than in the parsers because decompression is not parsing. A parser
cannot scan text without decoding it, so `encoding` parameterises something it already does;
nothing about gzip is CSV's or XML's business, and putting it there would implement it once per
format.

- **The planned check tested the wrong gzip.** `server.ts?gzip=1` used to set
  `content-encoding: gzip`, so `fetch` undid it before the pipeline saw a byte — that is HTTP
  transport gzip, not the `.csv.gz` *object* this feature is for, and asserting on it would have
  proved only that undici decompresses. `gzip=1` now serves the object and `gzip=transport` keeps
  the old behaviour, so both halves of the distinction are reachable. Core's own tests still build
  gzipped bytes in memory, where its other source fakes live; the HTTP round trip is asserted in
  `packages/sources` and demonstrated by `example:gzip` (250k rows, 7.5 MB on the wire against
  52.9 MB plain).
- **The trade is `chunkBytes`.** The cap is applied to wire bytes, so `parse` receives whatever
  they inflate to — around 5x on a text feed, which DESIGN's size sweep prices at ~16 MB of RSS.
  Moving the cap after the decompressor would restore it and cost the pull-source timing that
  keeps `fetch` and `parse` separable. Not worth it until a measurement says otherwise.
- **A compressed feed is the one place RSS stops being a horizontal line.** `DecompressionStream`
  pulls its input whether or not anyone is reading its output, so the source drains at full speed
  and hard constraint 2 bends. Measured, fixture compressing in a child process, slow sink:

  | wire | plain RSS | wire | gzip RSS |
  |---|---|---|---|
  | 170 MB | 269 MB | 24 MB | 224 MB |
  | 691 MB | 269 MB | 96 MB | 322 MB |
  | 1386 MB | 269 MB | 386 MB | 426 MB |

  Plain is flat across an 8x range. Compressed grows about +40 MB per doubling of the *compressed*
  size — sublinear, so a 4 GB `.csv.gz` extrapolates to ~560 MB rather than to the whole file.
  Survivable, and worth knowing before someone reads constraint 2 and believes it here.
- **A failed run still downloads the rest.** Same cause. With the real CSV parser and a sink that
  throws on the first batch, a plain source is cancelled after 0.7% and a gzipped one reads 100% —
  the cancel arrives after the drain has already finished it. Not a leaked socket, but the bytes
  are paid for. Fixing either of these means driving `DecompressionStream` by hand instead of
  `pipeThrough`; one attempt deadlocked, so the size of that job is unmeasured.
- **Both failure modes are covered:** a truncated member fails the run rather than ending early,
  and asking for gzip on already-decoded bytes fails immediately.

### 4. HTTP source, for servers in the wild

Four small things, one file: a `headers` option (auth tokens, User-Agent — some networks 403 a
default agent); fall back to a `Range: bytes=0-0` GET when `HEAD` answers 405; map 304 to "no work"
and 429/503 to a retryable error rather than a bare `Error`.

The 405 fallback got cheaper and less urgent: `open()` returns its own stat, so an import never
issues a HEAD at all. Only `stat()` does, and its caller is the not-yet-built cron poller.

- **Where:** [http.ts](../packages/sources/src/http.ts) — its three `ponytail:`
  comments are exactly this list.
- **Done when:** the fixture server can be told to 405 a HEAD and 429 a GET, and `stat()`/`open()`
  do the right thing on both.
- **Size:** ~40 lines. Skip proxy support until a feed actually needs one.

---

## Tier 2 — survive a 40 GB feed (a week)

### 5. Checkpoint and resume

`run({ start?: number, onCheckpoint?: (c) => void })`. Pass `start` to `open()` as a range, emit
`{ jobId, byteOffset, rowsDone }` after each successful sink, and resume by reopening at the saved
offset with the pinned etag.

- **Where:** [pipeline.ts](../packages/core/src/pipeline.ts). The ports already say all of this;
  only `run()` and the byte counter change. Persisting a checkpoint is the caller's job — the
  example puts it in the same SQLite as the products.
- **What is missing to build it:** `open()` hands `run()` the etag, and `RunReport` drops it. A
  caller cannot checkpoint what it has no way to read, so the report has to carry the stat.
- **The trap:** a byte offset is only a row boundary by luck. Checkpoint the offset of the *last
  byte the parser consumed*, not the last byte fetched, or resume replays or skips a partial row.
  Cheapest correct version: parsers report bytes-consumed-at-row-end; row-level idempotency
  ([store.ts](../examples/basic/src/store.ts)) already makes a small replay harmless.
- **Not resumable, and it must say so:** gzip (feature 3), which needs an index to seek into.
  Restart from zero and refuse loudly rather than resuming wrong.
- **Encoding does not block resume**, contrary to what this said before feature 2 was built. A
  checkpoint has to be a row-end byte offset regardless, and a row end is a character boundary in
  every encoding — reopening there starts a fresh decoder on a clean boundary. Single-byte
  charsets are trivially safe and UTF-16 lands on an even offset by construction.
- **Done when:** an example kills itself at row 100k of 250k, restarts, and the store ends with the
  same rows and hashes as an uninterrupted run.
- **Size:** ~60 lines plus an example.

### 6. S3 `SourceReader`

`@aws-sdk/client-s3`, `HeadObject` for `stat()`, `GetObject` with a `Range` header for `open()`.

- **Why after 5:** ranged reads with nobody to resume them is the port-with-no-caller mistake
  again. Build it once a checkpoint exists to use it.
- **Budget more than the port suggests** — the SDK's stream type, retry config and credential chain
  are the work, not the two calls.
- **Done when:** the same example runs unchanged against `s3://`, exercised over MinIO or R2.
- **Size:** ~80 lines, one dependency, and the first one in a non-example package.

---

## Tier 3 — become a service (weeks, and only on demand)

Nothing here is needed to import a feed. Build when a consumer exists, not before.

### 7. `EventPublisher` wired into `run()`

`started` / `progress` (throttled — metrics already throttles at 1/s) / `completed` / `failed`.
Optional option, default noop. ~20 lines, and it unblocks anything that wants to watch a run.

### 8. `JobIngress` + one queue adapter

Redis Streams or BullMQ first: native DLQ, simplest correct lease. The whole point is
[DESIGN.md's liveness trap](../DESIGN.md#trap-long-jobs-vs-consumer-liveness) — consume and process
must decouple, heartbeat must renew the lease mid-job. Needs a `processed_jobs` dedupe table
alongside it, or at-least-once delivery imports the same feed twice.

### 9. JSONL parser

`Record<string, unknown>` per line, behind the same interface as CSV and XML. Three of the 16 real
providers are JSON. Genuinely small — split on `\n`, `JSON.parse`, reuse CSV's `maxRowChars` and
`onSkip` policy. It ranks here only because none of those three are urgent.

### 10. Kafka adapter

Only if fan-in or replay is actually required; a queue covers everything else. `kafkajs` by
default — `confluent-kafka-javascript` is faster, but wraps librdkafka natively and drags a
prebuilt binary per platform in with it. Pay that only once throughput demands it.

### 11. SSE frontend

An `EventPublisher` subscriber, never wired into the pipeline.
[serve.ts](../packages/fixtures/src/serve.ts) is the `node:http` bridge to reuse.

---

## Deliberately not doing

- **Workers.** Validation is CPU-bound and pure, so it is the natural thing to move — but the
  pipeline has never been profiled as main-thread-saturated. Build only if it is.
- **Zip sources.** One provider (Partnerize). Zip's central directory is at the *end*, so streaming
  it is a real project, not a `pipeThrough`. Unzip in the fetcher, or accept a temp file.
- **FTP.** One provider (Rakuten). A sync job that lands the file in object storage is less code
  than an FTP `SourceReader`, and keeps the pipeline's source list at three.
- **Lenient XML.** Malformed input fails the run, on purpose. Resuming past it — logging N issues
  and keeping the rest of the catalogue — is a policy change on live feeds, and it should be an
  explicit option someone asks for, not a default.
- **Delimiter auto-detect.** Pin `delimiter` per feed. Detection guesses wrong on one file and
  silently reshapes a catalogue.
- **Re-benchmarking with repeats.** DESIGN.md lists it first; it changes no code and no
  ranking held only by a hair. Do it when a number is load-bearing for a decision.

---

## Suggested order

4 is all that is left of tier 1. 5 → 6 make it survivable at 40 GB. Stop there until something
upstream needs 7 → 11.
