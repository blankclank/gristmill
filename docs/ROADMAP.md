# Roadmap — what's left

Feature by feature, in the order they should land. [DESIGN.md](../DESIGN.md) is why; this is what
and when. One section per feature: what it is, why now, where it goes, and the check that says
it's done.

Ordering rule: **anything a real feed needs before anything a service needs.** Tier 1 is now done,
so the pipeline reads a real feed: any transport, any encoding, gzipped or not, behind auth. Tier 2
is what a 40 GB one needs. The queue/Kafka/worker tier is weeks, and nothing is asking for it yet.

Second rule, learned twice and then a third time in feature 4: **no port without a caller.** A
plausible interface built ahead of its consumer is not progress, it is an untested guess that reads
like progress.

## State at HEAD (verified, not remembered)

| Piece | State |
|---|---|
| `run()` pipeline, batching, metrics, issue reporting | done, 209 tests green — gzip unzips itself, and `RunReport` carries the source stat |
| CSV + XML + JSON + JSONL parsers, no deps | done — `encoding` takes any TextDecoder label, stated not sniffed |
| `@gristmill/coerce` money/date/int/stock | done |
| `SourceReader` over `fetch` | done — `headers` for auth/User-Agent. One round trip: `open()` returns its own stat |
| `SourceReader` over the filesystem | done — ranged, etag from `size:mtimeMs`, `example:file` runs on it |
| Fixture server + generator | done |
| Cancellation | done — `run({ signal })` cancels the body and rejects with `signal.reason`, between batches; `open()` takes no signal, so a stall before the headers still waits |
| S3, ingress, events | not started |
| JSONL | done, and still with no caller — feature 9 has the entry, including what it cannot detect |

Two corrections worth recording, because both were believed otherwise:

- `run()` **never passes a range.** The `SourceReader` range parameter, `SourceStat.acceptsRanges`
  and `RangeUnsupported` remain a port with no caller. `fileSource` and `httpSource` both implement
  and test ranges that nothing in the pipeline asks for; S3 (feature 6) is the first thing that
  might.
- The encoding / `decompress` / file-source work described in an earlier session **was not in this
  tree**. No commit, no stash, no recoverable blob. All three have since been rebuilt from scratch,
  as features 1 to 3.

---

## Tier 1 — read the feeds that exist (days)

Sized against 16 real affiliate providers (Awin, Bol, Rakuten, TradeTracker, Partnerize,
Skimlinks, Google Merchant). The parsers already handle every one of their XML/CSV *shapes*. Every
remaining failure is transport or decode.

### 1. File `SourceReader` — **done**

`packages/sources/src/file.ts`. `example:file` imports 250k rows off the repo's `tmp/`, and a ranged open
splices back into the whole file byte for byte.

Two things the plan did not say, both found while building it:

- **A range starting past the end has to throw.** `createReadStream` answers it with an empty
  stream, and a ranged read of zero bytes looks exactly like a feed that finished.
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

### 4. HTTP source, for servers in the wild — **`headers` done, the rest deferred**

This was planned as four things. Only one of them had a caller, and building the other three would
have repeated the mistake recorded at the top of this file.

**Done:** `httpSource({ headers })`, sent on both verbs. A range or etag passed to `open()` is
applied after them and overrides — a static `range` header winning over the offset `open()` was
handed would read the wrong bytes, and the test asserts it does not. `Headers` rather than a plain
object for exactly that: `Range` and `range` are the same header, and only one of the two spellings
would have been overridden by an object merge. That is the whole of "cannot read a feed behind a header",
in five lines.

**Deferred, and why** — each is shaped for a caller that does not exist:

- **HEAD → ranged-GET on 405.** `open()` returns its own stat, so an import never issues a HEAD.
  Only `stat()` does, and its caller is the unbuilt cron poller.
- **Map 304 to "no work".** Unreachable: nothing sends `if-none-match`. `SourceRef` carries only
  `etag`, which becomes `if-match`. The poller that would want the other header is feature 7-ish.
- **429/503 as a retryable error.** *Nothing retries.* A `RetryableError` with no retry loop is
  `RangeUnsupported` again under a new name.

Build all three together with the poller, against a fixture that can 405 a HEAD and 429 a GET.
`http.ts` carries one `ponytail:` comment naming the pair.

### 4b. `RunReport` carries the source stat — **done**

`run()` learned the etag and size from `open()`, logged them, and dropped them. A caller cannot
skip an unchanged feed without them. `RunReport` now ends with `source: SourceStat`. Two lines.

### 5. JSON parser — **done**

`packages/parsers/src/json.ts`. `jsonRows(bytes, { path })` reads a wrapped array —
`{"total":100,"products":[…]}` — which is the shape a JSON feed actually ships. 450k rows/s and
181 MB/s; `bench:memory json` holds peak RSS at 130 MB for 200k rows and 146 MB for 1.2M, so the
sweep is flat where it matters. DESIGN.md has the table and the reasoning; what the plan did not
say:

- **This is the format that had callers, and the roadmap had the wrong one.** Feature 9 planned
  JSONL off a count of "3 JSON providers". Two of the three ship a wrapped array and the third is
  not a feed at all — it is a paginated API. Nothing sends newline-delimited JSON.
- **Never parse, only split.** The scanner tracks string state and nesting depth and hands each
  element's span to `JSON.parse`. Measured at 60% of `JSON.parse` over the whole buffered
  document, so a hand-written value parser plays for 1.66x against V8's C++ one. `stream-json`,
  the library for this, is 15x slower than splitting — it tokenises what only needs cutting.
- **The default was built, measured failing, and deleted.** "First array in the document" reads
  `{"errors":[],"products":[…]}` as zero rows and reports success. `path` is now required unless
  the document *is* the array, and an object without one throws before reading a row.
- **A truncated array fails the run.** A bad element skips like a bad CSV row — `{"id":"1",}` is
  brace-balanced, so the scanner stays positioned — but nesting that never closes has nothing to
  resync to, and a half-downloaded feed must not look like a short one.
- **`bench:parsers` and `bench:memory` now take a format**, because building a 97 MB XML fixture
  to run the JSON table wastes a minute per run.

---

## Tier 2 — survive a 40 GB feed (a week)

### 6. S3 `SourceReader`

`@aws-sdk/client-s3`, `HeadObject` for `stat()`, `GetObject` with a `Range` header for `open()`.

- **Ranges are a port with no caller, and S3 does not change that.** `GetObject` without a `Range`
  is the whole of what `run()` asks for. Implement the range parameter here because the interface
  has it, or leave it throwing — but do not build it believing something calls it.
- **Budget more than the port suggests** — the SDK's stream type, retry config and credential chain
  are the work, not the two calls.
- **Done when:** an `example:s3` differs from `example:csv` by one import and one line, the way
  `example:file` does. Exercised over MinIO or R2.
- **Size:** ~80 lines, one dependency, and the first one in a non-example package.

---

## Tier 3 — become a service (weeks, and only on demand)

Nothing here is needed to import a feed. Build when a consumer exists, not before. The port
types this tier implements live in DESIGN.md, not in code — each lands with its first adapter.

### 7. `EventPublisher` wired into `run()`

`started` / `progress` (throttled — metrics already throttles at 1/s) / `completed` / `failed`.
Optional option, default noop. ~20 lines, and it unblocks anything that wants to watch a run.

Two things the port does not admit to, both found by reading it rather than planning against it:

- **Every `IngestEvent` carries a `jobId` and `run()` has none.** It takes a `SourceRef`, not a
  job. So this is not one option but two, and the second one — an identifier `run()` never uses for
  anything of its own — only makes sense once feature 8 hands it one. Until then a caller with a
  `jobId` already has somewhere to put it: its own `EventPublisher` wrapper.
- **`emit` returns a Promise**, so a progress event on the batch path is an await in the hot loop.
  Metrics' 1/s gate is a `log`-only branch inside `observe`, not something a second consumer can
  reuse — wiring events means lifting that gate out or writing a second one.

### 8. `JobIngress` + one queue adapter

Redis Streams or BullMQ first: native DLQ, simplest correct lease. The whole point is
[DESIGN.md's liveness trap](../DESIGN.md#trap-long-jobs-vs-consumer-liveness) — consume and process
must decouple, heartbeat must renew the lease mid-job. Needs a `processed_jobs` dedupe table
alongside it, or at-least-once delivery imports the same feed twice.

A redelivered job restarts from zero — `run()` reads a feed whole or not at all, so the dedupe
table is the only thing standing between at-least-once delivery and a doubled import.

### 9. JSONL parser — **done, and still with no caller**

`packages/parsers/src/jsonl.ts`. `jsonlRows(bytes, opts)` — no `path`, no array, no depth: buffer,
split on `"\n"`, `JSON.parse` each line, with CSV's `maxRowChars` and `onSkip` policy and
`jsonRows`' `JsonRow` type. 30 lines, as the estimate said, and it shares no code with `jsonRows`.

**The rule this file states three times was overruled deliberately, not forgotten.** Not one of
the 16 providers sends newline-delimited JSON. What makes it a different case from
`RangeUnsupported` is that a parser is not a port: it has no second implementation to guess at and
no interface anyone has to fit, and `run({ parse })` already takes any function of this shape. It
was built because it was asked for, at a size where being wrong costs 30 lines. `IngestJob.format`
lists `"jsonl"` again — which reverses the note in feature 5, and is still not a caller.

Four things the plan did not say:

- **A truncated download is undetectable, and the parser accepts it.** This was the open decision
  and it is the format's real defect: JSONL has no envelope, so every prefix ending at a line
  boundary is itself a valid document. A cut mid-line calls `onSkip`; a cut *on* a newline is an
  ordinary short success. Demanding a trailing newline does not fix it — it rejects the feeds that
  legitimately omit one and still reads a boundary-aligned cut as complete — so the weaker rule
  stands: no trailing newline still ends in a row. **But "JSONL is the weak one" is wrong.** CSV
  has the identical hole and answers worse: a truncated CSV row is padded to the header and
  emitted as a row, silently, with no `onSkip` at all. XML and JSON catch truncation only because
  each has a closing token to miss. The check that covers all four is above the parser — bytes
  read against `SourceStat.size`, both already on `RunReport` since 4b. `run()` now makes it,
  throwing `TruncatedRead` — which cost `httpSource` its `content-length` on any body carrying a
  `content-encoding`, since `fetch` decodes those and the stated length then counts bytes nobody
  receives. Unknown beats wrong: that is the number the read is held to.

  **Measured after building it, and it does not fire for `httpSource` at all.** undici rejects a
  body short of its `content-length` with `terminated` before the check is reached, and clamps a
  long one to the stated length, so `bytes === size` there by construction; a chunked feed states
  no size. What it does catch is `fileSource`, where `statOf` runs once at open and the read lasts
  as long as the import: a 300k-row feed appended to mid-read imported 600k rows, and one
  truncated mid-read imported 78,632 of 300,000 — both clean successes before, both now
  `TruncatedRead`. That is the case worth having, plus every future source that ends a stream
  politely. It costs `parse` an implicit contract: a parser that closes before EOF now fails the
  run. All four drain, including a JSON document with `"meta"` after the rows array and an XML
  one with a sibling block after the items.
- **It is already at its ceiling, which `jsonRows` is not.** Measured: 667k rows/s against 648k
  for buffering the whole file and splitting it in memory — a 3% spread, i.e. nothing. `jsonRows`
  reaches 60% of `JSON.parse` over the buffered document and the gap is the envelope walk; here
  both arms do the identical work, so streaming is free. The sketch's 686k holds (667k best-of-3,
  in a run where `jsonRows` measured 447k on the same rows). `bench:memory jsonl` is flat: 128.7,
  129.8 and 137.2 MB across 200k → 1.2M rows.
- **No library candidate exists to lose to.** `stream-json` ships a JSONL parser and it is the
  same tokeniser priced at 25x slower in the JSON table; nothing else streams NDJSON without
  buffering it. When the split is `indexOf("\n")` there is nothing to delegate.
- **Resync has to drop what it is holding.** `maxRowChars` resyncs at the next newline, which
  `jsonRows` cannot do — a newline is a real landmark here. The first version kept accumulating
  the abandoned line while waiting for that newline, so a 5 MB line reported itself five times on
  the way past. Held bytes of a line already given up on are dead; `drain` now discards them.

**No example, on purpose.** `examples/basic/src/json.ts` would differ by one import and the
deletion of `path` — the diff those files exist to show is already shown by `example:file` and
`example:gzip`. A fourth near-identical script proves nothing the parser tests do not.

### 10. Kafka adapter

Only if fan-in or replay is actually required; a queue covers everything else. `kafkajs` by
default — `confluent-kafka-javascript` is faster, but wraps librdkafka natively and drags a
prebuilt binary per platform in with it. Pay that only once throughput demands it.

### 11. SSE frontend

An `EventPublisher` subscriber, never wired into the pipeline.
[serve.ts](../packages/fixtures/src/serve.ts) is the `node:http` bridge, but it lives in
`@gristmill/fixtures` — a private package every consumer takes as a devDependency, because its job
is to generate fake feeds. Move it before depending on it at runtime; do not make a product feature
import the test rig.

---

## Deliberately not doing

- **Workers.** Validation is CPU-bound and pure, so it is the natural thing to move — but the
  pipeline has never been profiled as main-thread-saturated. Build only if it is.
- **Zip sources.** One provider (Partnerize). Zip's central directory is at the *end*, so streaming
  it is a real project, not a `pipeThrough`. Unzip in the fetcher, or accept a temp file.
- **FTP.** One provider (Rakuten). A sync job that lands the file in object storage is less code
  than an FTP `SourceReader`, and keeps the source list at the two that exist plus S3.
- **Lenient XML.** Malformed input fails the run, on purpose. Resuming past it — logging N issues
  and keeping the rest of the catalogue — is a policy change on live feeds, and it should be an
  explicit option someone asks for, not a default.
- **Delimiter auto-detect.** Pin `delimiter` per feed. Detection guesses wrong on one file and
  silently reshapes a catalogue.
- **Re-benchmarking with repeats.** DESIGN.md lists it first; it changes no code and no
  ranking held only by a hair. Do it when a number is load-bearing for a decision.

---

## Suggested order

Tier 1 is done, and 9 was taken out of tier 3 early because it was asked for. 6 is what is left of
tier 2. Stop there until something upstream needs 7, 8, 10 or 11, and take the rest of 4 with
whichever of those wants a poller.
