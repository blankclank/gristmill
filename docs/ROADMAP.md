# Roadmap — what's left

Feature by feature, in the order they should land. [DESIGN.md](../DESIGN.md) is why; this is what
and when. One section per feature: what it is, why now, where it goes, and the check that says
it's done.

Ordering rule: **anything a real feed needs before anything a service needs.** The pipeline is
correct and fast on a demo feed; it cannot yet read a feed that is gzipped, latin-1, on disk, or
behind a header. Those are days of work. The queue/Kafka/worker tier is weeks, and nothing is
asking for it yet.

## State at HEAD (verified, not remembered)

| Piece | State |
|---|---|
| `run()` pipeline, batching, metrics, issue reporting | done, 147 tests green |
| CSV + XML parsers, no deps | done |
| `@gristmill/coerce` money/date/int/stock | done |
| `SourceReader` over `fetch` | done — no headers, no auth. One round trip: `open()` returns its own stat |
| Fixture server + generator | done |
| `@gristmill/adapter-file` | does not exist — the empty husk was deleted, feature 1 creates it |
| Encoding, decompression, resume, S3, ingress, events, JSONL | not started |

Two corrections worth recording, because both were believed otherwise:

- `run()` **never passes a range.** `open(ref)` is called with one argument
  ([pipeline.ts:104](../packages/core/src/pipeline.ts#L104)), so the `SourceReader` range parameter,
  `SourceStat.acceptsRanges` and `RangeUnsupported` are a port with no caller. Resume is not
  half-built; it is unbuilt.
- The encoding / `decompress` / `adapter-file` work described in an earlier session **is not in
  this tree**. No commit, no stash, no recoverable blob. It gets rebuilt from scratch below.

---

## Tier 1 — read the feeds that exist (days)

Sized against 16 real affiliate providers (Awin, Bol, Rakuten, TradeTracker, Partnerize,
Skimlinks, Google Merchant). The parsers already handle every one of their XML/CSV *shapes*. Every
remaining failure is transport or decode.

### 1. File `SourceReader`

`Readable.toWeb(createReadStream(path))`, `stat()` from `fs.stat` with `acceptsRanges: true`,
`open(range)` as `createReadStream(path, { start, end })` returning `{ stream, stat }` — one
`fs.stat` serves both methods. Ranges come free, which makes this the cheapest place to build and
test feature 5.

A file has no etag. Use `size:mtimeMs`, or `SourceChanged` can never fire and a resume happily
splices two different files.

- **Where:** `packages/adapter-file/src/file-source.ts` — new package, `package.json` included.
- **Why now:** every other feature wants a source that doesn't need a server. Bench and tests
  currently spin up HTTP to read bytes.
- **Done when:** `example:csv` runs against a local path, and a ranged open returns exactly the
  requested bytes.
- **Size:** ~40 lines.

### 2. `encoding` on the parsers

`TextDecoder` takes a label; both parsers hardcode `new TextDecoder()`. Thread one option through
`CsvOptions` and `XmlOptions` and `iso-8859-1`, `windows-1252` and UTF-16 all work.

- **Where:** [csv.ts](../packages/parsers/src/csv.ts), [xml.ts](../packages/parsers/src/xml.ts) —
  one option, one constructor argument each.
- **Why now:** a windows-1252 feed decoded as UTF-8 does not fail; it silently corrupts every
  accented title. This is the one gap that produces wrong data rather than an error.
- **Caller-stated on purpose.** No BOM or `<?xml encoding=?>` sniff: a transcoded feed's
  declaration lies, and a sniff makes the wrong answer automatic instead of loud.
- **Done when:** a latin-1 fixture round-trips `café` and `Æ`, and a chunk boundary splitting a
  multi-byte sequence still decodes (`{ stream: true }` already handles it — the test is the point).
- **Size:** ~10 lines, plus a fixture-server `charset=` param.
- **Follows:** byte offsets stop meaning character offsets, so note in feature 5 that resume is
  UTF-8-only.

### 3. `decompress` on `run()`

`ReadableStream.pipeThrough(new DecompressionStream("gzip"))`. Stdlib, one line, before `parse`.

- **Where:** [pipeline.ts](../packages/core/src/pipeline.ts) next to `chunkBytes` — it is the same
  kind of knob, and it must sit *after* the byte counter so `mbPerSec` stays wire bytes.
- **Why now:** Awin, Skimlinks, Bol and Rakuten ship `.gz`. `fetch` transparently decodes
  `Content-Encoding: gzip`, but a `.csv.gz` *object* is not that — nothing decodes it today.
- **Done when:** the gzipped fixture feed (`server.ts` already serves one) imports to the same row
  count as the plain one, and `bench:memory`'s compressed arm stays flat.
- **Size:** ~5 lines. Do not build zip here — see feature 12.

### 4. HTTP source, for servers in the wild

Four small things, one file: a `headers` option (auth tokens, User-Agent — some networks 403 a
default agent); fall back to a `Range: bytes=0-0` GET when `HEAD` answers 405; map 304 to "no work"
and 429/503 to a retryable error rather than a bare `Error`.

The 405 fallback got cheaper and less urgent: `open()` returns its own stat, so an import never
issues a HEAD at all. Only `stat()` does, and its caller is the not-yet-built cron poller.

- **Where:** [http-source.ts](../packages/adapter-fetch/src/http-source.ts) — its three `ponytail:`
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
- **Not resumable, and it must say so:** gzip (feature 3) and any non-UTF-8 encoding (feature 2).
  Both restart from zero. Refuse loudly rather than resuming wrong.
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

1 → 2 → 3 → 4 ship independently and make the thing usable against real feeds. 5 → 6 make it
survivable at 40 GB. Stop there until something upstream needs 7 → 11.
