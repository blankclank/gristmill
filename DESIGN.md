# Design — bulk feed ingestion

*A penstock is the pressurised pipe that carries water from a reservoir into a turbine. It
controls the flow rate so the machine downstream isn't destroyed by the head of water above it.
That is this project.*

*Why things are the way they are. Package layout lives in [README.md](README.md); what gets
built next lives in [PLAN.md](PLAN.md).*

**Purpose: bulk-import large volumes of product data from feed files.** Not a demo — a worker
that runs continuously, pulls feeds from object storage, and grinds them into a normalised store.

**Runs on Node 24, from TypeScript source.** Node strips the types, so there is no build step.
Every runtime-specific API sits behind a port: `@gristmill/core` has no `node:` import at all,
and swapping the adapter set is what a different runtime would cost.

It was written in Bun and moved. The reason is measured under "Bounded memory needs a runtime
that can be slowed down" below, and it is the single most important section in this document.

---

## Hard constraints

1. **Input exceeds RAM.** A 40 GB CSV must process in bounded memory. Memory is a function of
   batch size, not file size. Everything else follows from this.
2. **Constant-ish memory.** RSS over a big run should be a horizontal line. If it isn't,
   something buffers.
3. **Typed chunks.** Downstream code receives `Product[]`, not `unknown[]`. Types derive from
   the schema, never declared twice.
4. **Runtime-swappable.** Node today; another runtime should cost an adapter set, not a rewrite
   of the pipeline. This constraint has been exercised once, for real — see the runtime section.
5. **Upstream-agnostic.** A job may arrive from HTTP, a queue, a Kafka topic, an S3 event, or
   cron. The pipeline must not know or care which.

Explicit non-goal: heroic recovery of malformed XML. Reject, count, move on.

---

## Upstream: two ports, not one

The critical split. **How a job arrives** and **where the bytes live** are independent
concerns, and conflating them is what makes ingest services impossible to re-platform.

```ts
// core/ports.ts

// 1. How work arrives. Push (queue/Kafka/webhook) or pull (cron poll).
interface JobIngress {
  subscribe(handler: (job: IngestJob, lease: Lease) => Promise<void>): Promise<void>;
}

interface Lease {
  heartbeat(): Promise<void>;   // extend the lease; called during long work
  ack(): Promise<void>;
  retry(reason: string): Promise<void>;
  deadLetter(reason: string): Promise<void>;
}

// 2. Where the bytes live. Ranged read is required for resumability.
interface SourceReader {
  stat(ref: SourceRef): Promise<{ size: number; etag?: string }>;
  open(ref: SourceRef, range?: { start: number; end?: number }): Promise<ReadableStream<Uint8Array>>;
}

// 3. What we tell the world.
interface EventPublisher {
  emit(event: IngestEvent): Promise<void>;
}
```

### The job envelope

**Never put the payload on the queue. Put the pointer.** Kafka's default max message size is
~1 MB; a feed is gigabytes. The message describes work; object storage holds the bytes.

```ts
type IngestJob = {
  v: 1;                                    // versioned — envelopes outlive code
  jobId: string;                           // idempotency key
  source: {                                // a SourceRef
    kind: "s3" | "file" | "http";
    uri: string;                           // s3://bucket/feeds/acme/2026-07-28.xml.gz
    etag?: string;                         // pin the exact object version
  };
  format: "csv" | "xml" | "jsonl";
  tenant: string;
  mode: "full" | "delta";
  attempt: number;
};
```

Validate the envelope with the same Standard Schema port used for rows (see below) — it's the
one place where Zod's ergonomics are worth the cost, since it runs once per job.

### Ingress adapters

| Trigger | Adapter notes |
|---|---|
| HTTP upload / webhook | Stream straight to object storage, then enqueue a job. Never hold the upload in the worker. |
| SQS / BullMQ / Redis Streams | Visibility timeout + heartbeat. Native DLQ. Simplest correct option. |
| Kafka | Ordering per partition, replay, high fan-in. See the trap below. |
| S3 / R2 event notification | Object lands → event → job. Fully hands-off ingest. The nicest UX. |
| Cron poll | List a prefix, diff against processed etags, enqueue. Fallback when no events exist. |

### Trap: long jobs vs. consumer liveness

**This is the bug every ingest service ships at least once.** A 40 GB feed takes minutes to
hours. Every queue system assumes handlers are fast:

- **SQS** default visibility timeout is 30 seconds. Exceed it and the message is redelivered
  *while you're still processing it*. Two workers, same feed, duplicate everything.
- **Kafka** kicks a consumer out of the group if it doesn't call poll within
  `max.poll.interval.ms` (default 5 min). Rebalance mid-job, partition reassigned, work lost
  and redone.

The fix is the same in both cases: **decouple consuming from processing.** The consumer loop
does nothing but hand the job to a bounded worker pool and immediately return to polling.
Kafka: `pause()` the partition while processing, `resume()` after, commit offsets only on
completion. SQS: renew visibility from a heartbeat timer on the `Lease`.

This is why `Lease.heartbeat()` is in the port and not an implementation detail.

### At-least-once is the only delivery guarantee you get

Every option above redelivers on failure. So:

- **Job-level dedupe** — `jobId` + source `etag` in a `processed_jobs` table, checked before work.
- **Row-level idempotency** — xxhash of the normalised row, upsert on conflict. Already in the
  design for change detection; delivery semantics make it mandatory rather than nice-to-have.
- **DLQ after N attempts** with the failure reason. A poison feed must not block the queue
  forever, and it must not be silently dropped either.

### Checkpointing / resume

If a worker dies at row 30M of 45M, restarting from zero is unacceptable at this volume.
Persist `{ jobId, byteOffset, rowsDone }` every batch. On resume, reopen the source with a
byte range.

This is only possible because `SourceReader.open()` takes a range — S3 supports it via HTTP
Range requests, and a local file gets it from `createReadStream(p, { start, end })`. HTTP sources
may not support Range; the adapter declares its capability and the pipeline degrades to
restart-from-zero.

Caveat: **gzipped sources are not range-resumable** without an index. Either store feeds
uncompressed, or accept full restart for `.gz`. Worth deciding early — it affects the storage bill.

### Backpressure extends all the way upstream

The pipeline already applies backpressure from SQLite back to the file reader. Extend the same
discipline to job intake: a fixed-size worker pool, and **prefetch limited to pool capacity**.
Never drain the queue into memory. `Promise.all` over jobs is the same bug as `.text()` over a
file, one level up.

### Outbound events

Emit to the same bus on `ingest.started` / `ingest.progress` / `ingest.completed` /
`ingest.failed`. Costs nothing, makes the service composable, and the SSE frontend becomes just
another subscriber rather than a special case wired into the pipeline.

---

## Ports and adapters

| Port | Node adapter | Built? |
|---|---|---|
| `SourceReader` (http) | global `fetch` — undici's queue is bounded, so this is 57 lines | yes |
| `SourceReader` (s3) | `@aws-sdk/client-s3` + `Range` header | no |
| `SourceReader` (file) | `Readable.toWeb(createReadStream(p))` | no |
| `JobIngress` (kafka) | `kafkajs` or `confluent-kafka-javascript` | no |
| `JobIngress` (queue) | `ioredis` / BullMQ | no |
| `Store.upsertBatch` | `node:sqlite` (the example's sink) or `better-sqlite3` | example only |
| `Server.serve` | `node:http` — `packages/fixtures/src/serve.ts` bridges it to `Request`/`Response` | fixtures only |
| `WorkerPool` | `node:worker_threads` | no |
| `Hasher` | `node:crypto`, or a 53-bit non-crypto hash where a collision only costs a missed update | example only |

Everything crossing a port boundary is a **Web Stream**. Node speaks it natively, and so does
every other runtime worth porting to, so the seam is free.

Two notes that actually bite:

- **The S3 adapter is the one with real work in it.** `@aws-sdk/client-s3` needs a `Range`
  header per read and its own multipart handling, where a runtime with a built-in S3 client
  maps onto `SourceReader` almost exactly. Budget more code than the port's shape suggests.
- **Kafka client choice is a port-boundary decision, not a preference.** `kafkajs` is pure
  JavaScript and runs anywhere. `confluent-kafka-javascript` wraps librdkafka via native
  bindings, which is faster and pins the adapter to Node. Default to `kafkajs`; if throughput
  demands librdkafka later, the app config must reflect that the adapter is no longer portable.

---

## Pipeline

```
JobIngress -> lease -> SourceReader.open(ref, range?)
  -> decode (TextDecoderStream, streaming: true)
  -> parse   (SAX / incremental CSV)   ->  raw rows
  -> batch   (1000 rows | 50ms)
  -> validate (compiled, per batch)    ->  Product[] + Issue[]
  -> normalize / hash
  -> Store.upsertBatch (one txn) + checkpoint
  -> EventPublisher.emit(progress)     (throttled)
  -> lease.ack()
```

Use `for await` over async generators rather than long `.pipeThrough` chains where the logic is
non-trivial — natural backpressure, readable stack traces.

### Parsing per format

- **CSV / JSONL** — at this scale memory ceiling beats raw speed. PapaParse is fastest on
  small/medium input but buffers heavily and dies on 5M+ rows, while `csv-parse` handles them
  in a flat ~50–70 MB. Pick `csv-parse`. (`csv-parser`, a common recommendation, is deprecated.)
- **XML** — SAX/evented, never DOM. `saxes` (strict, fast, TS) by default; `sax-wasm`
  (Rust/WASM) if XML parsing dominates the profile. Emit a row per `</item>` close and drop the
  subtree immediately.

#### Measured on Bun — both parsers ended up hand-written

`pnpm bench:parsers` (`packages/bench`) runs the candidates over generated feeds in 64 KB
chunks, which is what an HTTP body actually delivers. Only streaming parsers are in it:
PapaParse and csv-simple-parser are the fast ones people reach for, both need the whole
document in memory, and that fails the hard constraint before throughput is worth measuring.

```
CSV — 200,000 rows, 53 MB       XML — 200,000 rows, 97 MB
parser              rows/s      parser                  rows/s   usable
uDSV                2,104k      saxophone, tags only      346k   no
ours                1,137k      ours                      295k   ships
csv-parse             145k      htmlparser2, tags only    242k   no
                                saxes, tags only          211k   —
                                sax-wasm, tags only       166k   yes
```

The `tags only` rows build no rows — they count tag events and throw the
document away, so they are each library's ceiling rather than a candidate. Ours
is the only XML entry that materialises an `XmlNode` per row, and it still
clears every ceiling but one.

Both recommendations above turned out wrong, in different ways.

**`csv-parse` is 7.9x slower than 70 lines of hand-written scanning**, and the memory argument
that justified it does not distinguish them — both are streaming and both stay flat, so the
constraint that ruled out PapaParse never separated these two at all. The published benchmarks
rating csv-parse competitive are V8. So the CSV parser is ours: find the next delimiter or
newline with `indexOf` and slice between them, walk character by character only inside a quoted
field.

**uDSV is 1.9x faster still and was rejected on correctness.** Given a three-column header and
a short row, it merges that row with the next one instead of padding it — `1,ok` followed by
`2,ok,9.99` comes back as one record with `title: "ok\n2"`. Ragged rows are routine in
affiliate feeds, and fusing two products into one is worse than any throughput number is good.

**`sax-wasm` is 1.2x *slower* than `saxes` here**, against a published 1.6x win on V8 — the
same inversion the validator bench found, and for the same reason: the WASM/codegen advantage
does not transfer to JavaScriptCore.

**The two libraries that beat `saxes` both fail on semantics**, which is why neither was worth
adopting at any speed:

- `saxophone` (1.6x) does not decode entities — `Steel &amp; Oak` and `caf&#233;` arrive raw,
  and the fixture emits both. Attributes come back as an unparsed string, and malformed input
  neither errors nor finishes: the run hangs.
- `htmlparser2` (1.2x) applies HTML error recovery even in `xmlMode`. Given
  `<item><title>dangling<item>` it invents the missing close tags rather than failing, so a
  corrupt feed yields plausible rows with silently wrong nesting. Worse than an error.

`fast-xml-parser`, the popular pick, is not in the table because it is not streaming: `parse()`
takes a whole document, which fails the hard constraint before throughput matters. Measured
anyway on 200k rows it runs 35k rows/s and 2.3 GB, or 47k rows/s if you hand it one `<item>` at
a time — against 295k for ours. It also coerces `<id>0071</id>` to the number `71`, silently
repairs malformed nesting, and throws outright on an element named `__proto__`, which is legal
XML the fixture suite tests for.

#### The first conclusion here was that XML keeps its dependency. That was wrong.

The argument was that the CSV grammar is delimiters and quotes while XML needs entities, CDATA,
attributes, comments, PIs and strictness — a real bar, and two of three alternatives failed it.
What that reasoning missed is that the cost which mattered was never in the grammar. It was one
allocation per element and one string per text fragment, and the throughput column barely shows
it: garbage that dies immediately is cheap to collect. It shows up in `bench:memory` instead, as
peak RSS climbing with feed length while the live heap stays flat (see below).

So XML is ours too, on the same scanning strategy as CSV — jump to the next `<` with `indexOf`,
slice between them, and walk character by character only inside a tag. The frame pool, lazy
nodes and memoised names from the previous round carried over unchanged; what left was saxes
underneath them. Roughly 300 lines, and `@gristmill/parsers` now has no runtime dependencies.

Where the allocations went, given that removing them was the entire point:

- Close tags compare in place against the name the start tag already interned, so unwinding an
  element allocates nothing. One `slice` per element total, on the way in.
- A start tag is scanned to its `>` before any state moves, so a tag split across two chunks is
  held and re-read rather than half-applied. That is the only correctness trap in a streaming
  tokeniser and it is worth the second pass over ~40 characters.
- Whitespace-only text runs never become strings. In a pretty-printed feed the indentation
  between elements is the single commonest text run, and it trims away to nothing regardless.
- Entity decoding is skipped entirely when the run has no `&` in it, which is most of a feed.
  The entity table is a `Map`, not an object literal, because the lookup key comes from the
  feed: `&constructor;` on an object literal resolves to a function.

Two constants keep the bounded-memory claim true when the document is hostile rather than merely
malformed, and they are the XML spelling of CSV's `maxRowChars`. A token cap at 4M characters:
text ends at the next `<`, so the only thing that can grow past it is an unterminated CDATA
section or comment turning the rest of the feed into one token. A nesting cap at 256 elements:
real feeds nest three or four deep, and `<a><a><a>…` otherwise costs a frame and a stack entry
per element for as long as the bytes last. Both fail the run, which an unclosed tag already did —
they only make it fail sooner, and in bounded space.

Undeclared entities are left exactly as written rather than failing the run. A bare `&` in a
product title is malformed XML and every feed ships one; trading a whole catalogue for a
character is the wrong call, and it is the same leniency that already skips namespace
resolution. DTD entity declarations are not expanded either, which is what makes the
billion-laughs expansion structurally impossible here rather than merely guarded against.

Treat the memory figures as directional. Peak RSS on this workload spans ±15% across identical
runs — one arm measured five times ran 638 to 813 MB — so anything under about 20% needs
repeats before it means anything. Two earlier rounds of this investigation reported differences
well inside that band, and separately measured a harness that buffered the whole feed into a
`Uint8Array` before parsing, which put the input array itself in every number. `pnpm
bench:memory` exists so the claim is checkable: it streams, runs one process per measurement,
and forces a collection at the end.

### Bounded memory, and the knee that used to be in it

`bench:memory` reports two speeds. It used to need both to tell the truth; now they agree, which
is the result:

```
XML          full speed             throttled to 40 MB/s   unread   retained
  200,000   109.5 MB @ 182,199/s    104.5 MB @ 82,281/s    0.2 MB    1.5 MB
  600,000   117.4 MB @ 183,200/s    110.0 MB @ 81,986/s    0.3 MB    1.0 MB
1,200,000   118.0 MB @ 180,393/s    107.2 MB @ 81,786/s    0.3 MB    1.3 MB
```

Nothing accumulates: a forced collection at the end of a run leaves about a megabyte alive
whatever the feed size, and the bytes fetched but not yet parsed never pass 0.5 MB, so
backpressure holds. Peak RSS is now flat across a 6x feed length at either speed.

On saxes the same three sizes read 222, 373 and 568 MB unthrottled and ~110 MB throttled, and
that gap was diagnosed wrong twice. The heap is not what grows: sampled every 50k rows through a
full run it oscillates between 3 and 60 MB and never trends, and the object count peaks around
150k live — the collector is keeping up fine. What grows is committed pages. Freed memory goes
back to JavaScriptCore's block allocator, which returns pages to the OS on a lazy scavenger, and
above roughly 40 MB/s of ingest the allocation rate outruns the decommit rate, so the high-water
mark climbs for as long as the feed lasts. It does saturate — 2.4M rows peaked at ~1000 MB and
then stayed there for the last 750k — but where it saturates is a GC-timing artefact, and
`bench:memory` reports peak, which only ratchets.

This is worth knowing because every GC knob is the wrong fix and all of them measure as noise:
`forceRAMSize` at 256 MB gave 531 MB against a 579 MB baseline, at 64 MB it gave 708 MB,
`useConcurrentGC=false` gave 695 MB, and a forced `Bun.gc(true)` every 100k rows gave 659 MB —
inside the ±15% run-to-run band, in both directions. The only lever that ever worked on the
symptom was capping the read rate. The fix was to stop producing the garbage.

Micro-optimising the old parser did not work either. Batching rows out 1000 at a time (removing
a promise and a result object per row) and skipping the text concatenation and `trim()` both
measured inside the noise, separately and together.

Effect on the example, 1M rows at full speed: 9.59s → 5.71s wall, peak RSS 1010 MB → 205 MB.
The 40 MB/s cap it used to run under is no longer worth paying for: throttled is 172 MB and
12.59s, so the cap now buys 33 MB for 2.2x the wall clock, and the example ships uncapped.

### Bounded memory needs a runtime that can be slowed down

**This is the section that decided the runtime.** The project was written in Bun and now runs on
Node 24, for the one reason below.

Everything above holds while the sink is fast. Put a real writer behind it — SQLite, one
transaction per batch, `examples/basic/src/sqlite.ts` — and on Bun peak RSS scales with feed
length again: 288 / 412 / 1058 MB across 250k / 750k / 1.5M rows, against 182 / 205 / 187 MB into
a counting sink. The same example on Node 24, unchanged apart from the port:

```
   rows     Bun 1.3.14     Node 24
   250k         288 MB      275 MB
   750k         412 MB      272 MB
   1.5M        1058 MB      262 MB
```

Flat, which is the guarantee the project exists to make. The rest of this section is why.

Neither the store nor the collector: 1.5M rows straight into the same SQLite holds ~110 MB with a
3 MB WAL, and the whole pipeline from a local file is flat at 226 MB with the identical sink.
Only HTTP plus a slow sink grows, because nothing in Bun 1.3.14 lets a consumer slow a response
down. Hold a body without reading it:

```
                             3s idle          |                            3s idle
  Bun 1.3.14 fetch h1.1      517 MB           |  Node 24 node:http          65 MB
  Bun 1.3.14 fetch h2        417 MB           |  Node 24 h2 client          80 MB
  Bun 1.3.14 fetch h3        415 MB           |  Node 24 undici             72 MB
  Bun 1.3.14 node:http       602 MB *         |  Bun node:net + pause       37 MB *
  Bun 1.3.14 undici          694 MB *         |  Bun.connect + pause        31 MB *
  Bun 1.4.0-canary fetch      18 MB           |     200 MB body; * = 307 MB body
```

Read it as three facts. The rate is the only variable — `for await`, `getReader()` and `pipeTo`
measure 625 / 641 / 649 MB, and a consumer that keeps up is flat at ~85 MB in all three, because
the queue grows exactly as fast as the consumer falls behind. It is not the protocol: h2 and h3
have mandatory flow control, were written in 2026, and inherited the same behaviour. And it is
not the client — `undici` is pure JS over `node:net`, holds flat on Node, and runs away on Bun
unchanged, so every client above Bun's stream and `http` compat inherits the fault.

The cause is that `Response.body` is a *default* stream, not a readable **byte** stream: a BYOB
reader is the only shape where the consumer's demand reaches the producer, and asking for one
throws `ReadableStreamBYOBReader needs a ReadableByteStreamController`
([oven-sh/bun#6643](https://github.com/oven-sh/bun/issues/6643), open). There is nothing to patch
either — the body is built below the JS boundary, with no high-water mark and no queuing strategy
hook. `run` is not implicated: its counters are keyed by fixed names, `issues.sample` is capped,
and the same code with a counting sink is flat at 214 MB.

Two Bun-side workarounds were built, measured and removed. Ranged windows in `httpSource` got
1148 → 307 MB but need a server that honours Range, which a feed generated per request does not.
A hand-written HTTP/1.1 client over `Bun.connect` got 1058 → 246 MB flat, and gzip would have
been fine — `DecompressionStream` is a `TransformStream`, so it carries demand through unchanged
— but HTTP/2, proxy `CONNECT` and owning a protocol client are not worth one runtime's bug.

The decisive measurement, taken while still on Bun, was that porting the *reader* does not escape
it — only porting the *runtime* does:

```
      feed   fetch on Bun   node:http on Bun   node:http on Node
     50 MB       144.2 MB           227.4 MB            119.2 MB
    100 MB       204.2 MB           394.9 MB            136.5 MB
    200 MB       304.9 MB           703.6 MB            115.3 MB
```

The middle column is the one worth having, because it is where the claim could have been wrong:
on Bun a `node:http` reader that pauses its socket is *twice as bad* as `fetch`, because the
compat layer beneath it discards the pause. A `SourceReader` cannot fix a runtime that will not be
slowed down, so the runtime changed.

**And once it changed, the second adapter had no reason to exist.** There was a
`@gristmill/adapter-node` — 185 lines over `node:http`, pausing the `Readable` when `desiredSize`
went non-positive, with hand-rolled redirects, a headers-only timeout, and gzip inflated on the
far side of the pause. It was deleted, because on Node plain `fetch` already holds the line:

```
      feed   peak RSS, consumer held to 20 MB/s
    200 MB              144.4 MB
    400 MB              157.4 MB
    800 MB              146.3 MB     542 MB gzipped: 128.9 MB
```

Flat across a 4x feed. undici's receive queue is bounded, so `httpSource` inherits the guarantee
without implementing it. The paused-socket adapter measured 25 MB tighter plain and 40 MB tighter
gzipped — real, since undici inflates inside its own buffer — but a constant offset is not the
property this project promises. Memory being a function of batch size rather than file size is,
and `fetch` delivers it. 185 lines of hand-rolled HTTP to save 25 MB is the trade this document
argues against everywhere else, so it went the same way as the Bun workarounds.

What was genuinely lost with it: reading bytes still compressed, which Node's `fetch` cannot
express at all. If a feed ever needs its wire bytes — a stored-gzip passthrough, a checksum over
the encoded form — that adapter comes back, and `git log` has it.

For the record, since it is the reason not to read this as an argument against Bun: **Bun
1.4.0-canary fixes it** — 18 MB idle, and 1.5M rows into SQLite goes 1058 → 216 MB, flat and
faster than Node. It was unreleased when this was decided, and canary had its own regression
(`Bun.serve` dropped `content-length` on HEAD, failing two `stat()` tests). Node was chosen for a
mature HTTP stack and a released fix, not because Bun is incapable.

Above the transport, the numbers throughout this document were taken on JavaScriptCore. A single
confirming run on V8 after the port kept every ranking that mattered — `csv-parse` 9.55x slower
than the hand-written reader, `sax-wasm` 2.46x slower than `saxes` — but the prose below has not
been rewritten around V8 figures. See PLAN.md item 12.

---

## Schema validation for typed chunks

Runs **once per row** — the hottest loop after parsing.

### The finding

Validators split into two families and the gap is large:

- **Interpreted** (Zod v3): walks the schema tree every call. ~300K ops/sec.
- **Compiled** (TypeBox+Ajv, ArkType, Typia, Zod v4's JIT): generate specialised code once.
  ~6–8M ops/sec.

Published numbers disagree on details — one benchmark puts ArkType ahead of TypeBox, another
puts TypeBox+Ajv ~1.5x ahead of ArkType and ~20x ahead of Zod v4. Treat exact ratios as noise.
The *direction* is consistent everywhere: **compiled >> interpreted by roughly an order of
magnitude.** Zod v4 is a real 2–14x improvement over v3 and fine for API handlers, but it is
not the fastest option for a per-row loop.

At 10M rows, 2M vs 8M ops/sec is 5s vs 1.25s of pure validation. Not everything — but across a
nightly run of hundreds of feeds it compounds.

### Decision

**Use Standard Schema as the port.** A ~60-line TypeScript interface (a `~standard` property
exposing `validate` plus inferred types), designed by the Zod / Valibot / ArkType authors and
implemented by all three. The pipeline depends on `StandardSchemaV1`, not on any library — so
the validator is swappable exactly like the runtime, at zero runtime cost since it's a
type-level spec with nothing to install.

```ts
import type { StandardSchemaV1 } from "@standard-schema/spec";

export type RowSchema<T> = StandardSchemaV1<unknown, T>;
export type Row<S> = StandardSchemaV1.InferOutput<S>;   // types flow from the schema
```

- **Hot path (per-row):** TypeBox + Ajv. JSON Schema output is a bonus — the same document
  drives OpenAPI docs and per-tenant feed contracts. ArkType if the string-literal API appeals.
- **Cold path (job envelopes, config, HTTP bodies):** Zod v4. Ergonomics win where throughput
  is irrelevant, and both satisfy the same port.

### Measured on Bun — the caveat was worth testing

AJV, TypeBox and Zod v4 all get their speed from runtime codegen (`new Function` / `eval`), and
every published number above is from Node/V8. Bun runs JavaScriptCore. `pnpm bench:validators`
(`packages/bench`) runs all four against real generated feed rows, 1-in-1000 invalid:

```
200,000 rows, 5 runs, best of. Bun 1.3.14 (JavaScriptCore) — not re-taken on V8

validator        rows/sec    vs fastest
hand-written     16-21M           1.00x
ArkType          11-13M      1.4 - 1.7x
TypeBox + Ajv     8-9M       2.0 - 2.3x
Zod v4            3.1M       5.4 - 6.6x
```

Ranges, not points: absolute throughput moved ~25% between back-to-back runs on an otherwise
idle machine, so anything tighter than "these are the bands" would be reading noise. The
ordering was stable across runs. All four accept exactly the same 199,800 rows, so this
compares like with like.

Two of the imported claims do not survive the move to JSC. **ArkType beats TypeBox+Ajv by
~1.4x here, rather than trailing it by 1.5x** — the ordering inverts. And TypeBox+Ajv leads
Zod v4 by under 3x, not the ~20x reported on V8; Zod v4's JIT closes most of that gap on
JavaScriptCore.

**The decision this actually forces: it doesn't matter.** On a 1M-row run, validation is 28ms
of 2100ms — 1%. The slowest option here would add ~160ms to a run where fetch costs 1220ms and
coercion 465ms. Picking a validator to win the per-row loop optimises the cheapest stage in the
pipeline.

So: the hot-path recommendation above stands only as "any compiled validator is fine". Choose on
ergonomics, JSON Schema output, or error quality — the throughput difference is invisible from
outside. Revisit if a schema ever gets deep or heavily unioned, where the gap widens.

The example took that advice and ships Zod v4: the schema is shorter than the hand-written one,
`Product` is inferred rather than declared twice, and rejects say
`Too small: expected string to have >=1 characters` instead of `required`. It cost what the
benchmark predicted — validate went from 48ms to 363ms on a 1M-row run, 1% to 10%, against
fetch at 1777ms. Swapping it for Valibot, ArkType or TypeBox+Ajv touches the one `z.object`
call and nothing else, which is the property the Standard Schema port exists to give.

### Measured on Bun — coercion in `normalize` or in the schema?

The pipeline has both a `normalize` stage and a `schema`, and the schema could do both jobs:
Standard Schema's input is `unknown`, so a transforming schema can eat the parser's row
directly. `pnpm bench:coerce`, same rows as above, all four ending at the same `Product`
and accepting the same 199,800.

Two variables move here, not one, so it is a 2x2 — where coercion runs, and how strong a
validator checks the result. Reading the ranking alone gets this backwards:

```
200,000 rows, 5 runs, best of. Bun 1.3.14 (JavaScriptCore) — not re-taken on V8

coerce in / rules by      rows/sec      ms   vs fastest
D stage  + hand-written   1.87M         107      1.00x
B schema + inline         1.44M         139      1.30x
A stage  + Zod            1.29M         155      1.45x
C schema + Zod            1.16M         173      1.62x
```

Points, not ranges, unlike the validator numbers above: each candidate here does enough work
per row that the fixed per-run jitter is a much smaller share of it. Four back-to-back runs put
A at 1.27-1.31M, ~3.5% apart, with the ordering identical every time. So a 1.12x gap is signal.

**Hold the rules constant and the stage wins both times** — A over C by 1.12x, D over B by
1.30x. `.pipe`ing a transform into the shared schema re-enters the object parser a second
time, which is exactly the work `normalize` avoids by handing a plain object to a schema that
only asserts.

**B over A is the diagonal and says nothing.** Coercing inside a transform drags the domain
rules in with it: "`priceMinor` is a positive integer" becomes a hand-written `if` rather than
`z.int().positive()`. That is the gap the validator benchmark above already measured, wearing a
placement costume — 5-6x there on validation alone, 1.45x here where validation is a minority of
the loop. And those rules are re-stated per feed, free to drift.

So: **`normalize` + schema is the faster placement, but the arrangement the example ships is
not the fastest arrangement.** D is, by 1.45x, and D is A with the hand-written schema this
document already talked the example out of. That trade was made deliberately and for
ergonomics — validate went 1% -> 10% of a run — and it is a separate axis from this one. The
placement decision holds whichever validator that axis lands on.

- **The schema describes the domain; `normalize` describes a feed.** One `Product` schema, one
  `normalize` per (format, tenant). Fold the mapping into the schema and there is a schema per
  tenant, which makes the sink's element type a property of whoever sent the feed.
- **Two timed phases.** "Coercion is slow" and "validation is slow" have different fixes, and
  merging them yields one number that can't tell you which.
- **One rejection authority.** `normalize` is total and lossy — unparseable becomes `undefined`
  — and the schema is the only thing that turns that into a rejected row with a path.

Skip `normalize` entirely when the parser's row already has the right types — it's optional, and
an absent one costs nothing.

### Rules for the hot loop

- Validate **at the batch boundary**, not inside the parser callback — keeps the parser's inner
  loop monomorphic.
- **Never throw per bad row.** Exception construction captures a stack trace and is orders of
  magnitude slower than returning a result object.
- **Bound the error buffer.** First ~500 issues plus per-code counts. A feed where every row
  fails must not OOM the process reporting about it.
- **Coerce in `normalize`, not in the schema.** `"12,99 zł"` -> `1299` belongs in `coerce.ts`,
  called from the stage that knows the feed. Not a throughput rule — see above; it keeps the
  schema per-domain instead of per-tenant.
- Validation is CPU-bound and pure — the natural thing to move into a worker.

---

## Performance rules

- Nothing calls `.text()`, `.json()`, or `readFile` on input. Ever. Enforce in review.
- `TextDecoder` with `{ stream: true }` — naive per-chunk decode corrupts multi-byte UTF-8 split
  across boundaries. A silent data bug, not just a perf one.
- Chunk size 64 KB–1 MB. Bun reads through a shared 250 KB buffer, so concurrent streams cost
  O(1) memory rather than O(streams) — relevant when ingesting many feeds at once.
- SQLite: WAL, `synchronous = NORMAL`, prepared statements, one txn per 1–5k rows.
- Progress events throttled to ~10/sec. Per-row events will drown subscribers and dominate the profile.
- Feed-level concurrency: a semaphore with a fixed limit, sized to write throughput not CPU count.
- Row hash for idempotency — unchanged rows skip the write entirely, which on delta feeds is
  most of them.

## What to measure

Print at the end of every job:

- rows/sec, MB/sec
- peak RSS (must stay flat across 1 GB / 10 GB / 40 GB input)
- time-to-first-row (streaming health check)
- % time in fetch vs parse vs validate vs write
- redelivery rate and DLQ depth (the upstream health signal)
- Bun vs Node on identical input — the port design makes this a one-flag comparison

---

## References

- Standard Schema — https://standardschema.dev
- Validator benchmarks — https://www.pkgpulse.com/guides/zod-v4-vs-arktype-vs-typebox-vs-valibot-2026
- Zod vs TypeBox — https://www.pkgpulse.com/blog/zod-vs-typebox-2026
- CSV parser benchmarks (5M-row memory limits) — https://github.com/dev-ahmadbilal/csv-parser-benchmarks
- saxes — https://github.com/lddubeau/saxes
- sax-wasm — https://www.npmjs.com/package/sax-wasm
- Bun S3 (`.stream()`, `.slice()`, multipart) — https://bun.com/docs/runtime/s3
- Bun streams — https://bun.com/docs/runtime/streams
- Bun's shared 250 KB read buffer — https://corner.buka.sh/how-bun-beats-node-js-in-file-streaming-performance-the-power-of-a-shared-250-kb-buffer/
- Bun vs Node on tight logic loops — https://dev.to/samchon/bun-is-up-to-20x-slower-than-nodejs-in-logic-operations-305d