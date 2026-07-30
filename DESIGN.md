# Design — bulk feed ingestion

*A penstock is the pressurised pipe that carries water from a reservoir into a turbine. It
controls the flow rate so the machine downstream isn't destroyed by the head of water above it.
That is this project.*

**Purpose: bulk-import large volumes of product data from feed files.** Not a demo — a worker
that runs continuously, pulls feeds from object storage, and grinds them into a normalised store.

**Runs on Node 24, from TypeScript source.** Node strips the types, so there is no build step.
Every runtime-specific API sits behind a port: `@gristmill/core` has no `node:` import at all.

Layout and commands are in [README.md](README.md). This file is why, what was measured, and what
is next. Where a measurement contradicted a recommendation, both are kept — the reversals are the
useful part.

---

## Hard constraints

1. **Input exceeds RAM.** A 40 GB CSV must process in bounded memory. Memory is a function of
   batch size, not file size. Everything else follows from this.
2. **Constant-ish memory.** RSS over a big run should be a horizontal line. If it isn't,
   something buffers.
3. **Typed chunks.** Downstream code receives `Product[]`, not `unknown[]`. Types derive from
   the schema, never declared twice.
4. **Runtime-swappable.** Node today; another runtime should cost an adapter set, not a rewrite
   of the pipeline. This has been exercised once, for real — see the runtime section.
5. **Upstream-agnostic.** A job may arrive from HTTP, a queue, a Kafka topic, an S3 event, or
   cron. The pipeline must not know or care which.

Explicit non-goal: heroic recovery of malformed XML. Reject, count, move on.

---

## Upstream: two ports, not one

The critical split. **How a job arrives** and **where the bytes live** are independent concerns,
and conflating them is what makes ingest services impossible to re-platform.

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
  stat(ref: SourceRef): Promise<{ size?: number; etag?: string; acceptsRanges: boolean }>;
  open(ref: SourceRef, range?: { start: number; end?: number }): Promise<ReadableStream<Uint8Array>>;
}

// 3. What we tell the world.
interface EventPublisher {
  emit(event: IngestEvent): Promise<void>;
}
```

Only `SourceReader` is implemented. `open()` with a range throws `RangeUnsupported` rather than
silently handing back the whole body from offset zero — that silent case is the one that
duplicates rows.

### The job envelope

**Never put the payload on the queue. Put the pointer.** Kafka's default max message size is
~1 MB; a feed is gigabytes. The message describes work; object storage holds the bytes.

```ts
type IngestJob = {
  v: 1;                                    // versioned — envelopes outlive code
  jobId: string;                           // idempotency key
  source: { kind: "s3" | "file" | "http"; uri: string; etag?: string };
  format: "csv" | "xml" | "jsonl";
  tenant: string;
  mode: "full" | "delta";
  attempt: number;
};
```

Validate the envelope with the same Standard Schema port used for rows — the one place Zod's
ergonomics are worth the cost, since it runs once per job.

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
- **Kafka** kicks a consumer out of the group if it doesn't poll within `max.poll.interval.ms`
  (default 5 min). Rebalance mid-job, partition reassigned, work lost and redone.

The fix is the same in both cases: **decouple consuming from processing.** The consumer loop does
nothing but hand the job to a bounded worker pool and immediately return to polling. Kafka:
`pause()` the partition while processing, `resume()` after, commit offsets only on completion.
SQS: renew visibility from a heartbeat timer on the `Lease`.

This is why `Lease.heartbeat()` is in the port and not an implementation detail.

### At-least-once is the only delivery guarantee you get

- **Job-level dedupe** — `jobId` + source `etag` in a `processed_jobs` table, checked before work.
- **Row-level idempotency** — hash of the normalised row, upsert on conflict. Already in the
  design for change detection; delivery semantics make it mandatory rather than nice-to-have.
- **DLQ after N attempts** with the reason. A poison feed must not block the queue forever, and
  it must not be silently dropped either.

### Checkpointing, resume, and backpressure upstream

If a worker dies at row 30M of 45M, restarting from zero is unacceptable. Persist
`{ jobId, byteOffset, rowsDone }` every batch and reopen with a byte range. **Gzipped sources are
not range-resumable** without an index — either store feeds uncompressed or accept full restart
for `.gz`. Worth deciding early; it affects the storage bill.

Extend backpressure to job intake too: a fixed-size worker pool, prefetch limited to pool
capacity. `Promise.all` over jobs is the same bug as `.text()` over a file, one level up.

### Outbound events

Emit `ingest.started` / `progress` / `completed` / `failed` to the same bus. Costs nothing, makes
the service composable, and an SSE frontend becomes another subscriber rather than a special case
wired into the pipeline.

---

## Ports and adapters

| Port | Node adapter | Built? |
|---|---|---|
| `SourceReader` (http) | global `fetch` — undici's queue is bounded, so this is 57 lines | yes |
| `SourceReader` (s3) | `@aws-sdk/client-s3` + `Range` header | no |
| `SourceReader` (file) | `Readable.toWeb(createReadStream(p))` | no |
| `JobIngress` (kafka) | `kafkajs` or `confluent-kafka-javascript` | no |
| `JobIngress` (queue) | `ioredis` / BullMQ | no |
| `Store.upsertBatch` | `node:sqlite`, or `better-sqlite3` | example only |
| `Server.serve` | `node:http`, bridged to `Request`/`Response` by `fixtures/src/serve.ts` | fixtures only |
| `WorkerPool` | `node:worker_threads` | no |
| `Hasher` | `node:crypto`, or a 53-bit non-crypto hash where a collision costs a missed update | example only |

Everything crossing a port boundary is a **Web Stream**, so the seam is free.

Two notes that actually bite:

- **The S3 adapter is the one with real work in it.** `@aws-sdk/client-s3` needs a `Range` header
  per read and its own multipart handling. Budget more code than the port's shape suggests.
- **Kafka client choice is a port-boundary decision, not a preference.** `kafkajs` is pure JS and
  runs anywhere; `confluent-kafka-javascript` wraps librdkafka natively, which is faster and pins
  the adapter to Node. Default to `kafkajs`, and if throughput later demands librdkafka, the app
  config must reflect that the adapter is no longer portable.

---

## Pipeline

```
JobIngress -> lease -> SourceReader.open(ref, range?)
  -> chunk   (chunkBytes, default 64 KiB)
  -> parse   (incremental CSV / XML)    ->  raw rows
  -> batch   (1000 rows)
  -> normalize                          ->  plain objects
  -> validate (per batch)               ->  Product[] + Issue[]
  -> sink (one txn) + checkpoint
  -> EventPublisher.emit(progress)      (throttled)
  -> lease.ack()
```

`run()` returns a `Report`: rows, bytes, per-stage timings, issue counts and a bounded sample.
Fetch time is clamped so a read still in flight across a flush isn't billed to it — billing it
end to end put the flush in `fetch`, and since parse is the remainder, parse paid for the same
error twice.

`chunkBytes` caps what one read hands to parse. `fetch` coalesces and can answer with megabytes
regardless of how the server wrote them; capping that is core's job, not the adapter's, because
every source has the problem and the budget belongs next to `batchSize`.

---

## Parsing: both parsers ended up hand-written

Only streaming parsers were considered. PapaParse and csv-simple-parser are the fast ones people
reach for, both need the whole document in memory, and that fails constraint 1 before throughput
is worth measuring. `fast-xml-parser` is out for the same reason — and it coerces `<id>0071</id>`
to the number `71`, silently repairs malformed nesting, and throws on an element named
`__proto__`, which is legal XML the fixture suite tests for.

`pnpm bench:parsers` runs the candidates over generated feeds in 64 KB chunks, which is what an
HTTP body actually delivers:

```
CSV — 200,000 rows, 53 MB          XML — 200,000 rows, 97 MB
parser            rows/s   vs      parser                  rows/s   vs     usable
uDSV              1,298k  0.52x    saxes, tags only          268k  0.85x   —
ours                672k  1.00x    ours                      228k  1.00x   ships
csv-parse           136k  4.94x    htmlparser2, tags only    214k  1.07x   no
                                   saxophone, tags only      206k  1.11x   no
                                   sax-wasm, tags only       109k  2.09x   yes
```

The `tags only` rows build no rows — they count tag events and throw the document away, so each
is that library's ceiling rather than a candidate. Ours is the only XML entry that materialises a
node per row and it still clears every ceiling but one.

**`csv-parse` is 4.9x slower than 70 lines of hand-written scanning.** The memory argument that
originally justified it does not separate them — both stream, both stay flat — so the constraint
that ruled out PapaParse never distinguished these two at all.

**uDSV is 1.9x faster still and was rejected on correctness.** Given a three-column header and a
short row it merges that row with the next instead of padding: `1,ok` followed by `2,ok,9.99`
comes back as one record with `title: "ok\n2"`. Ragged rows are routine in affiliate feeds, and
fusing two products into one is worse than any throughput number is good.

**The two libraries that beat `saxes` both fail on semantics.** `saxophone` does not decode
entities — `Steel &amp; Oak` and `caf&#233;` arrive raw, attributes come back as an unparsed
string, and malformed input neither errors nor finishes: the run hangs. `htmlparser2` applies HTML
error recovery even in `xmlMode`, so `<item><title>dangling<item>` invents the missing close tags
rather than failing, yielding plausible rows with silently wrong nesting. Worse than an error.

### The first conclusion was that XML keeps its dependency. That was wrong.

The argument was that CSV's grammar is delimiters and quotes while XML needs entities, CDATA,
attributes, comments, PIs and strictness. What that missed is that the cost which mattered was
never in the grammar — it was one allocation per element and one string per text fragment, and
throughput barely shows it, because garbage that dies immediately is cheap to collect. It showed
up as peak RSS climbing with feed length while the live heap stayed flat.

So XML is ours too, on the same strategy as CSV: jump to the next `<` with `indexOf`, slice
between, and walk character by character only inside a tag. `@gristmill/parsers` has no runtime
dependencies. Where the allocations went:

- Close tags compare in place against the name the start tag interned, so unwinding an element
  allocates nothing. One `slice` per element total, on the way in.
- A start tag is scanned to its `>` before any state moves, so a tag split across two chunks is
  held and re-read rather than half-applied. That is the only correctness trap in a streaming
  tokeniser and it is worth the second pass over ~40 characters.
- Whitespace-only text runs never become strings — in a pretty-printed feed the indentation
  between elements is the commonest text run, and it trims to nothing anyway.
- Entity decoding is skipped when the run has no `&`, which is most of a feed. The entity table
  is a `Map`, not an object literal, because the key comes from the feed: `&constructor;` on an
  object literal resolves to a function.

Two caps keep the bounded-memory claim true when a document is hostile rather than merely
malformed, and they are the XML spelling of CSV's `maxRowChars`. **4M characters per token**:
text ends at the next `<`, so only an unterminated CDATA section or comment can grow past it.
**256 nested elements**: real feeds nest three or four deep, and `<a><a><a>…` otherwise costs a
frame per element for as long as the bytes last. Both fail the run, which an unclosed tag already
did — they only make it fail sooner, and in bounded space.

Undeclared entities are left exactly as written rather than failing the run. A bare `&` in a
product title is malformed XML and every feed ships one; trading a catalogue for a character is
the wrong call. DTD entity declarations are not expanded either, which is what makes
billion-laughs structurally impossible here rather than merely guarded against.

### Raw row types

Each parser exports its own row type, and that type flows to `normalize`, `validate` and `sink`:

| parser | raw row |
|---|---|
| `csvRows` | `Record<string, string>` — flat, every value a string |
| `xmlRows` | `XmlNode` — nested, attributes included |
| `jsonlRows` | `unknown` — one parsed value per line (not built) |

```ts
type XmlNode = { [key: string]: string | XmlNode | Array<string | XmlNode> };
// <item id="5"><price currency="PLN">12,99</price><tag>a</tag><tag>b</tag></item>
// -> { "@id": "5", price: { "@currency": "PLN", "#text": "12,99" }, tag: ["a", "b"] }
```

`@` for attributes, `#text` for element text, repeated tags collapse to arrays. Ugly on purpose —
it is lossless, and `normalize` flattens it. Nodes have a **null prototype**: an element named
`__proto__` is legal XML, and on a normal object that assignment reaches the inherited setter,
making the row's prototype whatever the feed sent.

This is the seam that makes per-tenant feed contracts work: same pipeline, same sink, one
`normalize` per (format, tenant), one `Product` schema underneath all of them.

---

## Bounded memory

`pnpm bench:memory` is the check that fails if the central claim stops being true. It runs one
child process per measurement — peak RSS never comes back down, so two runs in one process
measure the first plus the second — and never buffers the feed, generates it in-process, or
collects the rows, because all three would measure the harness.

It reports two speeds because the unthrottled column is the sensitive one, and it is what caught
the last regression:

```
CSV          full speed              throttled to 40 MB/s   unread   retained
  200,000     133 MB @ 241,880/s     131.5 MB @ 150,154/s     0 MB    11.6 MB
  600,000   129.9 MB @ 249,478/s     128.2 MB @ 149,022/s     0 MB    11.6 MB
1,200,000   129.2 MB @ 245,080/s     128.8 MB @ 148,351/s     0 MB    11.6 MB

XML          full speed              throttled to 40 MB/s   unread   retained
  200,000     155 MB @ 122,894/s     141.1 MB @  82,332/s     0 MB    11.7 MB
  600,000   177.9 MB @ 124,295/s     172.9 MB @  81,980/s     0 MB    11.7 MB
1,200,000   172.3 MB @ 121,435/s     175.8 MB @  81,775/s     0 MB    11.7 MB
```

Nothing accumulates: `unread` is the bytes fetched but not yet parsed, and `retained` is
`v8.getHeapStatistics().used_heap_size` after a forced collection. Both are flat across a 6x feed.

Treat the figures as directional. Peak RSS on this workload spans ±15% across identical runs —
one arm measured five times ran 638 to 813 MB — so anything under about 20% needs repeats before
it means anything. Two earlier rounds of this investigation reported differences well inside that
band, and separately measured a harness that buffered the whole feed before parsing, which put
the input array in every number.

### The knee that used to be here

On `saxes` the same three sizes read 222, 373 and 568 MB unthrottled against ~110 MB throttled,
and that gap was diagnosed wrong twice. The heap was never what grew: sampled every 50k rows it
oscillated between 3 and 60 MB and never trended. What grew was committed pages — freed memory
went back to JavaScriptCore's block allocator, which returns pages to the OS on a lazy scavenger,
and above roughly 40 MB/s of ingest the allocation rate outran the decommit rate.

Worth knowing because **every GC knob was the wrong fix and all of them measured as noise**:
`forceRAMSize` at 256 MB gave 531 MB against a 579 MB baseline, at 64 MB it gave 708 MB,
`useConcurrentGC=false` gave 695 MB, a forced collection every 100k rows gave 659 MB — inside the
±15% band, in both directions. Micro-optimising the parser did not work either. The only lever
that ever moved the symptom was capping the read rate. The fix was to stop producing the garbage,
which is what the hand-written XML tokeniser did.

### Bounded memory needs a runtime that can be slowed down

**This is the section that decided the runtime.** The project was written in Bun and moved to
Node 24, for this reason alone.

Everything above holds while the sink is fast. Put a real writer behind it — SQLite, one
transaction per batch, `examples/basic/src/sqlite.ts` — and on Bun peak RSS scaled with feed
length again:

```
   rows     Bun 1.3.14     Node 24
   250k         288 MB      275 MB
   750k         412 MB      272 MB
   1.5M        1058 MB      262 MB
```

Neither the store nor the collector was at fault: 1.5M rows straight into the same SQLite holds
~110 MB, and the whole pipeline from a local file was flat at 226 MB with the identical sink. Only
HTTP plus a slow sink grew, because nothing in Bun 1.3.14 let a consumer slow a response down.
Holding a body for 3s without reading it cost 517 MB on Bun's `fetch` against 65 MB on Node's
`node:http`; `undici` — pure JS over `node:net` — held flat on Node and ran away on Bun unchanged,
so every client above Bun's stream compat inherited the fault. Consumption style made no
difference (`for await`, `getReader()`, `pipeTo` within 4% of each other) and neither did the
protocol (h2 and h3 have mandatory flow control and behaved the same).

The cause: `Response.body` was a *default* stream, not a readable **byte** stream. A BYOB reader
is the only shape where consumer demand reaches the producer, and asking for one threw
([oven-sh/bun#6643](https://github.com/oven-sh/bun/issues/6643)). Nothing to patch either — the
body is built below the JS boundary, with no high-water mark and no queuing-strategy hook.

The decisive measurement was that porting the *reader* did not escape it — only porting the
*runtime* did:

```
      feed   fetch on Bun   node:http on Bun   node:http on Node
     50 MB       144.2 MB           227.4 MB            119.2 MB
    100 MB       204.2 MB           394.9 MB            136.5 MB
    200 MB       304.9 MB           703.6 MB            115.3 MB
```

The middle column is the one worth having, because it is where the claim could have been wrong: on
Bun a `node:http` reader that pauses its socket is *twice as bad* as `fetch`, because the compat
layer beneath it discards the pause. A `SourceReader` cannot fix a runtime that will not be slowed
down, so the runtime changed.

**And once it changed, the second adapter had no reason to exist.** `@gristmill/adapter-node` was
185 lines over `node:http` that paused the `Readable` when `desiredSize` went non-positive, with
hand-rolled redirects, a headers-only timeout, and gzip inflated on the far side of the pause. It
was deleted, because on Node plain `fetch` already holds the line. `bench:memory` sweeps 50 / 100
/ 200 MB; this run extended it to 800 MB and added a compressed feed, because a plateau is only
worth believing if you push past where it should have broken:

```
    200 MB   144.4 MB
    400 MB   157.4 MB
    800 MB   146.3 MB      542 MB decompressed, gzipped on the wire: 128.9 MB
```

undici's receive queue is bounded, so `httpSource` inherits the guarantee without implementing it.
The paused-socket adapter measured 25 MB tighter plain and 40 MB tighter gzipped — real, since
undici inflates inside its own buffer — but a constant offset is not the property this project
promises. Memory being a function of batch size rather than file size is, and `fetch` delivers it.
185 lines of hand-rolled HTTP to save 25 MB is the trade this document argues against everywhere
else. What was genuinely lost: reading bytes still compressed, which Node's `fetch` cannot express
at all. If a feed ever needs its wire bytes, that adapter comes back — `git log` has it.

For the record, since this is not an argument against Bun: **Bun 1.4.0-canary fixes it** — 18 MB
idle, and 1.5M rows into SQLite goes 1058 → 216 MB, flat and faster than Node. It was unreleased
when this was decided, and canary had its own regression (`Bun.serve` dropped `content-length` on
HEAD, failing two `stat()` tests). Node was chosen for a mature HTTP stack and a released fix.

**No test catches any of this.** The suite passed throughout, which is how the fault survived four
phases: a test that reads as fast as it can never builds a read-ahead queue at all.

---

## Validation

Runs **once per row** — the hottest loop after parsing.

### The port

**Standard Schema.** A ~60-line TypeScript interface (a `~standard` property exposing `validate`
plus inferred types), designed by the Zod / Valibot / ArkType authors and implemented by all
three. The pipeline depends on `StandardSchemaV1`, not on any library, at zero runtime cost since
it is a type-level spec with nothing to install.

```ts
import type { StandardSchemaV1 } from "@standard-schema/spec";
export type RowSchema<T> = StandardSchemaV1<unknown, T>;
export type Row<S> = StandardSchemaV1.InferOutput<S>;   // types flow from the schema
```

### Measured: the choice does not matter

Validators split into interpreted (Zod v3, ~300K ops/sec) and compiled (TypeBox+Ajv, ArkType,
Zod v4's JIT — millions). Published numbers put TypeBox+Ajv ~1.5x ahead of ArkType and ~20x ahead
of Zod v4. `pnpm bench:validators`, 200,000 real generated rows, 1-in-1000 invalid:

```
validator        rows/sec   vs fastest
hand-written      63.1M          1.00x
ArkType           11.3M          5.59x
TypeBox + Ajv      6.4M          9.93x
Zod v4             2.9M         21.61x
```

**ArkType is ahead of TypeBox+Ajv, not 1.5x behind it** — the published ordering inverts, and it
inverted the same way on JavaScriptCore, so this is not an engine artefact. Zod v4 trails
TypeBox+Ajv by ~2.2x rather than the reported ~20x.

**The decision this forces: it doesn't matter.** On a 1M-row run, validation is a low single-digit
percentage of wall clock against fetch. Picking a validator to win the per-row loop optimises the
cheapest stage in the pipeline. Choose on ergonomics, JSON Schema output, or error quality.

The example took that advice and ships Zod v4: the schema is shorter than the hand-written one,
`Product` is inferred rather than declared twice, and rejects say `Too small: expected string to
have >=1 characters` instead of `required`. It cost roughly what the benchmark predicted — validate
went from ~1% to ~10% of a run. Swapping it touches one `z.object` call and nothing else, which is
the property the port exists to give.

### Measured: coercion belongs in `normalize`, not the schema

Standard Schema's input is `unknown`, so a transforming schema could eat the parser's row
directly. `pnpm bench:coerce` is a 2x2 — where coercion runs, and how strong a validator checks
the result — because reading the ranking alone gets this backwards:

```
coerce in / rules by      rows/sec     ms   vs fastest
D stage  + hand-written      2.73M     73       1.00x
B schema + inline            1.36M    148       2.01x
A stage  + Zod               1.35M    148       2.02x
C schema + Zod               0.91M    220       2.99x
```

**Hold the rules constant and the stage wins both times** — A over C, D over B. `.pipe`ing a
transform into the shared schema re-enters the object parser a second time, which is exactly the
work `normalize` avoids by handing a plain object to a schema that only asserts.

**B over A is the diagonal and says nothing.** Coercing inside a transform drags the domain rules
in with it: "`priceMinor` is a positive integer" becomes a hand-written `if` rather than
`z.int().positive()`. That is the validator gap above wearing a placement costume, and those rules
are then re-stated per feed, free to drift.

The non-throughput reasons matter more:

- **The schema describes the domain; `normalize` describes a feed.** One `Product` schema, one
  `normalize` per (format, tenant). Fold the mapping into the schema and there is a schema per
  tenant, which makes the sink's element type a property of whoever sent the feed.
- **Two timed phases.** "Coercion is slow" and "validation is slow" have different fixes, and
  merging them yields one number that cannot tell you which.
- **One rejection authority.** `normalize` is total and lossy — unparseable becomes `undefined` —
  and the schema is the only thing that turns that into a rejected row with a path.

Skip `normalize` entirely when the parser's row already has the right types; an absent one costs
nothing.

### Rules for the hot loop

- Validate **at the batch boundary**, not inside the parser callback — keeps the parser's inner
  loop monomorphic.
- **Never throw per bad row.** Exception construction captures a stack trace and is orders of
  magnitude slower than returning a result object.
- **Bound the error buffer.** First ~500 issues plus per-path counts. A feed where every row fails
  must not OOM the process reporting about it.
- Validation is CPU-bound and pure — the natural thing to move into a worker.

---

## Performance rules

- Nothing calls `.text()`, `.json()`, or `readFile` on input. Ever. Enforce in review.
- `TextDecoder` with `{ stream: true }` — naive per-chunk decode corrupts multi-byte UTF-8 split
  across boundaries. A silent data bug, not just a perf one.
- Chunk size 64 KB–1 MB, capped by `chunkBytes` rather than by whatever the source hands over.
- SQLite: WAL, `synchronous = NORMAL`, prepared statements, one txn per 1–5k rows.
- Progress events throttled to ~10/sec. Per-row events drown subscribers and dominate the profile.
- Feed-level concurrency: a semaphore sized to write throughput, not CPU count.
- Row hash for idempotency — unchanged rows skip the write entirely, which on delta feeds is most
  of them.

## What to measure

Print at the end of every job: rows/sec and MB/sec; peak RSS (must stay flat across 1 GB / 10 GB /
40 GB input); time-to-first-row, which is the streaming health check and must be taken at the
first *row*, not the first batch; % time in fetch vs parse vs normalize vs validate vs write; and
redelivery rate plus DLQ depth once a queue exists.

---

## Next

In rough dependency order. Each is a phase, not a sprint.

1. **Re-benchmark properly on V8.** The tables above are single runs taken to confirm the port
   works, not careful measurements with repeats. The rankings held; the numbers deserve better.
2. **`SourceReader` S3 adapter.** Ranged reads plus checkpoint/resume. The port already takes a
   range; nothing persists a cursor yet.
3. **`JobIngress` port and one queue adapter.** Heartbeat, retry, DLQ.
4. **JSONL parser**, behind the same interface as CSV and XML.
5. **Kafka adapter.** Pause/resume, offset commit on completion.
6. **SSE frontend** as an `EventPublisher` subscriber — not wired into the pipeline, just another
   subscriber. `fixtures/src/serve.ts` is the `node:http` bridge to reuse.
7. **Workers**, if and only if profiling says the main thread is saturated.

---

## References

- Standard Schema — https://standardschema.dev
- Validator benchmarks — https://www.pkgpulse.com/guides/zod-v4-vs-arktype-vs-typebox-vs-valibot-2026
- CSV parser benchmarks (5M-row memory limits) — https://github.com/dev-ahmadbilal/csv-parser-benchmarks
- Google Merchant Center product spec — https://support.google.com/merchants/answer/7052112
- saxes — https://github.com/lddubeau/saxes
- sax-wasm — https://www.npmjs.com/package/sax-wasm
- Mockaroo, prior art for the fixture DSL — https://www.mockaroo.com/docs
