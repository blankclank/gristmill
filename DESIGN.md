# Design — bulk feed ingestion

*A penstock is the pressurised pipe that carries water from a reservoir into a turbine. It
controls the flow rate so the machine downstream isn't destroyed by the head of water above it.
That is this project.*

*Why things are the way they are. Package layout lives in [README.md](README.md); what gets
built next lives in [PLAN.md](PLAN.md).*

**Purpose: bulk-import large volumes of product data from feed files.** Not a demo — a worker
that runs continuously, pulls feeds from object storage, and grinds them into a normalised store.

**Written in Bun.** Every Bun-specific API sits behind a port, so the core runs on Node with a
different adapter set. No `Bun.*` call appears outside `src/adapters/bun/`.

---

## Hard constraints

1. **Input exceeds RAM.** A 40 GB CSV must process in bounded memory. Memory is a function of
   batch size, not file size. Everything else follows from this.
2. **Constant-ish memory.** RSS over a big run should be a horizontal line. If it isn't,
   something buffers.
3. **Typed chunks.** Downstream code receives `Product[]`, not `unknown[]`. Types derive from
   the schema, never declared twice.
4. **Runtime-swappable.** Bun today, Node tomorrow, without touching pipeline logic.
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
Range requests, and Bun's `S3File` exposes it directly as `.slice(start, end)`. Local files get
it via `Bun.file(p).slice()`. HTTP sources may not support Range; the adapter declares its
capability and the pipeline degrades to restart-from-zero.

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

| Port | Bun adapter | Node adapter |
|---|---|---|
| `SourceReader` (s3) | `Bun.s3` / `S3Client` — zero-dep, streams, multipart, `.slice()` | `@aws-sdk/client-s3` + `Range` header |
| `SourceReader` (file) | `Bun.file(p).stream()` | `Readable.toWeb(createReadStream(p))` |
| `JobIngress` (kafka) | `kafkajs` (pure JS, runs on both) | `kafkajs` or `confluent-kafka-javascript` |
| `JobIngress` (queue) | `bun:redis` / BullMQ | `ioredis` / BullMQ |
| `Store.upsertBatch` | `bun:sqlite` | `node:sqlite` / `better-sqlite3` |
| `Server.serve` | `Bun.serve` | `node:http` (or Hono on both) |
| `WorkerPool` | `Worker` (web) | `node:worker_threads` |
| `Hasher` | `Bun.hash` | `crypto` / `xxhash-wasm` |

Everything crossing a port boundary is a **Web Stream**. Both runtimes speak it natively, so
the seam is free.

Two notes that actually bite:

- **Bun's S3 client is the standout here.** `s3.file(key).stream()` gives a `ReadableStream`
  with no dependency, automatic multipart, and works against R2, MinIO, and anything
  S3-compatible. The `SourceReader` port maps onto it almost exactly. On Node this becomes an
  AWS SDK adapter — noticeably more code for the same shape.
- **Kafka client choice is a port-boundary decision, not a preference.** `kafkajs` is pure
  JavaScript and runs on both runtimes. `confluent-kafka-javascript` wraps librdkafka via
  native bindings — and native node-gyp addons remain the known soft spot in Bun's ~98% npm
  compatibility. Default to `kafkajs`; if throughput demands librdkafka later, that adapter is
  Node-only and the app config must reflect it.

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

#### Measured on Bun — CSV is hand-written, XML stayed on saxes

`bun run bench:parsers` (`packages/bench`) runs the candidates over generated feeds in 64 KB
chunks, which is what an HTTP body actually delivers. Only streaming parsers are in it:
PapaParse and csv-simple-parser are the fast ones people reach for, both need the whole
document in memory, and that fails the hard constraint before throughput is worth measuring.

```
CSV — 200,000 rows, 53 MB       XML — 200,000 rows, 97 MB
parser              rows/s      parser                  rows/s   usable
uDSV                2,132k      saxophone, tags only      327k   no
ours                1,137k      htmlparser2, tags only    226k   no
csv-parse             144k      saxes, tags only          188k   —
                                sax-wasm, tags only       163k   yes
                                ours = saxes + nodes      146k   ships
```

The `tags only` rows build no rows, so they measure each parser's ceiling rather
than a candidate — `saxes, tags only` is the ceiling of what ships. `ours` is
saxes plus the row objects, and the gap between those two is what materialising
an `XmlNode` costs.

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

**The two parsers that beat `saxes` both fail on semantics**, which is why it stays despite
being third of four on speed:

- `saxophone` (1.74x) does not decode entities — `Steel &amp; Oak` and `caf&#233;` arrive raw,
  and the fixture emits both. Attributes come back as an unparsed string, and malformed input
  neither errors nor finishes: the run hangs.
- `htmlparser2` (1.2x) applies HTML error recovery even in `xmlMode`. Given
  `<item><title>dangling<item>` it invents the missing close tags rather than failing, so a
  corrupt feed yields plausible rows with silently wrong nesting. Worse than an error.

So XML keeps its dependency where CSV did not. Writing one by hand is the wrong bet for the
opposite reason to CSV: the CSV grammar is delimiters and quotes, while XML needs entities,
CDATA, attributes, comments, PIs and strictness — and two of the three alternatives measured
here already failed that bar.

What was worth doing was the layer above the parser. `xmlRows` allocated per element: a frame
object, an `Object.entries` array for elements with no attributes, an `Object.keys().length`
array used only to test emptiness, and a `slice` per tag name. Pooling the frames, building
nodes lazily, memoising names and testing emptiness with `node === null` moved it from 131k to
146k rows/s, and cut peak RSS by roughly a third — 286/515/796 MB to 222/419/526 MB at
200k/600k/1.2M rows.

Treat the memory figures as directional. Peak RSS on this workload spans ±15% across identical
runs — one arm measured five times ran 638 to 813 MB — so anything under about 20% needs
repeats before it means anything. Two earlier rounds of this investigation reported differences
well inside that band, and separately measured a harness that buffered the whole feed into a
`Uint8Array` before parsing, which put the input array itself in every number. `bun run
bench:memory` exists so the claim is checkable: it streams, runs one process per measurement,
and forces a collection at the end.

### Bounded memory has a knee in it

`bench:memory` reports two speeds because the honest answer needs both:

```
XML          full speed             throttled to 40 MB/s   unread   retained
  200,000   222.4 MB @ 145,871/s    113.5 MB @ 82,257/s    0.5 MB    1.2 MB
1,200,000   525.5 MB @ 149,170/s    115.6 MB @ 81,767/s    0.5 MB    1.2 MB
```

Nothing accumulates: a forced collection at the end of a run leaves about a megabyte alive
whatever the feed size, and the bytes fetched but not yet parsed never pass 0.5 MB, so
backpressure holds. Below the knee peak RSS is flat across a 6x feed length. Above it,
JavaScriptCore grows the heap because building one row object plus its strings per row outruns
the collector — CSV stays flat at full speed while pushing *more* bytes/sec, so this is
allocations per row, not throughput or transport.

Micro-optimising past this did not work. Batching rows out 1000 at a time (removing a promise
and a result object per row) and skipping the text concatenation and `trim()` both measured
inside the noise, separately and together. The levers that remain are emitting fewer objects
per row, or capping the read rate.

Effect on the example, 1M rows: total 3550ms → 2071ms, 282k → 483k rows/s, peak RSS 454 MB →
310 MB. Coercion is now the largest stage at 58%.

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
every published number above is from Node/V8. Bun runs JavaScriptCore. `bun run bench:validators`
(`packages/bench`) runs all four against real generated feed rows, 1-in-1000 invalid:

```
200,000 rows, 5 runs, best of. Bun 1.3.14 (JavaScriptCore)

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
directly. `bun run bench:coerce`, same rows as above, all four ending at the same `Product`
and accepting the same 199,800.

Two variables move here, not one, so it is a 2x2 — where coercion runs, and how strong a
validator checks the result. Reading the ranking alone gets this backwards:

```
200,000 rows, 5 runs, best of. Bun 1.3.14 (JavaScriptCore)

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