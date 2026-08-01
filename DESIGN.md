# Design — bulk feed ingestion

*A penstock is the pressurised pipe that carries water from a reservoir into a turbine. It
controls the flow rate so the machine downstream isn't destroyed by the head of water above it.
That is this project.*

**Purpose: bulk-import large volumes of product data from feed files.** Not a demo — a worker
that runs continuously, pulls feeds from object storage, and grinds them into a normalised store.

**Runs on Node 26, from TypeScript source.** Node strips the types, so there is no build step.
Every source and I/O call sits behind a port: `@gristmill/core` ships no `node:` import at all —
only its colocated tests have one.

Layout and commands are in [README.md](README.md). This file is why, what was measured, and what
is next. Where a measurement contradicted a recommendation, both are kept — the reversals are the
useful part.

---

## Hard constraints

1. **Input exceeds RAM.** A 40 GB CSV must process in bounded memory. Memory is a function of
   batch size, not file size. Everything else follows from this.
2. **Constant-ish memory.** RSS over a big run should be a horizontal line. If it isn't,
   something buffers. One measured exception: `decompress` — see the roadmap's feature 3.
3. **Typed chunks.** Downstream code receives `Product[]`, not `unknown[]`. Types derive from
   the schema, never declared twice.
4. **Source- and sink-swappable.** A feed may live on S3, on disk, or behind HTTP, and land in
   SQLite, Postgres or a queue. A source costs an adapter behind `SourceReader`; a sink is a
   callback `run()` awaits. Neither costs a rewrite of the pipeline.
5. **Upstream-agnostic.** A job may arrive from HTTP, a queue, a Kafka topic, an S3 event, or
   cron. The pipeline must not know or care which.

Explicit non-goal: heroic recovery of malformed XML. Reject, count, move on.

---

## Upstream: two ports, not one

The critical split. **How a job arrives** and **where the bytes live** are independent concerns,
and conflating them is what makes ingest services impossible to re-platform.

```ts
// Only SourceReader is in core/ports.ts; the rest are design until an adapter exists.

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

// 2. Where the bytes live. `acceptsRanges` says whether a partial read is possible.
//    No `kind` on the ref: the caller already picked the adapter. The envelope
//    above carries it, because a router reading one does have to choose.
type SourceStat = { size?: number; etag?: string; acceptsRanges: boolean };

interface SourceReader {
  // For deciding whether to open at all — the cron poller diffing etags.
  stat(ref: SourceRef): Promise<SourceStat>;
  // The stat rides back with the body: those are the response headers anyway,
  // and a HEAD first would buy a second round trip and the same answer.
  open(ref: SourceRef, range?: { start: number; end?: number }):
    Promise<{ stream: ReadableStream<Uint8Array>; stat: SourceStat }>;
}

// 3. What we tell the world.
interface EventPublisher {
  emit(event: IngestEvent): Promise<void>;
}
```

Only `SourceReader` is implemented. `open()` with a range throws `RangeUnsupported` rather than
silently handing back the whole body from offset zero — that silent case is the one that
duplicates rows.

`run()` calls `open()` and nothing else. Statting first cost an HTTP HEAD per import to learn what
the GET's own headers already said, and the etag it pinned onto a read issued microseconds later
guarded a window nothing can go wrong in. The pin that matters is `ref.etag` from a previous read,
and `open` takes it directly.

### The job envelope

**Never put the payload on the queue. Put the pointer.** Kafka's default max message size is
~1 MB; a feed is gigabytes. The message describes work; object storage holds the bytes.

```ts
type IngestJob = {
  v: 1;                                    // versioned — envelopes outlive code
  jobId: string;                           // idempotency key
  source: { kind: "s3" | "file" | "http"; uri: string; etag?: string };
  format: "csv" | "xml" | "json" | "jsonl";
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

### Backpressure upstream

Extend backpressure to job intake too: a fixed-size worker pool, prefetch limited to pool
capacity. `Promise.all` over jobs is the same bug as `.text()` over a file, one level up.

### Outbound events

Emit `ingest.started` / `progress` / `completed` / `failed` to the same bus. Costs nothing, makes
the service composable, and an SSE frontend becomes another subscriber rather than a special case
wired into the pipeline.

---

## Ports and adapters

| Port | Adapter | Built? |
|---|---|---|
| `SourceReader` (http) | global `fetch` — undici's queue is bounded, so this is 74 lines | yes |
| `SourceReader` (file) | `Readable.toWeb(createReadStream(p))`, and ranges come free | yes |
| `SourceReader` (s3) | `@aws-sdk/client-s3` + `Range` header | no |
| `JobIngress` (kafka) | `kafkajs` or `confluent-kafka-javascript` | no |
| `JobIngress` (queue) | `ioredis` / BullMQ | no |
| `Store.upsertBatch` | `node:sqlite`, or `better-sqlite3` | example only |
| `Server.serve` | `node:http`, bridged to `Request`/`Response` by `fixtures/src/serve.ts` | fixtures only |
| `WorkerPool` | `node:worker_threads` | no |
| `Hasher` | `node:crypto`, or a 53-bit non-crypto hash where a collision costs a missed update | example only |

Everything crossing a port boundary is a **Web Stream**, so the seam is free.

Both built adapters live in `@gristmill/sources`, because the split that matters is dependency
weight, not adapter count: neither has one, and `fetch` and `node:fs` are both already there. S3
gets its own package when it lands — nobody should install the AWS SDK to read a file.

Two notes that actually bite:

- **The S3 adapter is the one with real work in it.** `@aws-sdk/client-s3` needs a `Range` header
  per read and its own multipart handling. Budget more code than the port's shape suggests.
- **Kafka client choice is an install-time decision, not a preference.** `kafkajs` is pure JS and
  installs anywhere; `confluent-kafka-javascript` wraps librdkafka natively, which is faster but
  drags in a prebuilt binary per platform and a compiler when there isn't one. Default to
  `kafkajs`, and pay the native binding only once throughput actually demands it.

---

## Pipeline

```
JobIngress -> lease -> SourceReader.open(ref, range?)
  -> chunk      (chunkBytes, default 64 KiB — counted here, so wire bytes)
  -> decompress (gzip by its magic bytes; deflate only if named)
  -> parse      (incremental CSV / XML)    ->  raw rows
  -> batch   (1000 rows)
  -> normalize                          ->  plain objects
  -> validate (per batch)               ->  Product[] + Issue[]
  -> sink (one txn)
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

## Parsing: all four parsers ended up hand-written

Only streaming parsers were considered. PapaParse and csv-simple-parser are the fast ones people
reach for, both need the whole document in memory, and that fails constraint 1 before throughput
is worth measuring. `fast-xml-parser` is out for the same reason — and it coerces `<id>0071</id>`
to the number `71`, silently repairs malformed nesting, and throws on an element named
`__proto__`, which is legal XML the fixture suite tests for.

`pnpm bench:parsers` runs the candidates over generated feeds in 64 KB chunks, which is what an
HTTP body actually delivers. It takes formats — `pnpm bench:parsers json` builds only that feed
and runs only that table:

```
CSV — 200,000 rows, 53 MB          XML — 200,000 rows, 97 MB
parser            rows/s   vs      parser                  rows/s   vs     usable
uDSV              1,578k  0.51x    saxes, tags only          260k  0.80x   —
ours                803k  1.00x    saxophone, tags only      209k  0.99x   no
csv-parse           136k  5.92x    ours                      207k  1.00x   ships
                                   htmlparser2, tags only    203k  1.02x   no
                                   sax-wasm, tags only       110k  1.89x   yes
```

The `tags only` rows build no rows — they count tag events and throw the document away, so each
is that library's ceiling rather than a candidate. Ours is the only XML entry that materialises a
node per row, and it lands *among* those ceilings rather than behind them: saxophone and
htmlparser2 sit within 3% either side, which is a tie rather than a win, and only `saxes` is
clearly ahead. Both of the two it ties with are unusable for the reasons below, so the tie costs
nothing — but the earlier claim that it cleared every ceiling but one did not survive a re-run.

**`csv-parse` is 5.9x slower than 70 lines of hand-written scanning.** The memory argument that
originally justified it does not separate them — both stream, both stay flat — so the constraint
that ruled out PapaParse never distinguished these two at all.

**uDSV is 2x faster still and was rejected on correctness.** Given a three-column header and a
short row it merges that row with the next instead of padding: `1,ok` followed by `2,ok,9.99`
comes back as one record with `title: "ok\n2"`. Ragged rows are routine in affiliate feeds, and
fusing two products into one is worse than any throughput number is good.

**The two libraries ours ties with both fail on semantics.** `saxophone` does not decode
entities — `Steel &amp; Oak` and `caf&#233;` arrive raw, attributes come back as an unparsed
string, and malformed input neither errors nor finishes: the run hangs. `htmlparser2` applies HTML
error recovery even in `xmlMode`, so `<item><title>dangling<item>` invents the missing close tags
rather than failing, yielding plausible rows with silently wrong nesting. Worse than an error.

### JSON: split the document, never parse it

```
JSON — 200,000 rows, 81 MB. Its own run: `ours` on CSV measured 713k in the
same one, so the cross-format ratio holds and the table above does not.

parser                      rows/s   vs      note
JSON.parse whole doc         747k   0.60x    buffers the document; not a candidate
ours                         450k   1.00x    ships
stream-json                   30k  15.09x    streams correctly, 15x slower
```

`jsonRows` tracks two things and nothing else: whether it is inside a string, and how deep the
nesting is. That is enough to find where each element of the row array begins and ends, and
`JSON.parse` turns the span into a value. Escapes cannot fool it — `[` is six characters and
only a raw `[` counts.

**The baseline is the argument.** `JSON.parse` over the whole document in memory is the ceiling
any JSON parser is bidding against, it is written in C++, and it fails constraint 1 by definition.
Splitting reaches 60% of it while streaming, so a hand-written value parser is playing for at most
1.66x against V8 — and would have to reimplement numbers, escapes and surrogate pairs to collect
it. Splitting is the part JavaScript can win; parsing is not.

**`stream-json` is 15x slower**, and the reason is structural rather than fixable: it emits a
token per key, per value and per punctuation mark, then reassembles objects from them. It streams
correctly and its API is fine. It is paying to tokenise a document we only need cut into pieces.

**The array has to be named.** `jsonRows` takes `path`, the root-level key holding the rows, and
refuses to guess when a document is an object. The guess was built first and measured failing:
given `{"errors":[],"products":[…]}` a first-array default imports zero rows and reports success.
Both decoys — an empty `errors`, a `warnings` array of strings — are ordinary API-wrapper shapes.
A document that *is* an array needs no path, because there is nothing to name. Same rule as
`encoding`: stated, never sniffed.

**A bad element skips, a truncated one is fatal**, and the split is structural rather than
a preference. `{"id":"1",}` is brace-balanced, so `JSON.parse` rejects it while the scanner stays
correctly positioned and the next element still parses. An element that never closes leaves the
nesting count wrong, and JSON has no landmark to resync to — a newline means nothing. So an array
that never closes fails the run, the way an unclosed XML tag does. A feed cut off mid-download
must not report a short success.

Rows come out of `JSON.parse`, so `__proto__` needs no defence here: parsing *defines* the key
rather than assigning it, and the prototype is untouched. Spreading a row downstream is what would
reach the setter. XML needed a null prototype because it builds nodes by assignment.

**The fixture generator has four tiers of damage, because the parsers have four behaviours.**
`bad` values parse and fail validation. `messy` rows are legal but hostile and must still read
*correctly*. `malformed` rows the parser skips and carries on from. `broken` rows it must die on.
One knob for all of it was the wrong shape: `{"id":"1",}` was labelled the fatal-parse path and is
in fact the skip path, so a test asking for damage the parser must survive could not avoid drawing
damage it must not. Two consequences fall straight out of the parsers rather than being chosen.
`malformed` is refused for `format=xml`, which has no skip path to exercise — everything XML can
survive is legal, so that whole tier is `messy` there: CDATA, character and entity references,
comments, processing instructions, self-closing empties, indentation, reordered children, none of
which the fixture feed emitted before. And `broken` is not fatal for CSV, because `csvRows` never
throws; there the contract is lost rows and reported skips.

Each tier draws from a menu keyed on the row index, so no two damaged rows are alike and a byte
range still reproduces. That is also why the tiers cannot be asserted with literals any more:
`bad` prices are checked by the property that no digit survives, not by equalling `"n/a"`.

### JSONL: already cut into pieces, and nothing left to win

```
JSONL — 200,000 rows, 81 MB. Same run: `ours` on JSON measured 447k, so the
1.5x is a like-for-like ratio and not two machines.

parser                         rows/s   vs      note
ours                            667k   1.00x    ships
split + JSON.parse, buffered    648k   1.03x    buffers the document; not a candidate
```

**Streaming this format is free, which is the whole result.** `jsonRows` reaches 60% of
`JSON.parse` over the buffered document; `jsonlRows` *is* its own baseline — buffering the file and
splitting it in memory measures the same 3% either way. There is no envelope to walk and no nesting
to track, so both arms do the identical work: find a newline, hand the span to `JSON.parse`. Being
1.5x faster than `jsonRows` on the same rows is that difference, not a better parser.

No library entry in the table. `stream-json` ships a JSONL parser, and it is the same tokeniser the
JSON table prices at 25x slower; nothing else streams newline-delimited JSON without buffering it.
When the split is `indexOf("\n")` there is nothing for a dependency to do.

**A raw newline can only be a separator**, so `split("\n")` is safe rather than lucky. RFC 8259
forbids unescaped control characters inside strings, so a literal newline between two quotes is a
syntax error and `JSON.stringify` has no way to emit one — the byte that ends a record cannot
appear inside one. That is the property the whole parser rests on, and the test asserts both halves
of it rather than trusting the paragraph.

**And a truncated download is undetectable here. That is accepted, not overlooked.** JSONL has no
envelope, so every prefix ending at a line boundary is itself a valid document: a feed cut
mid-line calls `onSkip` and one cut on a newline is an ordinary short success. Requiring a trailing
newline would not fix it — it rejects the feeds that legitimately omit one, and still reads a cut
that lands on a boundary as complete. So the rule is deliberately the weaker one: a file that does
not end in a newline still ends in a row.

This is worth stating precisely, because "JSONL is the weak one" overstates it. **CSV has the same
hole and answers worse:** a truncated CSV row is padded to the header and emitted as a row, with no
`onSkip` at all. XML and JSON detect truncation only because each has a closing token to miss. The
check that covers all four lives above the parser — bytes read against `SourceStat.size`, both of
which `RunReport` has carried since the source stat landed. `run()` compares them and throws
`TruncatedRead`, because no parser can do it for them. A source that states no size gets no check,
and `httpSource` now states none for a `content-encoding` body: `fetch` decodes those, so its
length counts bytes nobody receives.

### The first conclusion was that XML keeps its dependency. That was wrong.

The argument was that CSV's grammar is delimiters and quotes while XML needs entities, CDATA,
attributes, comments, PIs and strictness. What that missed is that the cost which mattered was
never in the grammar — it was one allocation per element and one string per text fragment, and
throughput barely shows it, because garbage that dies immediately is cheap to collect. It showed
up as peak RSS climbing with feed length while the live heap stayed flat.

So XML is ours too, on the same strategy as CSV: jump to the next `<` with `indexOf`, slice
between, and walk character by character only inside a tag. `@gristmill/parsers` has no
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
| `jsonRows` | `Record<string, unknown>` — one element of the row array, types as the feed sent them |
| `jsonlRows` | `JsonRow`, the same type — one line is one element, so there is no second shape |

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
  200,000   132.3 MB @ 252,654/s     131.5 MB @ 150,219/s     0 MB    12.3 MB
  600,000   129.3 MB @ 224,996/s     129.5 MB @ 149,033/s     0 MB    12.3 MB
1,200,000   134.4 MB @ 265,339/s     129.9 MB @ 148,339/s     0 MB    12.3 MB

XML          full speed              throttled to 40 MB/s   unread   retained
  200,000   176.4 MB @ 151,279/s       149 MB @  82,305/s     0 MB    12.4 MB
  600,000   181.1 MB @ 124,109/s     157.4 MB @  81,982/s     0 MB    12.4 MB
1,200,000   177.4 MB @ 146,222/s     156.4 MB @  81,771/s     0 MB    12.4 MB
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
went back to the allocator, which returns pages to the OS only on a lazy scavenger, and above
roughly 40 MB/s of ingest the allocation rate outran the decommit rate.

Worth knowing because **every GC knob was the wrong fix and all of them measured as noise** — heap
sizing in both directions, disabling concurrent collection, forcing a collection every 100k rows,
all inside the ±15% band. Micro-optimising the parser did not work either. The only lever that ever
moved the symptom was capping the read rate. The fix was to stop producing the garbage, which is
what the hand-written XML tokeniser did.

(Those numbers predate the move to Node and the knobs were engine-specific; the conclusion is not.
Allocating a node per element is what cost the memory, on any engine.)

### Bounded memory needs a source that can be slowed down

Everything above holds while the sink is fast. Put a real writer behind it — SQLite, one
transaction per batch, `examples/basic/src/sqlite.ts` — and the flat line survives only because a
consumer can slow the response down. Read demand has to reach the socket; where it doesn't, bytes
pile up ahead of a slow sink and peak RSS scales with feed length again, however the reader is
written. That is the property Node was picked for and the reason this project moved here from the
runtime it was written on — `git log` has the comparison. The finding that outlived it: a
`SourceReader` cannot fix bytes arriving faster than anyone asked for them.

**And with that backpressure in place, the second adapter had no reason to exist.**
`@gristmill/adapter-node` was 185 lines over `node:http` that paused the `Readable` when
`desiredSize` went non-positive, with hand-rolled redirects, a headers-only timeout, and gzip
inflated on the far side of the pause. It was deleted, because plain `fetch` already holds the
line. `bench:memory` sweeps 50 / 100 / 200 MB; this run extended it to 800 MB and added a
compressed feed, because a plateau is only worth believing if you push past where it should have
broken:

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
inverted the same way on a second engine, so this is not an engine artefact. Zod v4 trails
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
- `TextDecoder` with `{ stream: true }`, and `decode()` once at the end for a truncated tail —
  naive per-chunk decode corrupts multi-byte characters split across boundaries. A silent data
  bug, not just a perf one. The decoder lives in each parser rather than in the pipeline: it is
  the one transform that turns bytes into text, so hoisting it would change every parser's input
  type to buy one deduplicated line.
- **Encoding is stated, never sniffed.** `encoding` on `CsvOptions`, `XmlOptions`, `JsonOptions`
  and `JsonlOptions` takes any TextDecoder label. A windows-1252 feed read as UTF-8 does not fail —
  it corrupts every accented title and says nothing — and a transcoded feed's own
  `<?xml encoding=?>` is the thing most likely to be lying. The label is a plain `string` because the WHATWG registry aliases everything
  (`latin1`, `iso-8859-1`, `l1` and `cp1252` are all valid); an unknown one throws `RangeError`
  from the parser call, before a byte is read.
- **`fatal: true` on the decoder was declined, and it is the one silence left.** A *mis*-stated
  label still corrupts quietly — `latin-1` bytes read as UTF-8 give `caf�` and no error. The
  fix exists and is one option, but it kills a 40 GB import over a single junk byte, which real
  feeds contain. Add it when a caller wants that trade, not before.
- **No parser handles a BOM.** `TextDecoder` strips one for the encoding it was given, chunk
  boundaries included. `csv.ts` carried a hand-rolled U+FEFF check for this; deleting it changed
  no test, because the only thing it ever caught was a second BOM.
- Chunk size 64 KB–1 MB, capped by `chunkBytes` rather than by whatever the source hands over.
- SQLite: WAL, `synchronous = NORMAL`, prepared statements, one txn per 1–5k rows.
- Progress events throttled to ~10/sec. Per-row events drown subscribers and dominate the profile.
- Feed-level concurrency: a semaphore sized to write throughput, not CPU count.
- Row hash for idempotency — unchanged rows skip the write entirely, which on delta feeds is most
  of them.

## Code rules

Each one checked against the compiler or a stopwatch, not taste.

- **`for await (const row of stream)`, never a hand-rolled `getReader()` loop.** Same speed — the
  awaited read per row dominates either way, and a 2M-row scratch benchmark put the two inside 1%
  — and a throw out of the body cancels the stream for you, which is the `reader.cancel()` the
  manual form has to remember in a `catch`. `Array.fromAsync` where the whole stream is meant to
  fit in memory, which outside tests it never is.
  Two exceptions, both here: a reader driven from inside another stream's `pull` (`pipeline.ts`,
  `bench/memory.ts` — control is inverted, there is no loop to write), and one that peeks two
  bytes and hands the live reader on to the next stream (`decompress.ts`).
- **`for (;;)` stays where the exit condition is computed mid-body** — every byte scanner in
  `parsers/`. A `while` there recomputes the `indexOf` it just did.
- **No type on an uninitialised `let` that admits `undefined`.** `let rep;` infers exactly what
  `let rep: string | undefined` said: the type evolves from the assignments, and a wrong member
  still errors. Write the annotation only where it does work inference cannot —
  - it *excludes* `undefined` (`let rows: Out[];`), which is what turns on the used-before-assigned
    check, or
  - it is *wider* than what is assigned (`let value: unknown;` in the parsers), where dropping it
    buys `any`, or
  - a closure reads the variable, which is where an evolving type gives up outright: `let carry =
    null` inside a `pull` is `TS7034 implicitly has type 'any'`.

## What to measure

Print at the end of every job: rows/sec and MB/sec; peak RSS (must stay flat across 1 GB / 10 GB /
40 GB input); time-to-first-row, which is the streaming health check and must be taken at the
first *row*, not the first batch; % time in fetch vs parse vs normalize vs validate vs write; and
redelivery rate plus DLQ depth once a queue exists.

---

## Next

In rough dependency order. Each is a phase, not a sprint.

1. **Re-benchmark properly, with repeats.** The tables above are single runs taken to confirm the
   pipeline works, not careful measurements. The rankings held; the numbers deserve better.
2. **`SourceReader` S3 adapter.** `GetObject` is the whole of what `run()` asks for. The port
   already takes a range, and still nothing calls it with one.
3. **`JobIngress` port and one queue adapter.** Heartbeat, retry, DLQ.
4. ~~**JSONL parser**~~ — built. `jsonlRows` is 30 lines that share nothing with `jsonRows`, and
   still no feed sends one; the roadmap's feature 9 says why it was built anyway.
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
