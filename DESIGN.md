# Design — bulk feed ingestion

*A penstock is the pressurised pipe that carries water from a reservoir into a turbine. It
controls the flow rate so the machine downstream isn't destroyed by the head of water above it.
That is this project.*

**Purpose: bulk-import large volumes of product data from feed files.** Not a demo — a library a
long-running worker can be built on, that reads a feed off HTTP or disk and grinds it into a
normalised store. It imports the feed; it is not the worker. *Where the library stops* draws that
line and says why it moved.

**Runs on Node 26, from TypeScript source.** Node strips the types, so there is no build step in
this repo. There is one to leave it: type stripping is refused under a consumer's `node_modules`
unconditionally, so the package emits `dist/` through tsdown and a `publishConfig` points `exports`
at it. Development never touches either. It ships as one package with five subpaths rather than five
packages — they were always released together, and a consumer taking the pipeline and one parser
should install one thing.
Every source and I/O call sits behind a port, and the package shipped no `node:` import at
all until one measurement bought the exception: `node:zlib`, in `decompress.ts`, because on Node 24
the web `DecompressionStream` cost 4x the memory ceiling on a gzipped feed. Node 26 has since fixed
that, and the import stayed — *Bounded memory needs a source that can be slowed down* has the sweep
that bought it and the re-measurement that undid it.

Layout and commands are in [README.md](README.md). This file is why, what was measured, and what
is next. Where a measurement contradicted a recommendation, both are kept — the reversals are the
useful part.

---

## Hard constraints

1. **Input exceeds RAM.** A 40 GB CSV must process in bounded memory. Memory is a function of
   batch size, not file size. Everything else follows from this, gzipped feeds included — which
   cost this package its only `node:` import to keep true. See *Bounded memory*.
2. **Constant-ish memory.** RSS over a big run should be a horizontal line. If it isn't,
   something buffers — or allocates faster than it is collected, which looks identical until a
   memory limit tells them apart.
3. **Typed chunks.** Downstream code receives `Product[]`, not `unknown[]`. Types derive from
   the schema, never declared twice.
4. **Source- and sink-swappable.** A feed may live on disk or behind HTTP — object storage
   included, since a presigned URL is just HTTP — and land in SQLite, Postgres or a queue. A
   source costs an adapter behind `SourceReader`; a sink is a callback `run()` awaits. Neither
   costs a rewrite of the pipeline.
5. **Upstream-agnostic.** Work may arrive from HTTP, a queue, a Kafka topic, an S3 event, or cron.
   The pipeline must not know or care which — and must not ship an opinion about it either.

Explicit non-goal: heroic recovery of malformed XML. Reject, count, move on.

---

## Where the library stops

**gristmill imports a feed. It does not run a service.** `run()` takes a resolved plan — a
`SourceReader`, a `SourceRef`, a `parse`, a `sink` — and grinds one feed with it. Everything above
that line belongs to whoever calls it: how a job arrives, what its envelope looks like, how a lease
is held, which store a tenant maps to, what happens on the third attempt.

That boundary has moved, and the move is the useful part. An earlier version of this file specified
a `JobIngress` port with a `Lease`, an `IngestJob` envelope, an ingress-adapter table, and a tier of
roadmap features to implement them against Redis, Kafka and SSE. All of it is gone, for two reasons:

- **A feed-ingest library that ships a queue consumer has decided the shape of its consumer's
  service.** Any real caller already has a queue, a job table and a retry policy, and none of them
  look like the ones specified here.
- **None of it was ever built.** The rule this project states three times is *no port without a
  caller*; those were ports whose caller was an application nobody had written. They read like
  progress for months while being an untested guess about someone else's architecture.

The one thing worth keeping from that material is the observation that killed it. Map a plausible
job envelope against what [`run()`](packages/gristmill/src/pipeline.ts) actually accepts and almost
nothing survives the trip: a `uri` and an `etag` become a `SourceRef`, and every other field — the
job id, the format, the tenant, the attempt count — is consumed by a registry lookup or a policy
decision *above* `run()`. There was never one pipeline reaching up to a queue. There was a grinder,
and a caller-owned resolver deciding what to feed it.

What survives is one interface — the only one in `core/ports.ts`, which otherwise holds just its
ref and stat types and the five errors it can raise:

```ts
// Where the bytes live. `acceptsRanges` says whether a partial read is possible.
// No `kind` on the ref: the caller already picked the adapter.
type SourceStat = { size?: number; etag?: string; acceptsRanges: boolean };

interface SourceReader {
  // For deciding whether to open at all — a caller's poller diffing etags.
  stat(ref: SourceRef): Promise<SourceStat>;
  // The stat rides back with the body: those are the response headers anyway,
  // and a HEAD first would buy a second round trip and the same answer.
  open(ref: SourceRef, range?: { start: number; end?: number }):
    Promise<{ stream: ReadableStream<Uint8Array>; stat: SourceStat }>;
}
```

`open()` with a range throws `RangeUnsupported` rather than silently handing back the whole body
from offset zero — that silent case is the one that duplicates rows.

`run()` calls `open()` and nothing else. Statting first cost an HTTP HEAD per import to learn what
the GET's own headers already said, and the etag it pinned onto a read issued microseconds later
guarded a window nothing can go wrong in. The pin that matters is `ref.etag` from a previous read,
and `open` takes it directly.

### The other three answers are a scheduler's, not a run's

A poller over many providers gets answers a single well-behaved feed never gives. One is an error
class, one stopped being an error, and one exists only so that it is never anonymous:

- **`Retryable`**, for 429 and 503, carrying the origin's own `Retry-After` when it named one.
  Nothing in the library retries, and that is still true — but a bare `Error` gave a scheduler no
  way to tell "ask again in a minute" from "this feed is broken", which is the whole decision.
  A failure of the attempt, so it travels the way failures do.
- **A HEAD that 405s** is not an error at all any more: `stat()` falls back to a `bytes=0-0` GET,
  whose 206 carries the same size and etag in `content-range`. An origin that ignores the range
  answers 200 and a whole body, which is cancelled unread. 501 takes the same path.
- **`NotModified`**, for a 304, which nothing in this repo provokes. `ref.etag` cannot reach it:
  that field is a *guard* — "refuse if this moved", sent as `if-match` — and a conditional read
  asks the opposite, "skip if it hasn't". A caller who wants one sets `if-none-match` through
  `httpSource({ headers })`. The class exists because that caller's 304 would otherwise arrive as
  `Error: GET <uri> -> 304`, which is the failure mode every SDK doing this gets complaints about.
  Naming it costs eight lines; the alternative is an anonymous throw.

**The poller does not use it, and that is the finding.** A conditional GET costs one request
whether or not the feed moved, and `stat()` first costs one when it hasn't and two when it has —
1.00 against 1.05 at a 5% change rate. What the second shape buys is 5% of requests; what it costs
is that "unchanged" arrives two different ways in one function. The race it closes is benign as
well: `run()` reports the etag of the read that landed, so importing a version newer than `stat()`
saw records the version imported.

So [`examples/basic/src/poller.ts`](examples/basic/src/poller.ts) gives every feed one path —
`stat()`, compare, import or don't — and which field decides is the origin's choice rather than a
setting: a validator when it served one, size when it did not. `catch` is left for `Retryable`,
which is the only one of the three that is actually a failure.

### What a caller still has to get right

Not gristmill's job, and not documented here beyond the pointer — but a feed importer meets these
whatever it is embedded in, so they are worth knowing before they bite:

- **A long job outlives a queue's liveness assumptions.** A 40 GB feed takes minutes to hours; SQS
  redelivers after 30 seconds by default and Kafka evicts a consumer that stops polling. Consuming
  and processing have to decouple, or two workers import the same feed at once.
- **At-least-once is the only delivery guarantee on offer**, so a redelivered job must be cheap.
  `run()` reads a feed whole or not at all, so a restart is a full re-import — dedupe on the job's
  identity before starting, and make the rows idempotent. Row-level idempotency is already in this
  design for change detection; delivery semantics make it mandatory rather than nice.
- **Never put the payload on the queue, put the pointer.** Kafka's default max message size is
  ~1 MB and a feed is gigabytes.

---

## One port, four callbacks

This started as a ports-and-adapters design and ended somewhere simpler, by deleting things rather
than by planning to. **`SourceReader` is the only interface `run()` takes.** Everything else it
takes is a function:

| Seam | Shape | Why not a port |
|---|---|---|
| `source` | `SourceReader` | **the one real port** — two methods, two live adapters, and a third would fit |
| `parse` | `(bytes, ctx) => ReadableStream<Raw>` | four parsers, one signature, no shared state to name |
| `normalize` | `(raw) => Draft<In>` | one function per feed shape |
| `sink` | `(batch, ctx) => void \| Promise<void>` | one function per destination |
| `logger` | `Logger` | an interface, but the caller's, and `noopLogger` is the whole of the default |

Two `SourceReader` adapters are built — [http over global `fetch`](packages/gristmill/src/sources/http.ts),
74 lines because undici's queue is already bounded, and [file over
`Readable.toWeb(createReadStream(p))`](packages/gristmill/src/sources/file.ts), where ranges come free. Both
live in `gristmill/sources`, because the split that matters is dependency weight rather than
adapter count: neither has a dependency, and `fetch` and `node:fs` are both already there. An
adapter that drags a real SDK in would get its own surface, and a dependency the other four
never pay for.

Everything crossing the `SourceReader` boundary is a **Web Stream**, so that seam is free.

**A sink is where the data becomes somebody's problem, and it is one line wide.** `run()` awaits
it, so anything the sink waits on holds the feed back — that is the whole contract, and it is what
makes the destination genuinely swappable. The two that exist prove the range: [SQLite, one
transaction per batch](examples/basic/src/lib/store.ts) and [JetStream, one ack per
row](examples/queue/src/lib/publisher.ts). A queue, an HTTP API, another file — same seam, no new
interface, and no opinion from this package about which client you use to reach it.

**The logger is the one seam a caller replaces wholesale, so library code never writes to
`console`** — every line this package emits goes through the injected `Logger`, and the only
`console` in it is the default sink inside [`createLogger`](packages/gristmill/src/logger.ts). Bare
`console` belongs to standalone scripts: the benches, which print tables rather than log records,
and the fixture server's banner.

Three interfaces were specified here and later cut, all for the same reason — no caller:

- `JobIngress` and `Lease` — the consumer's service, not the library's. See *Where the library
  stops*.
- `EventPublisher` — `started`, `completed` and `failed` are just `run()` returning or throwing,
  and `progress` is already emitted by metrics at 1/s through `logger`, which a caller can replace
  wholesale. A typed event union would be nicer to subscribe to than matching `msg === "progress"`,
  but nobody is subscribing, and five lines of caller-side adapter beat guessing the shape.
- `WorkerPool` — `validateBatch` is a synchronous pure loop, so it is the one stage worth moving to
  `node:worker_threads`. Measured, it is 5% of a run against the sink's 85%, and every batch would
  cross the thread boundary by structured clone in both directions. The main thread is waiting on
  I/O, not saturated.

---

## Pipeline

```
SourceReader.open(ref, range?)
  -> chunk      (chunkBytes, default 64 KiB — counted here, so wire bytes)
  -> decompress (gzip by its magic bytes; deflate only if named)
  -> parse      (incremental CSV / XML)    ->  raw rows
  -> batch   (1000 rows)
  -> normalize                          ->  plain objects
  -> validate (per batch)               ->  Product[] + Issue[]
  -> sink (one txn, awaited — this is what holds the read back)
  -> logger.info("progress")            (throttled to 1/s by metrics)
```

`open()` at the top and `sink` at the bottom are the whole of it. A caller decides what put a
`ref` in front of this and what happens after it returns.

`run()` returns a `Report`: rows, bytes, per-stage timings, issue counts and a bounded sample.
Fetch time is clamped so a read still in flight across a flush isn't billed to it — billing it
end to end put the flush in `fetch`, and since parse is the remainder, parse paid for the same
error twice.

Two of its maps are the caller's rather than the pipeline's. `ctx.count(name, n)` sums into
`counts` and `ctx.time(name)` returns a stop function that sums into `timings`, and `parse`,
`normalize` and `sink` all receive the same `ctx` — so the stage that *reads* a value can say what
the read cost and what it lost, which is the one thing a rejection cannot tell you: a truncated
title or a coerced-away price still validates. Caller timings stay out of `phases` because they
nest inside one. An encode timer inside a sink is a breakdown of `sink`, not a sibling of it, and
`phases.pct` is a share of the phase total — merging overlapping spans in would push it past 100%.
They overlap each other too: 50k acks awaited as a group sum to 688 seconds of a 1.4-second run,
and dividing that by the message count is how the queue example gets a mean ack and an in-flight
count out of one number. A caller timing is a total, not an elapsed.

A failed run says how far it got. The `Report` it would have returned dies with the throw, so
`ingest failed` carries the rows, the rejections and the counts it had reached, and a caller that
wants to see where an import stopped writes nothing to get it. Handing the partial report back
instead — on the error, or through a resolved promise — was built and then cut: only the log line
had a consumer, and a rejection that carries a report invites reading it as one.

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
CSV — 200,000 rows, 53 MB                  XML — 200,000 rows, 97 MB
parser        rows/s   vs ours             parser        rows/s   vs ours
uDSV          1,282k   1.84x faster        saxes           260k   1.08x faster  tags only
ours            697k        —              ours            240k        —        builds a node per row
csv-parse       135k   5.17x slower        htmlparser2     210k   1.15x slower  tags only
                                           saxophone       201k   1.19x slower  tags only
                                           sax-wasm        107k   2.25x slower  tags only
```

Every number is against ours, not against the fastest row: the fastest row is usually a ceiling
nothing can ship. The `tags only` rows count tag events and throw the document away, so each is
that library's ceiling rather than a candidate, and ours is the only XML entry that materialises a
node per row. Ours does that 8% off the best of those ceilings, and the two that used to tie with
it are now 15 and 19% behind.

Ours *at* its own ceiling is 444k rows/s — the same tokeniser with node building removed, measured
once off the bench to size the remaining work. Tokenising is 54% of the parse and materialising a
node is the other 46%, so the libraries above are being compared against the half of our work they
also do, and losing it by 1.7x.

**`csv-parse` is 5.2x slower than 70 lines of hand-written scanning.** The memory argument that
originally justified it does not separate them — both stream, both stay flat — so the constraint
that ruled out PapaParse never distinguished these two at all.

**uDSV is 1.9x faster still and was rejected on correctness.** Given a three-column header and a
short row it merges that row with the next instead of padding: `1,ok` followed by `2,ok,9.99`
comes back as one record with `title: "ok\n2"`. Ragged rows are routine in affiliate feeds, and
fusing two products into one is worse than any throughput number is good.

**The two libraries ours used to tie with both fail on semantics.** `saxophone` does not decode
entities — `Steel &amp; Oak` and `caf&#233;` arrive raw, attributes come back as an unparsed
string, and malformed input neither errors nor finishes: the run hangs. `htmlparser2` applies HTML
error recovery even in `xmlMode`, so `<item><title>dangling<item>` invents the missing close tags
rather than failing, yielding plausible rows with silently wrong nesting. Worse than an error.

### What else was measured on the parsers, and did not survive

The XML tokeniser used to scan every start tag twice: once to the `>` with the attribute-aware
quote tracking, then again from `<` to find where the name ended. Finding the name first and
skipping the second scan entirely when it ends on `>` — which `<title>` and every other bare tag
does — is 8% of the whole parse, and is the only optimisation of the four tried that paid. A quote
has to end the name as well as a space does, or `<a"b>` reaches that shortcut and the scan that
tracks quotes never sees it; that costs 1.4% back and keeps malformed input fatal.

The four that did not pay:

- **Interning tag names by depth**, so a repeated `<title>` is a `startsWith` against the last name
  at that depth instead of a fresh slice and a `Map` hash: 0%. Measured alone it was inside noise,
  and stacked on the scan change it was slower than the scan change by itself.
- **Plain `{}` nodes instead of null-prototype ones**, with `Object.hasOwn` and a `defineProperty`
  for `__proto__` to keep the semantics: 4%, which is inside this machine's run-to-run spread, in
  exchange for hand-rolling the guard the null prototype gives for free.
- **A quote-free fast path for CSV rows** — `indexOf("\n")` then `split(",")`, which is 23% faster
  than the character loop on rows that qualify. On the generated feed 4% of rows qualify: a title
  with a comma in it quotes the field, and affiliate feeds are made of those. Dead code by
  construction.
- **Reusing one `fields` array across CSV rows** instead of allocating per row: 0%. A short-lived
  array is what the young generation is for.

### JSON: split the document, never parse it

```
JSON — 200,000 rows, 81 MB. Every table on this page is from one run of
`pnpm bench:parsers`, so the cross-format ratios hold too.

parser        rows/s   vs ours
JSON.parse      714k   1.64x faster   buffers the document; not a candidate
ours            436k        —         ships
stream-json      30k  14.78x slower   streams correctly, 15x slower
```

`jsonRows` tracks two things and nothing else: whether it is inside a string, and how deep the
nesting is. That is enough to find where each element of the row array begins and ends, and
`JSON.parse` turns the span into a value. Escapes cannot fool it — `[` is six characters and
only a raw `[` counts.

**The baseline is the argument.** `JSON.parse` over the whole document in memory is the ceiling
any JSON parser is bidding against, it is written in C++, and it fails constraint 1 by definition.
Splitting reaches 61% of it while streaming, so a hand-written value parser is playing for at most
1.64x against V8 — and would have to reimplement numbers, escapes and surrogate pairs to collect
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
JSONL — 200,000 rows, 81 MB.

parser                rows/s   vs ours
split + JSON.parse      712k   1.12x faster   buffers the document; not a candidate
ours                    634k        —         ships
```

**Streaming this format is free, which is the whole result.** `jsonRows` reaches 61% of
`JSON.parse` over the buffered document; `jsonlRows` *is* its own baseline — buffering the file and
splitting it in memory lands within 15% either way. There is no envelope to walk and no nesting to
track, so both arms do the identical work: find a newline, hand the span to `JSON.parse`. Being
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
between, and walk character by character only inside a tag. `gristmill/parsers` has no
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

Everything above holds while the sink is fast. Put a real writer behind it and the flat line
survives only because a consumer can slow the response down. Read demand has to reach the socket;
where it doesn't, bytes pile up ahead of a slow sink and peak RSS scales with feed length again,
however the reader is written. That is the property Node was picked for and the reason this project
moved here from the runtime it was written on — `git log` has the comparison. The finding that
outlived it: a `SourceReader` cannot fix bytes arriving faster than anyone asked for them.

**`examples/basic/src/sqlite.ts` is not the evidence for this, though it was taken for it.**
`node:sqlite`'s `DatabaseSync` is synchronous: it blocks the event loop rather than yielding it, so
no read could have happened during a batch whether or not read demand propagates. A sink that never
awaits cannot demonstrate a pipeline that waits for its sink.

The evidence is two things. `pipeline.spec.ts` asserts the property directly — an awaiting sink and
a source that counts what has been pulled out of it, with read-ahead bounded to the one chunk each
`counted` and the parse pipes hold. [`examples/queue`](examples/queue) is the caller behind it: a
JetStream publish per product, so the sink is 85% of the run, and peak RSS is 396 / 395 / 396 MB
across 50k / 200k / 800k rows. Flat across 16x with the broker setting the pace.

**Gzip was the exception, and the fix was a driver, not a dependency.** `DecompressionStream` pulls
its input whether or not anyone reads its output, so `pipeThrough` let the source run at full speed
behind a stalled sink. Its writable never signals otherwise — `writer.ready` is always resolved, so
the transform's own backpressure is not something a caller can gate on. Feeding it one chunk per
chunk demanded out is what holds the line, and `bench:decompress` is the measurement:

```
8 KB chunks                   source read      verdict
plain source (control)             2/6527      holds the source          53.5 MB feed
ours (shipping)                     10/959      holds the source          7.8 MB gzipped
pipeThrough (replaced)             959/959      drains the whole source
writer.ready-gated feed            959/959      drains the whole source
```

The denominators differ because the feeds do — the same rows are 6527 chunks on the wire and 959
gzipped. The bound is a constant, not a fraction: a stalled sink costs a fixed 140 KB of compressed
bytes whether the feed is 672 KB or 11 MB gzipped.

**What that did not fix is the more useful half of this story, because the two look alike from the
outside.** Bounded read-ahead and bounded RSS are separate properties, and the driver only bought
the first. Peak RSS on the gzip path went on rising with feed length — linearly, ~0.22 MB per MB,
which peak RSS and peak external fit independently — and none of it was a read queue: the JS heap
stayed flat at 13–15 MB while every megabyte of the growth was off-heap inflate buffers the consumer
had already dropped and a forced collection reclaimed. Unconstrained that reads as harmless. Under a
container limit with swap off it is not: a plain 1600 MB feed finished in 96 MB and a gzipped one
needed 512, OOM-killed at 384, the floor doubling with the feed. Collectable garbage is still
garbage when a cgroup reaches the limit first.

**The cause was the inflater, and one experiment said so before anything got built.** Both were run
through the identical container test: `node:zlib` finished 1.6 GB in 128 MB with external flat at
21.6 MB, `DecompressionStream` needed 512 MB and climbed to 364. So `decompressed()` is five lines
over `createGunzip()`, a gzipped feed now rides in the same 96 MB as a plain one, and this package
has its one `node:` import. The sweep, `docker run --rm -m CAP --memory-swap CAP`, smallest limit
each feed survived:

| feed | plain | gzip, `DecompressionStream` | gzip, `node:zlib` |
|---|---|---|---|
| 200 MB | — | ≤128 MB | ≤96 MB |
| 400 MB | — | 192 MB | ≤96 MB |
| 800 MB | ≤96 MB | 256 MB — 192 is OOM-killed | ≤96 MB |
| 1600 MB | ≤96 MB | 512 MB — 384 is OOM-killed | **96 MB** |

The gzip floor doubling with the feed is constraint 1 failing on the format most providers ship —
memory a function of file size rather than batch size. The middle column is what no longer exists.

**Everything above about `DecompressionStream` was measured on Node 24, and Node 26 fixed it.** Both
halves, and they were one defect: on v26.5.1 `bench:decompress` reports `pipeThrough` holding the
source at every chunk size — 16/978 against the shipping driver's 17/978, where on v24.10.0 it still
drains 978/978 — and once it stops over-reading, the buffers stop accumulating. Behind a consumer
held to 20 MB/s, a 1.5M-row feed inflating to 406 MB peaks at 74.0 MB external through `node:zlib`
and 73.9 through `DecompressionStream`; the same run on v24.10.0 is 76.5 against 134.9. The web
wrapper's writable now signals backpressure and its output is now accounted to V8, so the
measurement that bought this package its only `node:` import no longer reproduces on the runtime
`engines` requires. **Nothing here changed in response.** `decompressed()` is five lines over
`createGunzip()`, it is correct on both versions, and the argument for switching back is a portability
this project does not spend. Recorded because a claim that stopped being true is worth more than a
table quietly kept — and because the next person to price this should re-measure rather than trust
the sweep above.

**And with that backpressure in place, the second adapter had no reason to exist.**
An `adapter-node` surface would have been 185 lines over `node:http` that paused the `Readable` when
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
  and the schema is the only thing that turns that into a rejected row with a path. Its *keys*
  are still the schema's: `Draft<In>` is the schema's input with every value widened to
  `unknown`, so a misspelt field fails to compile instead of rejecting every row at runtime.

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
redelivery rate plus DLQ depth, if the caller wrapping this has a queue.

---

## Deliberately not doing

The cut ports — `JobIngress`, `EventPublisher`, a `WorkerPool`, a queue consumer — are argued in
*Where the library stops* and *One port, four callbacks*. These five are the rest, each removed from
the plan rather than deferred:

- **An S3 `SourceReader`.** `GetObject` without a `Range` is the whole of what `run()` asks for, so
  the adapter's value was always the range parameter — and ranges are still a port with no caller.
  The real work is the SDK's stream type, retry config and credential chain, which is a lot of
  budget for a wrapper around one call. **A presigned URL is HTTP, and `httpSource` reads one
  today.** Build it when something needs what a presigned URL cannot give — an IAM credential
  chain, or a range — and expect the SDK to be the job.
- **Zip sources.** One provider ships them. Zip's central directory is at the *end*, so streaming it
  is a real project, not a `pipeThrough`. Unzip in the fetcher, or accept a temp file.
- **FTP.** One provider. A sync job that lands the file in object storage is less code than an FTP
  `SourceReader`, and keeps the source list at the two that exist.
- **Lenient XML.** Malformed input fails the run, on purpose. Resuming past it — logging N issues
  and keeping the rest of the catalogue — is a policy change on live feeds, and should be an
  explicit option someone asks for, not a default.
- **Delimiter auto-detect.** Pin `delimiter` per feed. Detection guesses wrong on one file and
  silently reshapes a catalogue.

---

## Next

In rough dependency order. Each is a phase, not a sprint.

1. **Re-benchmark properly, with repeats.** The tables above are single runs taken to confirm the
   pipeline works, not careful measurements. The rankings held; the numbers deserve better.
2. ~~**Drive `DecompressionStream` by hand**~~ — done, and it was 35 lines rather than the project
   an earlier deadlocked attempt suggested. A gzipped feed now backpressures like a plain one;
   `bench:decompress` measures it and `pipeline.spec.ts` pins it.
3. ~~**The gzip path's footprint**~~ — done, and it was `node:zlib` rather than the rewrite it was
   written up as. What driving the inflater by hand did *not* fix: linear in feed length at ~0.22 MB
   per MB, OOM-killing a container the same feed uncompressed finished in 96 MB. Pricing the two
   inflaters against each other cost twenty minutes and turned it into five lines. It was worth
   reporting upstream and no longer is: Node 26 fixed the web wrapper, on both backpressure and
   external accounting, and "Bounded memory" has the re-measurement.
4. ~~**JSONL parser**~~ — built, and still with no feed that sends one. Built anyway, deliberately:
   a parser is not a port, so there is no second implementation to guess at, and being wrong costs
   30 lines.
5. ~~**Async-sink backpressure**~~ — asserted in `pipeline.spec.ts`, demonstrated by
   `examples/queue`. The sqlite example never showed it; see "Bounded memory" above.
6. ~~**`JobIngress`, a Kafka adapter, an SSE frontend**~~ — cut, not deferred. They describe the
   service a caller builds *around* this library. See "Where the library stops".
7. ~~**`EventPublisher`, a `WorkerPool`**~~ — cut. `logger` already carries throttled progress and
   the caller can replace it wholesale; validation is 5% of a run against the sink's 85%, so there
   is nothing for a worker to win. See "One port, four callbacks".

Which leaves item 1, and it changes no code and no ranking held only by a hair. That is the honest
state of the design: the feature list is closed, and so is the defect the drain was hiding.

---

## References

- Standard Schema — https://standardschema.dev
- Validator benchmarks — https://www.pkgpulse.com/guides/zod-v4-vs-arktype-vs-typebox-vs-valibot-2026
- CSV parser benchmarks (5M-row memory limits) — https://github.com/dev-ahmadbilal/csv-parser-benchmarks
- Google Merchant Center product spec — https://support.google.com/merchants/answer/7052112
- saxes — https://github.com/lddubeau/saxes
- sax-wasm — https://www.npmjs.com/package/sax-wasm
- Mockaroo, prior art for the fixture DSL — https://www.mockaroo.com/docs
