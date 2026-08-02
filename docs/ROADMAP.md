# Roadmap — what's left

Feature by feature, in the order they should land. [DESIGN.md](../DESIGN.md) is why; this is what
and when. One section per feature: what it is, why now, where it goes, and the check that says
it's done.

Ordering rule: **anything a real feed needs before anything a service needs.** Tier 1 is done, so
the pipeline reads a real feed: any transport, any encoding, gzipped or not, behind auth. Tier 2 is
done too, and it asked the other half of the question — not "can we read 40 GB" but "can we write
it somewhere slow without buffering it first." Tier 3 is gone entirely — everything that used to
sit there was cut rather than deferred, and *Deliberately not doing* has each with its reason.

Second rule, learned twice and then a third time in feature 4: **no port without a caller.** A
plausible interface built ahead of its consumer is not progress, it is an untested guess that reads
like progress.

## State at HEAD (verified, not remembered)

| Piece | State |
|---|---|
| `run()` pipeline, batching, metrics, issue reporting | done, 267 tests green — gzip unzips itself, `RunReport` carries the source stat, and a failed run logs how far it got |
| CSV + XML + JSON + JSONL parsers, no deps | done — `encoding` takes any TextDecoder label, stated not sniffed |
| `@gristmill/coerce` money/date/int/stock | done |
| `SourceReader` over `fetch` | done — `headers` for auth/User-Agent. One round trip: `open()` returns its own stat, and `example:unchanged` diffs it against the last one to skip a feed that has not moved. A 405 to a HEAD is a ranged-GET probe rather than a dead feed, a 429 is `Retryable` with the origin's own wait, and a 304 is `NotModified` for whoever sends the condition — `example:poller` is what priced all three |
| `SourceReader` over the filesystem | done — ranged, etag from `size:mtimeMs`, `example:file` runs on it |
| Fixture server + generator | done |
| Cancellation | done — `run({ signal })` cancels the body and rejects with `signal.reason`, between batches; `open()` takes no signal, so a stall before the headers still waits |
| Backpressure to an async sink | done, and asserted — [`examples/queue`](../examples/queue) is the caller that proved it. Gzip holds the line too, since feature 7 |
| Ingress, events, workers | **cut from the plan**, not pending — see *Deliberately not doing* for each |

Three corrections worth recording, because all three were believed otherwise:

- `run()` **never passes a range.** The `SourceReader` range parameter, `SourceStat.acceptsRanges`
  and `RangeUnsupported` remain a port with no caller. `fileSource` and `httpSource` both implement
  and test ranges that nothing in the pipeline asks for, and now nothing on this roadmap will.
- The encoding / `decompress` / file-source work described in an earlier session **was not in this
  tree**. No commit, no stash, no recoverable blob. All three have since been rebuilt from scratch,
  as features 1 to 3.
- **The sqlite example was never the backpressure proof it was taken for.** `node:sqlite`'s
  `DatabaseSync` is synchronous, so it blocks the event loop rather than yielding it. A sink that
  never awaits cannot show whether the pipeline keeps reading across an await. Feature 6 is where
  that got answered.

---

## Tier 1 — read the feeds that exist — **done**

Sized against 16 real affiliate providers (Awin, Bol, Rakuten, TradeTracker, Partnerize,
Skimlinks, Google Merchant). The parsers already handle every one of their XML/CSV *shapes*. Every
remaining failure was transport or decode.

### 1. File `SourceReader` — **done**

`packages/sources/src/file.ts`. `example:file` imports 250k rows off the repo's `tmp/`, and a ranged open
splices back into the whole file byte for byte.

Two things the plan did not say, both found while building it:

- **A range starting past the end has to throw.** `createReadStream` answers it with an empty
  stream, and a ranged read of zero bytes looks exactly like a feed that finished.
- **`@gristmill/adapter-file` was never created.** The split that matters is dependency weight,
  not adapter count: `fetch` and `node:fs` are both already there, so `adapter-fetch` became
  `@gristmill/sources` and holds both.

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
  the old behaviour, so both halves of the distinction are reachable.
- **The trade is `chunkBytes`.** The cap is applied to wire bytes, so `parse` receives whatever
  they inflate to — around 5x on a text feed, which DESIGN's size sweep prices at ~16 MB of RSS.
- **Gzip used to be where hard constraint 2 bent**, because `pipeThrough` read the source whether
  or not the sink was ready. Feature 7 replaced the driver; a gzipped feed now holds the same line.

### 4. HTTP source, for servers in the wild — **done**

This was planned as four things. Only one of them had a caller at the time, and the other three
waited — correctly — until [`example:poller`](../examples/basic/src/poller.ts) was written and
priced them. What that caller wanted is at the bottom of this section, and it is not quite what
the deferral predicted.

**`httpSource({ headers })`**, sent on both verbs. A range or etag passed to `open()` is
applied after them and overrides — a static `range` header winning over the offset `open()` was
handed would read the wrong bytes, and the test asserts it does not. `Headers` rather than a plain
object for exactly that: `Range` and `range` are the same header, and only one of the two spellings
would have been overridden by an object merge. That is the whole of "cannot read a feed behind a header",
in five lines.

**The other three, and what each turned out to be** — all shaped for a caller that did not exist
until the poller did. Every one is a *decision*, which is why none of them is retry logic:

- **HEAD → ranged-GET on 405.** `stat()` sends `bytes=0-0` when the HEAD is refused; the 206's
  `content-range` names the whole object, so the fallback answers exactly what the HEAD would
  have. An origin that ignores the range answers 200 and the whole feed instead, which is
  cancelled unread. 501 takes the same path — "unimplemented" and "not allowed" are the same
  problem from here.
- **304 → `NotModified`**, and *nothing in this repo provokes one*. Still not reachable from
  `ref.etag`: that field is a **guard** — *refuse if this moved*, sent as `if-match` — and a
  conditional read asks the opposite, *skip if it has not*. Two opposite conditions cannot share
  one field, so a caller who wants one sets `if-none-match` through `httpSource({ headers })`.
  The class is there so that caller's 304 is not an anonymous `Error: GET <uri> -> 304`, which is
  what every SDK doing this is complained about for. One line in `open()`, and the poller below
  deliberately does not spend it.
- **429/503 → `Retryable`**, carrying `Retry-After` in ms when the origin named one. *Nothing
  retries*, and that is still true — the class exists so a scheduler can tell "ask again at 14:05"
  from "this feed is broken", which is a decision it cannot make from a bare `Error`. Both
  spellings of the header are honoured, since RFC 9110 10.2.3 allows delta-seconds or a date.

**What the caller actually wanted was one of the three, and the arithmetic is why.** The obvious
design gives an etag-serving provider a conditional GET and everyone else a `stat()`, and it was
built that way first. Count the requests before believing it:

| | unchanged | changed | at a 5% change rate |
|---|---|---|---|
| conditional GET | 1 | 1 | **1.00** |
| `stat()` first | 1 | 2 | **1.05** |

**Five percent, paid for with a second shape of answer** — "unchanged" arriving as a return value
for one provider and as a caught `NotModified` for another, in the same function. The race that
was supposed to justify it does not: `stat()`-then-GET can import a version newer than the one it
inspected, but 4b already records the etag of the read that landed, so the state is right and the
import is merely early. So every feed takes one path — `stat()`, compare, import or don't — and
which field decides is the origin's choice: a validator when it served one, size when it did not.

That leaves the probe carrying more weight, not less: **every** poll goes through `stat()` now, so
an origin that 405s a HEAD would break every feed it serves rather than one path of two.

The fixture grew the three params that make an unhelpful origin reproducible: `headStatus=405`
(verb-conditional, so the GET still works), `etag=none`, and `retryAfter=N` on a forced status.
It also answers `if-none-match` with a 304 now, under weak comparison per RFC 9110 13.1.2 — the
opposite rule to the `if-match` it already implemented.

**What stays deferred: the retry itself.** The poller defers a rate-limited feed to the second the
origin named and moves on to the others; nothing sleeps inside the library, and no attempt is
counted. A backoff policy is the scheduler's, and this is the third feature in a row where the
library's whole job turned out to be telling two answers apart.

### 4b. `RunReport` carries the source stat — **done**

`run()` learned the etag and size from `open()`, logged them, and dropped them. A caller cannot
skip an unchanged feed without them. `RunReport` now ends with `source: SourceStat`. Two lines.

[`example:unchanged`](../examples/basic/src/unchanged.ts) is the caller that spends them, and the
proof the two lines were worth adding: three polls of the same feed, the middle one skipped before
a byte of body crosses the wire. It pins `report.source.etag` rather than the stat's, so a feed
that changes between the HEAD and the GET records the version actually imported.

### 5. JSON and JSONL parsers — **done**

`packages/parsers/src/json.ts`. `jsonRows(bytes, { path })` reads a wrapped array —
`{"total":100,"products":[…]}` — which is the shape a JSON feed actually ships. 450k rows/s and
181 MB/s. `jsonlRows` is 30 lines beside it and shares none of them. DESIGN.md has the tables; what
the plans did not say:

- **JSON is the format that had callers, and the roadmap had the wrong one.** JSONL was planned off
  a count of "3 JSON providers". Two of the three ship a wrapped array and the third is not a feed
  at all — it is a paginated API. Nothing sends newline-delimited JSON; JSONL was built anyway,
  deliberately, because a parser is not a port — it has no second implementation to guess at, and
  being wrong costs 30 lines.
- **Never parse, only split.** The scanner tracks string state and nesting depth and hands each
  element's span to `JSON.parse`. Measured at 60% of `JSON.parse` over the whole buffered
  document, so a hand-written value parser plays for 1.66x against V8's C++ one. `stream-json`,
  the library for this, is 15x slower — it tokenises what only needs cutting. JSONL is already at
  its ceiling: 667k rows/s streaming against 648k buffering the whole file, a 3% spread.
- **The `path` default was built, measured failing, and deleted.** "First array in the document"
  reads `{"errors":[],"products":[…]}` as zero rows and reports success.
- **Truncation is not a parser problem.** JSONL has no envelope, so every prefix ending at a line
  boundary is a valid document — but CSV has the identical hole and answers worse, padding a cut
  row to the header and emitting it silently. The check that covers all four is above the parser:
  bytes read against `SourceStat.size`, both already on `RunReport` since 4b. `run()` makes it and
  throws `TruncatedRead`. It does not fire for `httpSource` at all — undici rejects a short body
  with `terminated` first — but it catches `fileSource`, where a 300k-row feed appended to mid-read
  imported 600k rows and one truncated mid-read imported 78,632 of 300,000. Both were clean
  successes before.
- **Resync has to drop what it is holding.** `maxRowChars` resyncs at the next newline. The first
  version kept accumulating the abandoned line while waiting for it, so a 5 MB line reported itself
  five times on the way past.

---

## Tier 2 — write it somewhere slow — **done**

The size question was never the hard one; a flat RSS line across an 8x sweep answered it in tier 1.
The hard one is the other direction. A 40 GB feed is only survivable if the pipeline reads at the
speed of whatever consumes it, and every sink worth having — a database, a broker, an HTTP API — is
async and slower than the feed.

### 6. An async sink actually holds the source — **done**

Two pieces, and only together:

**The assertion**, in `packages/core/src/pipeline.test.ts` — no broker, no docker, runs in
`node --test` with the rest. A sink that awaits, and a source that counts what has been pulled out
of it. The property is that *bytes read do not grow while the sink is awaiting*:

- Read-ahead across a sink `await` is bounded — `counted` and each pipe in `parse` hold one chunk
  each, so it is a small constant and not zero. A broken chain drains the rest of the source during
  the sleep, which is unbounded, so the two are never close.
- The first batch costs only its share of the source. 500 rows of 2000 is a quarter of the feed,
  and a quarter of the chunks is what it reads.

**The caller**, [`examples/queue`](../examples/queue) — NATS JetStream, one message per product,
`Promise.all` over the batch. Every `js.publish()` is a server round trip, so the sink is 85% of
the run and the broker sets the pace. Measured across a 16x range:

| rows | feed | peak RSS | sink share |
|---|---|---|---|
| 50k | 10.4 MB | 396 MB | 81% |
| 200k | 42.2 MB | 395 MB | 84% |
| 800k | 170.2 MB | 396 MB | 85% |

Flat, and every published row is in the stream at all three sizes. The example's `ACK=0`
measures what the ack is worth: one flush per batch instead, 4x the throughput, and about a
tenth of the feed dropped by the stream's ingest queue at 800k. Its README has the log line.

Four things the plan did not say:

- **The sqlite example proves less than it looks like it does.** It was the reason this seemed
  already covered. `DatabaseSync` is synchronous — it blocks the loop instead of yielding it, so no
  read could have happened during it whether or not backpressure works. The example is still worth
  having for idempotent upserts; it is just not evidence for this.
- **The broker choice was not between the two candidates.** Kafka or Pub/Sub was the question;
  NATS JetStream was the answer, on the stated axis of lightest docker-compose setup. A 41 MB image
  idling at 4 MB of RSS against Kafka's ~450 MB image and ~1 GB JVM, and a 1 MB pure-JS client
  against a librdkafka binding with a prebuilt binary per platform.
- **`@google-cloud/pubsub` would have hidden the property under test.** It auto-batches in memory,
  so `publish()` can resolve before the server has seen anything. A sink that does not really wait
  cannot demonstrate a pipeline that waits for its sink.
- **`kafkajs` is dead** — last publish February 2023, and DESIGN.md used to recommend it. The
  maintained client is `@confluentinc/kafka-javascript`, a native binding, which reverses the
  install-time calculus that recommendation was making. DESIGN no longer names any broker client
  at all: picking one is the sink author's call, and the sink is one line wide. The comparison
  that settled *this example* lives in [its own README](../examples/queue/README.md).

### 7. Gzip holds the source too — **done**

The one hole in feature 6, and it predated it. `DecompressionStream` pulls its input whether or not
anyone reads its output, so `pipeThrough` let the source run at full speed behind a stalled sink.
Two consequences, both measured before the fix:

- **RSS stopped being a horizontal line**, by about +40 MB per doubling of the *compressed* size.
  Fixing the drain did not fix that, which is what sent this feature looking further. Everything in
  this bullet is `DecompressionStream`, the inflater that no longer ships — `bench:memory` today
  prints the flat line instead. Consumer held to 20 MB/s:

  | feed | plain RSS | plain ext | wire | gzip RSS | gzip ext |
  |---|---|---|---|---|---|
  | 50 MB | 144.5 MB | 50.2 MB | 7.3 MB | 148.2 MB | 33.7 MB |
  | 100 MB | 149.6 MB | 51.3 MB | 14.6 MB | 161.7 MB | 45.4 MB |
  | 200 MB | 149.9 MB | 53.6 MB | 29.2 MB | 178.0 MB | 64.3 MB |
  | 400 MB | 154.5 MB | 58.2 MB | 58.2 MB | 238.4 MB | 109.8 MB |
  | 800 MB | 167.4 MB | 70.8 MB | 115.9 MB | 310.8 MB | 200.7 MB |

  **It is linear in feed length, at ~0.22 MB per MB.** Both gzip columns fit that line
  independently — external at 0.223 MB/MB over a 21.7 MB floor, residuals inside ±2 MB across a
  16x sweep; RSS at 0.220 over 139.4, residuals ±11 because peak RSS is noisy run to run and
  external is not. A fixed cost per doubling would have shown as a flattening curve and does not.
  The three-row sweep this table replaced stopped at 200 MB, which is exactly where it still looks
  like one. No comparison against the old +40 MB figure is offered either: that sweep ran a parser
  and a sink and was indexed by compressed size, so it is a different measurement in the same units.

  **The climb is not read-ahead, and the external column is how that was settled.** The JS heap is
  flat at 13–15 MB on both paths; all of the growth is off-heap, and a forced collection takes it
  from 109 MB back to 11–27 MB on a 400 MB feed. So these are inflate buffers the consumer has
  already dropped, uncollected because external memory exerts little GC pressure — collectable, not
  retained, and not a queue. Calling `gc()` every 200 chunks barely dents the peak (109.5 → 107.2
  MB), so allocation outruns collection rather than the collector being merely lazy.

  **Under a memory limit it did not plateau — it died.** The runs above are unconstrained, where
  V8 has no reason to collect what is not in its way, so they could not tell a cosmetic peak from a
  broken constraint. In a container with swap off, `docker run --rm -m CAP --memory-swap CAP`, the
  smallest limit each feed survived:

  | feed | plain | gzip, `DecompressionStream` | gzip, `node:zlib` |
  |---|---|---|---|
  | 200 MB | — | ≤128 MB | ≤96 MB |
  | 400 MB | — | 192 MB | ≤96 MB |
  | 800 MB | ≤96 MB | 256 MB — 192 is OOM-killed | ≤96 MB |
  | 1600 MB | ≤96 MB | 512 MB — 384 is OOM-killed | **96 MB** |

  The gzip floor doubled as the feed doubled, so on that path memory was a function of file size
  and not of batch size — constraint 1, on the format most providers ship. The collectable-garbage
  diagnosis was correct and turned out not to be exculpatory: the collector does not run in time, a
  cgroup does not wait, and `exit 137` was the whole difference between the two readings.

  **The last column is the fix, and finding it cost one experiment rather than the rewrite it
  looked like.** Before building anything, both inflaters were run through the identical container
  test: `node:zlib` finished 1.6 GB in 128 MB with external memory flat at 21.6 MB while
  `DecompressionStream` needed 512 MB and climbed to 364. So the defect was never gzip, or the
  pipeline, or the driver — it is that one class. `decompressed()` is now five lines over
  `createGunzip()`, and 1.6 GB compressed rides in the same 96 MB container as 1.6 GB plain.

  What it cost: `@gristmill/core` had no `node:` import and now has exactly one. The property was
  buying portability to runtimes nothing here targets; the bug was measured. Worth reporting
  upstream — inflate output through the web streams wrapper is never accounted to V8 as external
  pressure, and `node:zlib`'s is.
- **A failed run still downloaded the rest.** With a sink that throws on the first batch, a plain
  source was cancelled after 0.7% and a gzipped one read 100% — the cancel arrived after the drain
  had already finished it. Not a leaked socket, but the bytes were paid for.

**The drain took a driver, and it took two of them.** The first fed `DecompressionStream` one input
chunk per output chunk demanded — 35 lines, correct, and the thing that exposed the footprint below.
It survives only in `bench:decompress`, which is where the alternatives were ruled out:

```
8 KB chunks                   source read      verdict
plain source (control)             2/6527      holds the source          53.5 MB feed
ours (shipping)                     10/959      holds the source          7.8 MB gzipped
pipeThrough (replaced)             959/959      drains the whole source
writer.ready-gated feed            959/959      drains the whole source
```

The two denominators differ because the two feeds do: 53.5 MB of rows is 6527 chunks on the wire
and 959 once gzipped.

Four things worth recording, because three of them cost a session each:

- **`writer.ready` is not a gate.** Node's `DecompressionStream` writable never signals
  backpressure, so a feed loop that waits on `writer.ready` drains exactly as hard as
  `pipeThrough`. Both DESIGN and this file used to say the fix was "drive it by hand", which is
  true but names the wrong half — what matters is that demand comes from the *reader*, not that
  the driver is hand-written.
- **The earlier attempt deadlocked because it fed one chunk and then blocked on output.** A chunk
  that inflates to nothing has to be followed by another, which is the `Promise.race` in
  `feedOne`. That is the whole of what "the size of that job is unmeasured" was hiding.
- **The read-ahead bound is a constant, not a fraction.** zlib holds ~64 KB of input, so a stalled
  sink costs a fixed 140 KB of compressed bytes whether the feed is 672 KB or 11 MB gzipped — zlib
  plus the two stream adapters, and it was ~82 KB through the hand-rolled driver. The test feed had
  to grow to match: the old 5 KB one fits entirely inside that buffer, so it reads as "drains"
  under every driver and proves nothing either way.
- **Bounded read-ahead did not buy a flat RSS line, and assuming it would was the expensive mistake
  here.** The docs said so for a day on the strength of the chunk-count bench, until `bench:memory`
  was re-run and then run under a limit. Two properties, two measurements: how much the source is
  pulled ahead, and how much of what came out is still resident. The driver only fixed the first.
- **Price the fix before building it.** The `node:zlib` rewrite was written up as the expensive
  option and nearly deferred again on that basis. Running both inflaters through the same container
  test first cost twenty minutes and turned a possible rewrite into five lines — and had it come
  back the other way, it would have saved the whole build. Every deferral in this feature's history
  was a guess standing in for a measurement that was cheaper than the guess.

`pipeline.test.ts` pins the fixed behaviour — *"a gzipped source holds the source too, not only a
plain one"*. Reverted to `pipeThrough` it fails with `first batch cost 165 chunks of 165`.

### 8. The caller's half of the report — **done**

`Ctx` was `count` and `log`, and only `parse` and `sink` were given one. Three things followed from
that, all of them worked around in the examples rather than in the library:

- **The stage that reads a value could not report on it.** `normalize` took `(raw)` alone, so every
  lossy read — a truncated title, a price that would not coerce, a synonym mapped to `unknown` —
  was invisible. Rejections name the field a value failed to *become*; a value that was quietly
  reduced and then validated names nothing. `normalize` now takes `(raw, ctx)`. The one trap is at
  the call site: `batch.map(normalize)` hands `map`'s index in as the second argument, so it has to
  be `batch.map((raw) => normalize(raw, ctx))`.
- **Counting was integers only.** Both publisher-backed examples had grown their own
  `performance.now()` accumulators and their own stats type to carry encode and blocked time, and
  `examples/queue` then hand-nested them under the `sink` row while printing `report.phases`.
  `ctx.time(name)` returns a stop function and the ms land in `report.timings`. Two callers already
  hand-rolling it is what made it a port rather than a guess.
- **`timings` is a second map, not more rows in `phases`.** A caller's span nests inside a phase by
  construction, and `phases.pct` is a share of the phase total — merging overlapping spans in
  pushes it past 100% and quietly corrupts numbers the READMEs publish. Separate map, ms only: no
  pct can be honest about a span that overlaps another.

And a failed run now says how far it got. The `catch` already built `metrics.report()` twice to log
`rows`; it builds it once and logs the rejections and the counts with it, so an import that dies on
batch 401 says it read 40,000 rows rather than nothing.

**Three ways of handing the partial report *back* were built or considered, and all three are
gone.** This is the same rule as `EventPublisher`, applied to work already written:

- **On the error.** `Object.assign(err, { report })` plus an exported `reportOf(err)` to read it.
  Built, tested, and cut: the only caller was its own test. The merchant example that was supposed to
  want it got a straight read instead, once the log line carried the numbers — six lines of catch,
  print and rethrow around one `throw err`.
- **`RunReport.ok`.** Added so a *filed* partial report could be told from a small feed. It only
  makes sense for the caller above, which does not exist, and whoever holds the promise never needs
  it: the run resolved or it threw.
- **An awaitable handle carrying a live `.report`.** `await handle` still throws, so the caller
  still writes the same `try/catch`, and the only thing it adds is polling mid-run — which `logger`
  already does at 1/s.

What survives is the line a human reads. When something files import runs into a table, the shape
it wants will be knowable rather than guessed.

---

## Tier 3 — there isn't one

It had four features and the heading "become a service". All four are gone: three because they
described somebody's deployment rather than this library, and the fourth because the thing it
would have added already exists under another name. *Deliberately not doing* has each with its
reason.

**The feature list is finished, and so is the last defect against it.** A gzipped feed's footprint
was a function of its length, OOM-killing a container that the same feed uncompressed finished in
96 MB — hard constraint 1, on the format most affiliate providers ship. Feature 7 fixed the drain,
that is what was underneath it, and `node:zlib` is what closed it. None of it was reachable from a
test that reads as fast as it can, or from a bench that never hits a limit.

---

## Deliberately not doing

- **S3 `SourceReader`.** Removed from the plan rather than deferred. `GetObject` without a `Range`
  is the whole of what `run()` asks for, so the adapter's value was always the range parameter —
  and ranges are still a port with no caller. The real work is the SDK's stream type, retry config
  and credential chain, which is a lot of budget for a wrapper around one call. **A presigned URL
  is HTTP, and `httpSource` reads one today**, so a bucket is already reachable without any of it.
  Build the adapter when something needs what a presigned URL cannot give — an IAM credential
  chain, or a range — and expect the SDK to be the job.
- **A `WorkerPool`.** `validateBatch` is a synchronous pure loop, so it is the one stage in the
  pipeline worth moving to `node:worker_threads`. Measured, it is **5% of a run against the sink's
  85%** — the main thread is waiting on I/O, not saturated — and every batch would cross the thread
  boundary by structured clone in both directions, 1000 objects out and 1000 back. That is very
  likely dearer than the 75 ms on offer. Build only if a profile says otherwise, and measure the
  clone before believing the win.
- **`EventPublisher`.** Cut because three of its four events are not events. `started` is the
  caller calling `run()`, `completed` is `run()` resolving with a `RunReport`, and `failed` is it
  rejecting. Only `progress` is real, and metrics already emits it at 1/s through `logger` — which
  `run()` takes as an option, so a caller replaces it wholesale and forwards `msg === "progress"`
  wherever it likes. A typed `IngestEvent` union would be nicer to subscribe to than matching on a
  string, but nothing subscribes, and five lines of caller-side adapter beat guessing the shape.
  It also dissolves the two problems recorded against building it: `Logger` methods return `void`,
  so no await lands in the hot loop, and the `jobId` stays in the caller's closure where it belongs.
- **Zip sources.** One provider (Partnerize). Zip's central directory is at the *end*, so streaming
  it is a real project, not a `pipeThrough`. Unzip in the fetcher, or accept a temp file.
- **FTP.** One provider (Rakuten). A sync job that lands the file in object storage is less code
  than an FTP `SourceReader`, and keeps the source list at the two that exist.
- **Lenient XML.** Malformed input fails the run, on purpose. Resuming past it — logging N issues
  and keeping the rest of the catalogue — is a policy change on live feeds, and it should be an
  explicit option someone asks for, not a default.
- **Delimiter auto-detect.** Pin `delimiter` per feed. Detection guesses wrong on one file and
  silently reshapes a catalogue.
- **`JobIngress`, a queue consumer, a Kafka adapter, an SSE frontend.** Cut, not deferred — they
  were features 9, 10 and 11 of a tier called "become a service". **gristmill imports a feed; it
  does not run the service around one.** A queue consumer means specifying somebody else's leases,
  retries and job table, and every real caller already has all three. The rule this file states
  three times caught it in the end: those were ports whose only caller was an application nobody
  had written, and they read like progress for months. DESIGN's *Where the library stops* has the
  argument, and keeps the three traps a caller does still have to solve.
- **A consumer in `examples/queue`.** Same reason, one level down. The stream's message count is
  asked of the server at the end, which is all the example needs to say every row landed; half a
  consumer bolted on would make the cut above look undecided.
- **Re-benchmarking with repeats.** DESIGN.md lists it first; it changes no code and no
  ranking held only by a hair. Do it when a number is load-bearing for a decision.

---

## Suggested order

Tiers 1 and 2 are done and tier 3 no longer exists. **The library is feature-complete for what it
claims to do** — which is the honest reading once the service tier is gone rather than pending, and
a smaller claim than the one this file opened with.

Feature 7 closed the last of them, and it is worth naming what deferred it for so long: the fix was
recorded as an unmeasured project on the strength of a single failed attempt. The drain was 35
lines, the footprint under it was five, and the whole of what stood between them and this file was
three benches nobody had run. **A deferral that carries no measurement is a guess with a date on
it** — which cuts every way, since the same feature then claimed a flat RSS line for a day, and
nearly deferred its own fix a second time as "the expensive option" without pricing it.

Feature 4's remainder has since landed too, and it landed the way this file keeps asking for:
a caller first, and then only what that caller spent. Written as three deferred items it read like
retry infrastructure; written against a poller it was three answers told apart from failures. Two
of them the poller spends on every cycle. The third it deliberately does not — a conditional GET
saves 5% of requests and costs a second shape of answer, which is the one arithmetic nobody had
done. The ranges nothing calls stay uncalled until something does.
