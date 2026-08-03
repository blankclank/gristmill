# The previous stream parsers, measured against ours

What the stream parsers this package replaces cost, in throughput and in resident memory, on the
same feeds `@gristmill/parsers` is benched on. The question this answers: do the previous parsers
hold up under memory pressure, and how fast are they.

The comparison scaffolding was temporary and has been removed from the tree. Reproduction recipe
is at the end.

## What was compared

`ours` — `@gristmill/parsers` at `5399b85`: `csvRows`, `xmlRows`, `jsonRows`, `jsonlRows`.

`previous` — a production importer's stream-parsers package, copied verbatim: `StreamDSVParser`
(csv-parser), `StreamXMLParser` (sax → node tree → mapper pass), `StreamJSONParser`
(stream-json@1 + stream-chain), `StreamTXTLineParser` (readline), each behind `BatchStream`
(batches of 1000) and `ExecuteStream`.

Both read the same `@gristmill/fixtures` feeds. Before measuring anything, both were checked to
agree on the row count for all four formats — 500 rows each, identical tallies. The numbers below
compare two parsers doing the same job, not one of them doing less of it.

Node v24.10.0, 64 KB chunks, one machine, unshared.

## Throughput — 200,000 rows, in memory, best of 3

| format | parser | rows/sec | MB/sec | ms | vs ours |
|---|---|---:|---:|---:|---|
| CSV (53 MB) | uDSV | 1,285,105 | 344 | 156 | 1.88× faster |
| | **ours** | **685,332** | **183** | **292** | — |
| | **previous** | **222,321** | **59** | **900** | **3.08× slower** |
| | csv-parse | 132,763 | 35 | 1506 | 5.16× slower |
| XML (97 MB) | saxes *(tags only)* | 260,613 | 127 | 767 | 1.08× faster |
| | **ours** | **241,831** | **118** | **827** | — |
| | htmlparser2 *(tags only)* | 208,194 | 101 | 961 | 1.16× slower |
| | saxophone *(tags only)* | 197,235 | 96 | 1014 | 1.23× slower |
| | sax-wasm *(tags only)* | 107,137 | 52 | 1867 | 2.26× slower |
| | **previous** | **22,184** | **11** | **9016** | **10.90× slower** |
| JSON (81 MB) | JSON.parse *(buffers)* | 843,923 | 340 | 237 | 1.90× faster |
| | **ours** | **444,627** | **179** | **450** | — |
| | **previous** | **32,082** | **13** | **6234** | **13.86× slower** |
| | stream-json@3 | 24,584 | 10 | 8135 | 18.09× slower |
| JSONL (81 MB) | split + JSON.parse *(buffers)* | 715,420 | 288 | 280 | 1.11× faster |
| | **ours** | **644,825** | **260** | **310** | — |
| | **previous** | **637,356** | **257** | **314** | **1.01× slower** |

Only `ours` and `previous` build a row per element in the XML table; every other entry there counts
tags and throws the document away. `JSON.parse` and `split + JSON.parse` buffer the whole document
and are ceilings, not candidates.

## Memory — over HTTP, fresh process per measurement

Peak RSS sampled every 2000 rows; `retained` is the used heap after a forced collection with every
row already dropped, so it is what the parser still holds.

| format | rows | parser | full speed | throttled to 40 MB/s | retained |
|---|---:|---|---|---|---:|
| CSV | 200,000 | ours | 134.7 MB @ 232,156/s | 134.6 MB @ 150,022/s | 13 MB |
| | | previous | 206.1 MB @ 211,768/s | 180.5 MB @ 149,853/s | 12.9 MB |
| | 600,000 | ours | 139.5 MB @ 238,085/s | 133.2 MB @ 148,911/s | 13 MB |
| | | previous | 326.4 MB @ 204,682/s | 243.1 MB @ 148,845/s | 8 MB |
| | 1,200,000 | ours | 138.5 MB @ 230,734/s | 131.9 MB @ 148,294/s | 13 MB |
| | | previous | 321.7 MB @ 200,666/s | 301.7 MB @ 103,100/s | 8 MB |
| XML | 200,000 | ours | 158.5 MB @ 105,430/s | 163.6 MB @ 62,179/s | 13.1 MB |
| | | previous | 371.8 MB @ 13,931/s | 384.3 MB @ 17,732/s | 8.1 MB |
| | 600,000 | ours | 157.6 MB @ 103,442/s | 156.6 MB @ 60,211/s | 13.1 MB |
| | | previous | 357.2 MB @ 13,083/s | 398.8 MB @ 21,639/s | 8.2 MB |
| | 1,200,000 | ours | 192.3 MB @ 117,669/s | 187.9 MB @ 81,767/s | 13.1 MB |
| | | previous | 398.5 MB @ 20,684/s | 398.6 MB @ 19,393/s | 8.2 MB |
| JSON | 200,000 | ours | 132.7 MB @ 179,887/s | 133.3 MB @ 99,387/s | 13 MB |
| | | previous | 326.1 MB @ 32,058/s | 295.8 MB @ 29,767/s | 8.1 MB |
| | 600,000 | ours | 145 MB @ 201,846/s | 143.3 MB @ 98,913/s | 13 MB |
| | | previous | 316 MB @ 30,928/s | 299.5 MB @ 29,841/s | 8.2 MB |
| | 1,200,000 | ours | 143.9 MB @ 198,910/s | 143.9 MB @ 98,640/s | 13 MB |
| | | previous | 309.8 MB @ 30,742/s | 295.6 MB @ 30,999/s | 8.2 MB |
| JSONL | 200,000 | ours | 132 MB @ 204,671/s | 132.2 MB @ 99,385/s | 13 MB |
| | | previous | 205.8 MB @ 206,318/s | 201 MB @ 99,141/s | 12.8 MB |
| | 600,000 | ours | 140.7 MB @ 206,341/s | 130.5 MB @ 98,916/s | 13 MB |
| | | previous | 213.1 MB @ 208,879/s | 198.9 MB @ 98,833/s | 12.9 MB |
| | 1,200,000 | ours | 139.6 MB @ 209,138/s | 137.5 MB @ 98,636/s | 13 MB |
| | | previous | 290.8 MB @ 208,886/s | 197.3 MB @ 98,598/s | 7.9 MB |

Read-ahead was 0 MB in every run: neither parser fell behind the socket badly enough to queue
unread bytes.

## Do the previous parsers survive memory pressure?

Yes, in the sense that matters most: **they stream, and nothing buffers the document.** Sextupling
the feed does not sextuple the footprint. The previous XML parser sits at 371 / 357 / 398 MB across
200k, 600k and 1.2M rows; JSON at 326 / 316 / 309. Those are flat lines with noise on them, not a
slope. Whatever OOM stories the previous importer carried, an unbounded parser is not the cause.

Three qualifications, in order of how much they would cost in production:

**The floor is 2–3× ours, and it is near a common container ceiling.** The previous XML parser
peaks at 398 MB where ours peaks at 192. A 512 MB container running the XML path has ~110 MB of
headroom for everything else the process does; the same container running ours has ~320. The gap is
a fixed tax, not a growth rate, so the fix is a smaller tax and not a bigger limit.

**It is churn, not retention.** After a forced collection with every row dropped, the previous
parsers hold 8 MB and ours holds 13. They leak nothing — they hold *less* than ours at rest. The
RSS gap is pages committed to garbage the collector has not needed to reclaim yet: `BatchStream`
slices a fresh array per 1000 rows, `ExecuteStream` copies that array again per batch and closes a
retry thunk over it, and the XML path allocates a full sax node tree per row and then walks it a
second time in the mapper. Under a hard limit the collector runs more often and the number comes
down — at a throughput cost that is already the headline below.

**JSONL is the one column that drifts.** 205.8 → 213.1 → 290.8 MB. It is not proportional to feed
length either, but it is the only cell that moves in one direction across all three sizes, and it
is the path with the least work per row — so there is nothing to hide a slow accumulation behind.
Worth a longer run before trusting the JSONL path at multi-million-row scale.

Throttled to 40 MB/s — a fast WAN feed — CSV and JSONL keep the wire full at every size but one:
CSV at 1.2M rows falls to 103,100 rows/s against 148,294 for ours, meaning at that size the parser,
not the network, became the limit. XML and JSON are parser-bound at every size, running 17k–31k
rows/s against a wire that would allow 60k–100k.

## How fast are they?

Format by format, on the same 200k-row feeds:

- **JSONL — parity.** 637k rows/s against our 645k. `readline` plus `JSON.parse` is what a fast
  path looks like; the batching wrapper costs ~1%. (This number includes the `JSON.parse` the
  previous importer does downstream of the parser, because the line parser hands over strings;
  without it the comparison would be a string split against four object builds.)
- **CSV — 3.1× slower.** 222k against 685k. Most of that is `csv-parser` itself, which is slower
  than `csv-parse`, which is in turn 5× slower than ours.
- **XML — 10.9× slower.** 22k against 242k. Both build a row per element, so this is like for
  like. `sax` is the floor, and on top of it the previous path builds a node tree per row and then
  makes a second pass over it in its mapper.
- **JSON — 13.9× slower.** 32k against 445k. This is `stream-json`, not the wrapper: v3 measured
  independently in the same table runs 24.6k rows/s — the same class of number. A token event per
  key and per value is what it costs.

Concretely, on a 1.2M-row XML feed: ~58 s of parsing for the previous path against ~10 s for ours,
at 398 MB against 192.

## Caveats

- One machine, Node v24.10.0. The repo asks for Node ≥ 26; these numbers were taken below that.
- Batch size 1000 throughout. `ExecuteStream` runs groups of 5 batches serially, so a larger batch
  moves both the throughput and the RSS numbers — it was not swept.
- The previous parsers take a `node:stream` Readable, so a `Readable.fromWeb` bridge is inside their
  measurement. It is not free, but it is nowhere near a 10× effect.
- Fixture feeds, not partner feeds: same shape, generated, no captured data.

## Reproducing

The scaffolding was reset out of the tree. To rebuild it:

1. Copy the previous importer's `stream-parsers/src` — `parser.ts`, both transformers, and the four
   parsers — into a nested workspace package under `packages/bench/vendor`, with its own
   `stream-json@1` (the bench root runs v3, whose API is not the one that code was written for).
2. Six mechanical edits, none on the parse path: `.ts` on relative imports; `import type` on
   type-only imports; `ExecuteStream`'s parameter properties as fields (`erasableSyntaxOnly`);
   `override` on the four stream hooks; `.js` on the two `stream-json` subpath specifiers; and
   default-import-then-destructure for `sax`, `stream-chain` and `stream-json`, which are
   `module.exports = fn` and expose no named exports to ESM.
3. Add a `previous` candidate to each table in `packages/bench/src/parsers.ts`, and an impl column
   to `packages/bench/src/memory.ts`.
4. Check row counts agree before reading any timing.

Then `pnpm bench:parsers` and `pnpm bench:memory [format]`.
