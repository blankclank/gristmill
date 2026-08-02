# gristmill

**Bulk feed ingestion.** Streams large product feeds (CSV, XML, JSON, JSONL) over HTTP or off disk
and grinds them into a normalised store in bounded memory — a 40 GB file runs at the same RSS as a
40 MB one. Memory is a function of batch size, not file size, and read demand reaches the socket:
a sink that awaits holds the feed back rather than buffering ahead of it.

That holds for a gzipped feed too, and it took `node:zlib` to make it: 1.6 GB compressed runs in a
96 MB container, the same limit the feed uncompressed needs. Through `DecompressionStream` it wanted
512 MB — on Node 24, which is where that was measured and where it is still true. Node 26 fixed the
web wrapper and the import stayed. [DESIGN.md](DESIGN.md) has both measurements.

Node 26, pnpm, and no build step: Node strips the types, so every package's `exports` points
straight at `src/`. Every source and I/O call sits behind a port, and `@gristmill/core` reaches for
`node:` exactly once — `zlib`, in `decompress.ts`, for the reason above.

[DESIGN.md](DESIGN.md) — why everything is the way it is, what was measured, and what is next.

## Layout

```
packages/
  core/          @gristmill/core          pipeline, ports, batching, validation — one `node:` import, `zlib`
  parsers/       @gristmill/parsers       ReadableStream in, rows out. CSV, XML, JSON and JSONL, no dependencies
  coerce/        @gristmill/coerce        "12,99 zł" -> 1299, "Ikke på lager" -> out_of_stock
  sources/       @gristmill/sources       the SourceReaders — HTTP over global fetch, and files
  fixtures/      @gristmill/fixtures      feed generator + a server that misbehaves on request
  bench/         @gristmill/bench         measurements that settle a design question
examples/
  basic/         end-to-end runs against the fixture server
                 src/*.ts     one runnable script per feature — diff them, they barely differ
                 src/lib/     the parts they share: schema + normalize, the fixture, a SQLite sink
  queue/         the same feed into NATS JetStream, one ack per row — the async sink that
                 proves the pipeline waits for its consumer. Needs docker compose
  merchant/        a real importer's Google Merchant XML rules, adapted to normalize-then-schema
                 and published to Cloud Pub/Sub in its own event envelope. Needs docker compose
```

Each example carries its own `lib/`. They duplicate a little so that any one of them reads top to
bottom and lifts out whole.

## Use

Needs Node >= 26, the version in `.nvmrc` — `import.meta.main`, `node:sqlite`, `using`, and type
stripping without a flag.

```sh
pnpm install
pnpm test                 # node --test, no framework
pnpm typecheck
pnpm example:csv          # fetch a generated feed, parse it, print counts
pnpm example:xml          # the same schema and sink, fed by nested XML
pnpm example:json         # the same again, from a wrapped JSON array — `path` names the key
pnpm example:gzip         # the same feed as a .csv.gz — one option differs
pnpm example:file         # the same feed off local disk — one import differs
pnpm example:sqlite       # the same feed into SQLite, imported twice — the second writes nothing
pnpm example:unchanged    # poll before importing — an unchanged etag skips the read entirely
pnpm example:poller       # four providers that disagree: no etag, 405 to a HEAD, 429 with a wait
pnpm queue:up             # a NATS JetStream broker in docker compose, waited on until healthy
pnpm example:queue        # the same feed into the queue — an async sink, so the broker sets the pace
pnpm queue:down
pnpm merchant:up            # Google's Pub/Sub emulator in docker compose, waited on until healthy
pnpm example:merchant       # someone else's schema over `ns=g` fixtures, published one event per row
pnpm merchant:down          # PUBLISH=0 skips the broker, and needs neither of the two above
pnpm bench:validators     # Standard Schema implementations
pnpm bench:parsers        # CSV, XML, JSON and JSONL parsers, in 64 KB chunks
pnpm bench:parsers json   # one format only — both benches take csv, xml, json, jsonl
pnpm bench:decompress     # does a gzipped source hold the line? three drivers, three chunk sizes
pnpm bench:memory         # peak RSS against feed length, and the HTTP read-ahead behind it
```

## Fixture server

Generates feeds on demand instead of checking multi-gigabyte files into git, and can misbehave
on request — throttle, stall, truncate mid-stream, or damage the feed itself.

Damage comes in four tiers, each a fraction of rows and each testing one thing. `bad` values parse
and fail validation. `messy` rows are legal but hostile — CDATA, character references, comments,
over-quoted CSV, CRLF, `\uXXXX` — and must still read *correctly*. `malformed` rows the parser is
meant to skip and carry on from. `broken` rows it must die on. Every tier draws from a menu, so no
two damaged rows are alike, and the draw is a function of the row index like everything else.

```sh
pnpm fixtures                          # http://localhost:8787, HOST=0.0.0.0 to expose it
curl localhost:8787/                   # full param reference
curl 'localhost:8787/feed?rows=1000000&format=xml&bps=2000000&bad=0.001'
curl 'localhost:8787/feed?rows=5&format=xml&ns=g&fields=id,shipping.price:priceIso,img:additionalImage[3]'
curl 'localhost:8787/feed?rows=20&format=xml&messy=1'        # CDATA, entities, comments
curl 'localhost:8787/feed?rows=20&format=json&malformed=0.5'  # elements to skip past
```

Same params always produce byte-identical output, and a field's value depends only on its own
name and the row index — so byte ranges stay reproducible and adding a field never shifts the
others.
