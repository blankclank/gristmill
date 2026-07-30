# gristmill

**Bulk feed ingestion.** Streams large product feeds (CSV, XML, JSONL) out of object storage
and grinds them into a normalised store in bounded memory — a 40 GB file runs at the same RSS
as a 40 MB one. Memory is a function of batch size, not file size.

Node 24 and pnpm. TypeScript runs from source — Node strips the types, so there is no build
step and every package's `exports` points straight at `src/`. Every runtime-specific call sits
behind a port, so the core has no `node:` imports at all; the adapters do.

It was written in Bun first. Bun filled an HTTP response body whether or not anyone was reading
it, which cost the project its one hard guarantee as soon as the sink got slow — the move to
Node is why the numbers below are flat. [DESIGN.md](DESIGN.md) has the measurements.

- [DESIGN.md](DESIGN.md) — constraints, the port boundaries, and why each dependency was picked.
- [PLAN.md](PLAN.md) — what is being built next.

## Layout

```
packages/
  core/          @gristmill/core          pipeline, ports, batching, validation — zero runtime imports
  parsers/       @gristmill/parsers       ReadableStream in, rows out. CSV and XML
  coerce/        @gristmill/coerce        "12,99 zł" -> 1299, "Ikke på lager" -> out_of_stock
  adapter-fetch/ @gristmill/adapter-fetch HTTP SourceReader over global fetch, in 57 lines.
                                          Bounded because undici's queue is. See DESIGN.md
  fixtures/      @gristmill/fixtures      feed generator + throttling HTTP server
  bench/         @gristmill/bench         measurements that settle a design question
examples/
  basic/         end-to-end run against the fixture server
```

Later: `examples/s3-kafka`.

## Use

Needs Node >= 24 (`import.meta.main`, `node:sqlite`, and type stripping without a flag).

```sh
pnpm install
pnpm test                 # node --test, across every package
pnpm typecheck
pnpm example:csv          # fetch a generated feed, parse it, print counts
pnpm example:xml          # the same schema and sink, fed by nested XML
pnpm example:sqlite       # the same feed into SQLite, imported twice — the second writes nothing
pnpm bench:validators     # Standard Schema implementations
pnpm bench:parsers        # CSV and XML parsers, in 64 KB chunks
pnpm bench:memory         # peak RSS against feed length, for the parsers and the HTTP
                          # read-ahead behind them
```

The parser and validator rankings in DESIGN.md were taken on JavaScriptCore, under Bun, and
have not been re-taken on V8. They are the numbers most likely to have moved.

## Fixture server

Generates feeds on demand instead of checking multi-gigabyte files into git, and can misbehave
on request — throttle, stall, truncate mid-stream, or emit rows that fail validation.

```sh
pnpm fixtures                          # http://localhost:8787
curl localhost:8787/                   # full param reference
curl 'localhost:8787/feed?rows=1000000&format=xml&bps=2000000&bad=0.001'
curl 'localhost:8787/feed?rows=5&format=xml&ns=g&fields=id,shipping.price:priceIso,img:additionalImage[3]'
```

Same params always produce byte-identical output, and a field's value depends only on its own
name and the row index — so byte ranges stay reproducible and adding a field never shifts the
others.
