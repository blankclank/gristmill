# gristmill

**Bulk feed ingestion.** Streams large product feeds (CSV, XML, JSONL) out of object storage
and grinds them into a normalised store in bounded memory — a 40 GB file runs at the same RSS
as a 40 MB one. Memory is a function of batch size, not file size.

Written in Bun. Every runtime-specific call sits behind a port, so the core runs on Node with a
different adapter set. No `Bun.*` outside `packages/adapter-bun/`.

- [DESIGN.md](DESIGN.md) — constraints, the port boundaries, and why each dependency was picked.
- [PLAN.md](PLAN.md) — what is being built next.

## Layout

```
packages/
  core/          @gristmill/core          pipeline, ports, batching, validation — zero runtime imports
  parsers/       @gristmill/parsers       ReadableStream in, rows out. CSV and XML
  coerce/        @gristmill/coerce        "12,99 zł" -> 1299, "Ikke på lager" -> out_of_stock
  adapter-bun/   @gristmill/adapter-bun   Bun-backed ports. HTTP SourceReader today
  adapter-node/  @gristmill/adapter-node  the same over node:http, and the one that bounds
                                          memory when the sink is slow. See DESIGN.md
  fixtures/      @gristmill/fixtures      feed generator + throttling HTTP server
  bench/         @gristmill/bench         measurements that settle a design question
examples/
  basic/         end-to-end run against the fixture server
```

Later: `examples/s3-kafka`.

## Use

```sh
bun install
bun test
bun run typecheck
bun run example:csv      # fetch a generated feed, parse it, print counts
bun run example:xml      # the same schema and sink, fed by nested XML
bun run example:sqlite   # the same feed into SQLite, imported twice — the second writes nothing
bun run bench:validators # Standard Schema implementations on JavaScriptCore
bun run bench:parsers    # CSV and XML parsers, in 64 KB chunks
bun run bench:memory     # peak RSS against feed length, for the parsers and the HTTP
                         # read-ahead behind them. Needs `node` >= 22.6 on PATH
```

## Fixture server

Generates feeds on demand instead of checking multi-gigabyte files into git, and can misbehave
on request — throttle, stall, truncate mid-stream, or emit rows that fail validation.

```sh
bun run fixtures                       # http://localhost:8787
curl localhost:8787/                   # full param reference
curl 'localhost:8787/feed?rows=1000000&format=xml&bps=2000000&bad=0.001'
curl 'localhost:8787/feed?rows=5&format=xml&ns=g&fields=id,shipping.price:priceIso,img:additionalImage[3]'
```

Same params always produce byte-identical output, and a field's value depends only on its own
name and the row index — so byte ranges stay reproducible and adding a field never shifts the
others.
