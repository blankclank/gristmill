# gristmill

Feed ingest for any consumer: a source that can be slowed down, a parser that streams, and a
pipeline that reports what it rejected. One package, five surfaces.

```ts
import { run } from "gristmill";
import { xmlRows } from "gristmill/parsers";
import { httpSource } from "gristmill/sources";
import { coerceMoney } from "gristmill/coerce";
```

| Import | What it is |
| --- | --- |
| `gristmill` | `run`, the ports, logger, metrics, decompression — the pipeline and its contracts |
| `gristmill/parsers` | `ReadableStream` in, rows out: `csvRows`, `xmlRows`, `jsonRows`, `jsonlRows` |
| `gristmill/sources` | the `SourceReader`s — `httpSource` over global fetch, `fileSource` off disk |
| `gristmill/coerce` | feed values to canonical ones: `"12,99 zł"` → `1299`, `"Ikke på lager"` → `out_of_stock` |
| `gristmill/fixtures` | a feed generator and a server that misbehaves on request — ESM only |

`gristmill/fixtures` also exposes `./fixtures/server`, `./fixtures/serve` and `./fixtures/spawn`,
and installs a `gristmill-fixtures` binary.

## ESM and CJS

Every surface but `fixtures` ships both: `import` gets `.mjs`, `require()` gets `.cjs`. The fixtures
entries are ESM only — they read `import.meta.resolve` and `import.meta.main`, and neither survives
a CJS emit. A CJS caller that wants them can `await import("gristmill/fixtures")`.

**Do not mix the two builds in one project.** The error types (`Retryable`, `NotModified`,
`TruncatedRead`, `SourceChanged`, `RangeUnsupported`) are distinct constructors in each build, so
`instanceof` across a `require`/`import` boundary returns false. Pick one module system per process.

## Development

The workspace resolves every subpath to `src/`, so nothing here needs a build: `pnpm test` and the
examples run straight off TypeScript. `pnpm build` produces `dist/` for publishing, and
`publishConfig` repoints `exports` at it — a consumer never sees the source.
