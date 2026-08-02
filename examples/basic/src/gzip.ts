#!/usr/bin/env node
// The same CSV import as csv.ts, against a feed served as a .csv.gz object.
//
//   pnpm example:gzip
//
// Nothing here says gzip: `run()` reads the magic bytes. `decompress` is for deflate,
// which has no header to recognise.

import { createLogger, run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { startFixture } from "@gristmill/fixtures/spawn";
import { csvProduct, productSchema, summarize } from "./lib/product.ts";
import { gzipFeed } from "./lib/fixture.ts";

const ROWS = 250_000;

using fixture = await startFixture();
const log = createLogger();

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: gzipFeed(fixture.origin, ROWS) },
  logger: log,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(log, report, kept);
// The counter sits before the decompressor, so this is what crossed the network.
log.info("wire", { mb: +(report.bytes / 1e6).toFixed(1) });
