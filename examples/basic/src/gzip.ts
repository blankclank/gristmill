#!/usr/bin/env node
// The same CSV import as csv.ts, against a feed served as a .csv.gz object.
//
//   pnpm example:gzip
//
// Nothing here says gzip. `run()` reads the magic bytes and unzips what is
// zipped, so a provider that ships .gz some days and plain CSV others needs no
// option and no branch. The `decompress` option exists only for deflate, which
// has no header to recognise.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { csvProduct, productSchema, summarize } from "./lib/product.ts";
import { gzipFeed, startFixture } from "./lib/fixture.ts";

const ROWS = 250_000;

using fixture = await startFixture();

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: gzipFeed(fixture.origin, ROWS) },

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(report, kept);
// The counter sits before the decompressor, so this is what crossed the network
// — which is the number that says whether asking for .gz was worth it.
console.log(`${(report.bytes / 1e6).toFixed(1)} MB on the wire`);
