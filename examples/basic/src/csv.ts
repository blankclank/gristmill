#!/usr/bin/env node
// Ingest a CSV feed from the HTTP fixture: parse -> normalize -> validate -> sink.
//
//   pnpm example:csv                 # as configured below
//   LOG_LEVEL=debug pnpm example:csv # per-batch trace
//   LOG_FORMAT=json pnpm example:csv # ndjson for a log shipper
//
// Edit the constants. There is no CLI on purpose — this is a wiring sample: the
// schema and the coercion are in product.ts, the feed URL in fixture.ts.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { csvProduct, productSchema, summarize } from "./lib/product.ts";
import { csvFeed, startFixture } from "./lib/fixture.ts";

const ROWS = 1_000_000;
const BATCH_SIZE = 1000;

// `using`, not `const`: the fixture child dies with this scope, throw or not.
using fixture = await startFixture();

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: csvFeed(fixture.origin, ROWS) },
  batchSize: BATCH_SIZE,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(report, kept);
