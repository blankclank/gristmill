#!/usr/bin/env node
// The same schema and the same sink as xml.ts, fed by a wrapped JSON array.
//
//   pnpm example:json
//   LOG_LEVEL=debug pnpm example:json
//
// Diff this against xml.ts: only the parser differs, plus `path` naming the key
// the rows live under. Both feeds arrive nested, so the normalize is shared.

import { createLogger, run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { jsonRows } from "@gristmill/parsers";
import { startFixture } from "@gristmill/fixtures/spawn";
import { nestedProduct, productSchema, summarize } from "./lib/product.ts";
import { jsonFeed } from "./lib/fixture.ts";

const ROWS = 1_000_000;
const BATCH_SIZE = 1000;

using fixture = await startFixture();
const log = createLogger();

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: jsonFeed(fixture.origin, ROWS) },
  batchSize: BATCH_SIZE,
  logger: log,

  parse: (bytes, { count }) => jsonRows(bytes, { path: "items", onSkip: () => count("unparseable") }),
  normalize: nestedProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(log, report, kept);
