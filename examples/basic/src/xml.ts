#!/usr/bin/env node
// The same schema and the same sink as csv.ts, fed by XML instead.
//
//   pnpm example:xml
//   LOG_LEVEL=debug pnpm example:xml
//
// Diff this against csv.ts: two imported names differ and nothing else does.

import { createLogger, run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { xmlRows } from "@gristmill/parsers";
import { startFixture } from "@gristmill/fixtures/spawn";
import { nestedProduct, productSchema, summarize } from "./lib/product.ts";
import { xmlFeed } from "./lib/fixture.ts";

const ROWS = 1_000_000;
const BATCH_SIZE = 1000;

using fixture = await startFixture();
const log = createLogger();

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: xmlFeed(fixture.origin, ROWS) },
  batchSize: BATCH_SIZE,
  logger: log,

  parse: (bytes) => xmlRows(bytes),
  normalize: nestedProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(log, report, kept);
