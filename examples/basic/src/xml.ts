#!/usr/bin/env node
// The same schema and the same sink as csv.ts, fed by XML instead.
//
//   pnpm example:xml
//   LOG_LEVEL=debug pnpm example:xml
//
// Diff this against csv.ts: two imported names differ and nothing else does.
// That is the whole claim — one Product schema per store, one normalize per feed
// shape, and product.ts holds both normalizers side by side.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { xmlRows } from "@gristmill/parsers";
import { productSchema, summarize, xmlProduct } from "./lib/product.ts";
import { startFixture, xmlFeed } from "./lib/fixture.ts";

const ROWS = 1_000_000;
const BATCH_SIZE = 1000;

using fixture = await startFixture();

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: xmlFeed(fixture.origin, ROWS) },
  batchSize: BATCH_SIZE,

  parse: (bytes) => xmlRows(bytes),
  normalize: xmlProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(report, kept);
