#!/usr/bin/env node
// The same CSV ingest as csv.ts, reading a file on disk instead of HTTP.
//
//   pnpm example:file            # ROWS=n for a different size
//   LOG_LEVEL=debug pnpm example:file
//
// Diff this against csv.ts: one import and one line. That is hard constraint 4
// run rather than asserted — a feed that moved to a local path costs an
// adapter, not a pipeline change.

import { unlinkSync } from "node:fs";
import { run } from "@gristmill/core";
import { fileSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { csvProduct, productSchema, summarize } from "./lib/product.ts";
import { csvFile } from "./lib/fixture.ts";

const ROWS = Number(process.env.ROWS ?? 250_000);
const BATCH_SIZE = 1000;

// 53 MB at the default, a gigabyte if you raise it — hence the unlink below.
const path = await csvFile("/tmp/gristmill-example-feed.csv", ROWS);

let kept = 0;

const report = await run({
  source: fileSource(),
  ref: { uri: path },
  batchSize: BATCH_SIZE,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  sink(batch) {
    kept += batch.length;
  },
});

unlinkSync(path);
summarize(report, kept);
