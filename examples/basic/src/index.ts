#!/usr/bin/env bun
// Ingest a feed from the HTTP fixture and count what comes out.
//
//   bun example                 # as configured below
//   LOG_LEVEL=debug bun example # per-batch trace
//   LOG_FORMAT=json bun example # ndjson for a log shipper
//
// Edit the constants. There is no CLI on purpose — this is a wiring sample.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/adapter-bun";
import { csvRows } from "@gristmill/parsers";
import { startFixture } from "./fixture.ts";

const ROWS = 400_000;
const BAD = 0.001; // fraction of rows that fail validation
const BATCH_SIZE = 1000;

const fixture = await startFixture();

const report = await run({
  source: httpSource(),
  ref: { kind: "http", uri: `${fixture.origin}/feed?rows=${ROWS}&bad=${BAD}` },
  batchSize: BATCH_SIZE,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),

  // Stands in for validate -> normalize -> upsert. Counting is the whole sink
  // until there is a store to write to.
  sink(batch, { count }) {
    for (const row of batch) {
      if (!row.id || !row.price || row.price === "n/a") count("rejected");
    }
  },
});

console.log(`\n${report.rows.toLocaleString()} rows`, report.counts);
fixture.kill();
