#!/usr/bin/env node
// Import 250k rows, fail at 100k, resume from the checkpoint.
//
//   pnpm example:resume
//
// A checkpoint is both halves of `{ rowsRead, source.etag }`, and the sink has
// both — so a real importer writes them in the same transaction as the batch.
// Kept in a local here. Nothing stats the feed first: the etag arrives with the
// body that produced the rows, which is the only version it can honestly pin.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { csvProduct, productSchema } from "./lib/product.ts";
import { csvFeed, startFixture } from "./lib/fixture.ts";

const ROWS = 250_000;
const FAIL_AT = 100_000;

using fixture = await startFixture();
const uri = csvFeed(fixture.origin, ROWS);

type Checkpoint = { rows: number; etag?: string };

let checkpoint: Checkpoint = { rows: 0 };
let kept = 0;

const importFrom = (from: Checkpoint, failAt = Infinity) =>
  run({
    source: httpSource(),
    ref: { uri, etag: from.etag },
    startRow: from.rows,

    parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
    normalize: csvProduct,
    schema: productSchema,

    sink(batch, ctx) {
      if (ctx.rowsRead > failAt) throw new Error(`sink died at row ${ctx.rowsRead}`);
      kept += batch.length;
      checkpoint = { rows: ctx.rowsRead, etag: ctx.source.etag };
    },
  });

try {
  await importFrom({ rows: 0 }, FAIL_AT);
} catch {
  console.log(`\ndied at row ${checkpoint.rows.toLocaleString()}, resuming there\n`);
}

// Read before the second pass overwrites it.
const resumedFrom = checkpoint;
const report = await importFrom(resumedFrom);

// Off by -n and the resume replays n rows; off by +n and it skips them. Either
// way this sum stops being ROWS, which is why counting is enough and no set of
// seen ids is needed.
const read = resumedFrom.rows + report.rows;
console.log(
  read === ROWS
    ? `\n${resumedFrom.rows.toLocaleString()} + ${report.rows.toLocaleString()} = ${ROWS.toLocaleString()} rows,` +
        ` each read once — ${kept.toLocaleString()} kept`
    : `\n${read.toLocaleString()} rows read against a feed of ${ROWS.toLocaleString()}:` +
        ` the resume ${read > ROWS ? "replayed" : "skipped"} ${Math.abs(read - ROWS)}`,
);
