#!/usr/bin/env node
// Import 250k rows, fail at 100k, resume from the checkpoint.
//
//   pnpm example:resume
//
// The checkpoint is `ctx.rowsRead`, kept in a local. Where it belongs in a real
// importer is the same transaction as the batch — commit it separately and a
// crash between the two makes the resume skip rows nobody wrote.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { csvProduct, productSchema } from "./lib/product.ts";
import { csvFeed, startFixture } from "./lib/fixture.ts";

const ROWS = 250_000;
const FAIL_AT = 100_000;

using fixture = await startFixture();
const uri = csvFeed(fixture.origin, ROWS);

// The one thing `stat()` is for. Pinning it makes `run` send if-match, so a feed
// that changed between the two passes fails rather than splicing.
const { etag } = await httpSource().stat({ uri });

let checkpoint = 0;
let kept = 0;

const importFrom = (startRow: number, failAt = Infinity) =>
  run({
    source: httpSource(),
    ref: { uri, etag },
    startRow,

    parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
    normalize: csvProduct,
    schema: productSchema,

    sink(batch, ctx) {
      if (ctx.rowsRead > failAt) throw new Error(`sink died at row ${ctx.rowsRead}`);
      kept += batch.length;
      checkpoint = ctx.rowsRead;
    },
  });

try {
  await importFrom(0, FAIL_AT);
} catch {
  console.log(`\ndied at row ${checkpoint.toLocaleString()}, resuming there\n`);
}

// Read before the second pass overwrites it.
const resumedFrom = checkpoint;
const report = await importFrom(resumedFrom);

// Off by -n and the resume replays n rows; off by +n and it skips them. Either
// way this sum stops being ROWS, which is why counting is enough and no set of
// seen ids is needed.
const read = resumedFrom + report.rows;
console.log(
  read === ROWS
    ? `\n${resumedFrom.toLocaleString()} + ${report.rows.toLocaleString()} = ${ROWS.toLocaleString()} rows,` +
        ` each read once — ${kept.toLocaleString()} kept`
    : `\n${read.toLocaleString()} rows read against a feed of ${ROWS.toLocaleString()}:` +
        ` the resume ${read > ROWS ? "replayed" : "skipped"} ${Math.abs(read - ROWS)}`,
);
