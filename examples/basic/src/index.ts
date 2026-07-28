#!/usr/bin/env bun
// Ingest a feed from the HTTP fixture: parse -> normalize -> validate -> sink.
//
//   bun example                 # as configured below
//   LOG_LEVEL=debug bun example # per-batch trace
//   LOG_FORMAT=json bun example # ndjson for a log shipper
//
// Edit the constants. There is no CLI on purpose — this is a wiring sample.

import { run } from "@gristmill/core";
import { coerceMoney } from "@gristmill/coerce";
import { httpSource } from "@gristmill/adapter-bun";
import { csvRows } from "@gristmill/parsers";
import { productSchema } from "./product.ts";
import { startFixture } from "./fixture.ts";

const ROWS = 1_000_000;
const BAD = 0.001; // fraction of rows the fixture makes invalid on purpose
const BATCH_SIZE = 1000;

const fixture = await startFixture();
const feed =
  `${fixture.origin}/feed?rows=${ROWS}&bad=${BAD}` +
  `&fields=id,title,price:priceLocale,currency,stock`;

// "kept", not "stored" — the sink here only counts, and a real sink might
// publish or forward rather than store. Same word the pipeline's debug line uses.
let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { kind: "http", uri: feed },
  batchSize: BATCH_SIZE,

  // Raw rows are Record<string, string> — that is all a CSV has.
  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),

  // Strings in, canonical values out. "1 299,00 zł" -> 129900.
  normalize: (row) => ({
    id: row.id,
    title: row.title,
    priceMinor: coerceMoney(row.price, { currency: row.currency })?.minor,
    currency: row.currency,
    stock: Number(row.stock),
  }),

  schema: productSchema,

  // batch is Product[] — inferred from the schema, not annotated. Stands in for
  // upsertBatch.
  sink(batch) {
    kept += batch.length;
  },
});

console.log(
  `\n${report.rows.toLocaleString()} rows read, ${kept.toLocaleString()} kept,` +
    ` ${report.issues.rows} rejected`,
);
console.log("why rejected:", report.issues.byPath);
console.log("first rejects:", report.issues.sample.slice(0, 2));

fixture.kill();
