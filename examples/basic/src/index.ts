#!/usr/bin/env bun
// Ingest a feed from the HTTP fixture: parse -> normalize -> validate -> sink.
//
//   bun example                 # as configured below
//   LOG_LEVEL=debug bun example # per-batch trace
//   LOG_FORMAT=json bun example # ndjson for a log shipper
//
// Edit the constants. There is no CLI on purpose — this is a wiring sample.

import { run } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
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
  `&fields=id,title,price:priceLocale,currency,stock,availability:availabilityMessy,updatedAt`;

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { kind: "http", uri: feed },
  batchSize: BATCH_SIZE,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),

  // "1 299,00 zł" -> 129900, "Ikke på lager" -> "out_of_stock". A value that
  // won't coerce becomes undefined and the schema rejects the row, so this never
  // needs error handling of its own. Note what is *not* here: `Number(row.stock)`
  // turns an empty column into 0, and a feed missing a field is not one selling
  // nothing.
  normalize: (row) => ({
    id: row.id,
    title: row.title,
    priceMinor: coerceMoney(row.price, { currency: row.currency })?.minor,
    currency: row.currency,
    stock: coerceInt(row.stock),
    availability: coerceStock(row.availability),
    updatedAt: coerceDate(row.updatedAt),
  }),

  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

console.log(
  `\n${report.rows.toLocaleString()} rows read, ${kept.toLocaleString()} kept,` +
    ` ${report.issues.rows} rejected`,
);
console.log("why rejected:", report.issues.byPath);
console.log("first rejects:", report.issues.sample.slice(0, 2));

fixture.kill();
