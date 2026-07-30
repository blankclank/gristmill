#!/usr/bin/env node
// Ingest a CSV feed from the HTTP fixture: parse -> normalize -> validate -> sink.
//
//   pnpm example:csv                 # as configured below
//   LOG_LEVEL=debug pnpm example:csv # per-batch trace
//   LOG_FORMAT=json pnpm example:csv # ndjson for a log shipper
//
// Edit the constants. There is no CLI on purpose — this is a wiring sample.
// See xml.ts for the same schema and sink fed by a different format.

import { run } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import { httpSource } from "@gristmill/adapter-fetch";
import { csvRows } from "@gristmill/parsers";
import { productSchema, summarize } from "./product.ts";
import { startFixture } from "./fixture.ts";

const ROWS = 1_000_000;
const BAD = 0.001; // fraction of rows the fixture makes invalid on purpose
const BATCH_SIZE = 1000;

const fixture = await startFixture();
// CSV has no repetition, so the three image links arrive as img_0..img_2 —
// which is exactly what a real CSV export of a nested feed looks like.
const feed =
  `${fixture.origin}/feed?rows=${ROWS}&bad=${BAD}` +
  `&fields=id,title,price:priceLocale,currency,stock,availability:availabilityMessy,` +
  `updatedAt,img:additionalImage[3]`;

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
    images: [row.img_0, row.img_1, row.img_2].filter(Boolean),
  }),

  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(report, kept);
fixture.kill();
