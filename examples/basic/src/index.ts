#!/usr/bin/env bun
// Ingest a feed from the HTTP fixture: parse -> normalize -> validate -> sink.
//
//   bun example                 # as configured below
//   LOG_LEVEL=debug bun example # per-batch trace
//   LOG_FORMAT=json bun example # ndjson for a log shipper
//
// Edit the constants. There is no CLI on purpose — this is a wiring sample.

import { z } from "zod";
import { run } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import { httpSource } from "@gristmill/adapter-bun";
import { csvRows } from "@gristmill/parsers";
import { startFixture } from "./fixture.ts";

const ROWS = 1_000_000;
const BAD = 0.001; // fraction of rows the fixture makes invalid on purpose
const BATCH_SIZE = 1000;

/**
 * What the sink receives, and the only thing that decides what a valid row is.
 *
 * Zod because it satisfies Standard Schema out of the box — the pipeline never
 * imports it, it only calls `~standard`, so Valibot, ArkType or TypeBox+Ajv
 * drop in here unchanged. packages/bench says the choice barely matters: on
 * JavaScriptCore every compiled validator lands within 2x and validation is a
 * few percent of a run, so pick the one that reads well.
 *
 * No z.coerce and no transforms on purpose — this only asserts, `normalize`
 * below coerces. So it describes a Product and nothing about the feed it came
 * from, and the next feed reuses it with a different `normalize`.
 */
const productSchema = z.object({
  id: z.string().min(1),
  title: z.string().min(1),
  /** Minor units. Never a float — money in a float is a bug waiting for scale. */
  priceMinor: z.int().positive(),
  currency: z.string().length(3, "not an ISO 4217 code"),
  stock: z.int().nonnegative(),
  /**
   * A literal union, not a boolean: "preorder" is neither in stock nor out of
   * it. Rejecting "unknown" is this importer's policy, not the coercer's.
   */
  availability: z.enum(["in_stock", "out_of_stock", "preorder", "backorder"]),
  /** Epoch milliseconds. z.number() already rejects NaN and Infinity in v4. */
  updatedAt: z.number(),
});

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
