#!/usr/bin/env bun
// The same schema and the same sink as csv.ts, fed by XML instead.
//
//   bun example:xml
//   LOG_LEVEL=debug bun example:xml
//
// The only difference is `normalize`. That is the whole claim: one Product
// schema per store, one normalize per feed shape.

import { run } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import { httpSource } from "@gristmill/adapter-bun";
import { xmlRows, type XmlNode } from "@gristmill/parsers";
import { productSchema, summarize } from "./product.ts";
import { startFixture } from "./fixture.ts";

const ROWS = 1_000_000;
const BAD = 0.001;
const BATCH_SIZE = 1000;
/**
 * Feed rate cap, bytes/sec. Set to undefined for full speed, and expect a very
 * different peak RSS: building one row object per row allocates faster than
 * JavaScriptCore collects, so above roughly 40 MB/s the heap grows with the
 * length of the feed rather than settling. Nothing leaks either way — a forced
 * collection leaves about a megabyte alive whatever the feed size.
 *
 * This run, 1M rows: undefined is 1018 MB at 104k rows/s, 40_000_000 is 209 MB
 * at 80k rows/s. See DESIGN.md, "Bounded memory has a knee in it".
 */
const BPS: number | undefined = 40_000_000;

const fixture = await startFixture();
// Everything CSV cannot express: a nested <shipping> group, a repeated image
// link, and a `g:` prefix on every tag that the feed never declares.
const feed =
  `${fixture.origin}/feed?rows=${ROWS}&bad=${BAD}&format=xml&ns=g` +
  `&fields=id,title,price:priceLocale,currency,stock,availability:availabilityMessy,` +
  `updatedAt,img:additionalImage[3],shipping.country:countryCode,shipping.price:priceIso` +
  (BPS === undefined ? "" : `&bps=${BPS}`);

// XML rows are nested and every value is optional by construction, so narrowing
// is the caller's job — that is what makes XmlNode lossless rather than
// convenient. A wrong guess becomes undefined and the schema rejects the row.
const text = (v: XmlNode[string] | undefined): string | undefined =>
  typeof v === "string" ? v : undefined;
const list = (v: XmlNode[string] | undefined): string[] =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];

let kept = 0;

const report = await run({
  source: httpSource(),
  ref: { kind: "http", uri: feed },
  batchSize: BATCH_SIZE,

  parse: (bytes) => xmlRows(bytes),

  normalize: (row) => {
    const currency = text(row.currency);
    return {
      id: text(row.id),
      title: text(row.title),
      priceMinor: coerceMoney(text(row.price), { currency })?.minor,
      currency,
      stock: coerceInt(text(row.stock)),
      availability: coerceStock(text(row.availability)),
      updatedAt: coerceDate(text(row.updatedAt)),
      images: list(row.img),
    };
  },

  schema: productSchema,

  sink(batch) {
    kept += batch.length; // stands in for upsertBatch
  },
});

summarize(report, kept);
fixture.kill();
