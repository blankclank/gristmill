// The domain, and the whole lesson of these examples: one Product per store,
// one normalize per feed shape. Both shapes live here so the claim is diffable
// rather than asserted — same fields, same output, and everything that differs
// between CSV and XML is below a `normalize`.
//
// The scripts one directory up are wiring. This is the part worth reading.

import { z } from "zod";
import type { RunReport } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import type { Row, XmlNode } from "@gristmill/parsers";

/**
 * What the sink receives, and the only thing deciding what a valid row is.
 * Shared by every example: the schema describes a Product, not a feed, so CSV
 * and XML reuse it and differ only in their `normalize`.
 *
 * Zod satisfies Standard Schema out of the box, and the pipeline only calls
 * `~standard` — Valibot, ArkType or TypeBox+Ajv drop in unchanged. `pnpm
 * bench:validators` says the choice barely matters; pick the one that reads well.
 *
 * No z.coerce and no transforms: this only asserts, @gristmill/coerce parses.
 */
export const productSchema = z.object({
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
  /** Repeated in the feed: n columns in CSV, n tags in XML, one array here. */
  images: z.array(z.string().min(1)).min(1),
});

/**
 * "1 299,00 zł" -> 129900, "Ikke på lager" -> "out_of_stock". A value that won't
 * coerce becomes undefined and the schema rejects the row, so this never needs
 * error handling of its own. Note what is *not* here: `Number(row.stock)` turns
 * an empty column into 0, and a feed missing a field is not one selling nothing.
 *
 * CSV has no repetition, so the three image links arrive as img_0..img_2 —
 * exactly what a real CSV export of a nested feed looks like.
 */
export const csvProduct = (row: Row) => ({
  id: row.id,
  title: row.title,
  priceMinor: coerceMoney(row.price, { currency: row.currency })?.minor,
  currency: row.currency,
  stock: coerceInt(row.stock),
  availability: coerceStock(row.availability),
  updatedAt: coerceDate(row.updatedAt),
  images: [row.img_0, row.img_1, row.img_2].filter(Boolean),
});

// Every XmlNode value is optional by construction, so narrowing is the caller's
// job. A wrong guess becomes undefined and the schema rejects the row.
const text = (v: XmlNode[string] | undefined): string | undefined =>
  typeof v === "string" ? v : undefined;
const list = (v: XmlNode[string] | undefined): string[] =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];

/** The same Product out of the nested shape. Only the reads differ. */
export const xmlProduct = (row: XmlNode) => {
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
};

export function summarize(report: RunReport, kept: number): void {
  console.log(
    `\n${report.rows.toLocaleString()} rows read, ${kept.toLocaleString()} kept,` +
      ` ${report.issues.rows} rejected`,
  );
  console.log("why rejected:", report.issues.byPath);
  console.log("first rejects:", report.issues.sample.slice(0, 2));
}
