// The lesson of these examples: one Product per store, one normalize per feed
// shape. Both shapes live here so the claim is diffable — same fields, same
// output, everything that differs between a flat feed and a nested one below a
// `normalize`.

import { z } from "zod";
import type { RunReport } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import type { Row } from "@gristmill/parsers";

/**
 * The pipeline only calls `~standard`, so Valibot, ArkType or TypeBox+Ajv drop
 * in unchanged — `pnpm bench:validators` says the choice barely matters.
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
  /** Rejecting "unknown" is this importer's policy, not the coercer's. */
  availability: z.enum(["in_stock", "out_of_stock", "preorder", "backorder"]),
  /** Epoch milliseconds. z.number() already rejects NaN and Infinity in v4. */
  updatedAt: z.number(),
  images: z.array(z.string().min(1)).min(1),
});

/**
 * "1 299,00 zł" -> 129900. A value that won't coerce becomes undefined and the
 * schema rejects the row. Note what is *not* here: `Number(row.stock)` turns an
 * empty column into 0, and a feed missing a field is not one selling nothing.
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

// Every value of a nested row is optional by construction, so narrowing is the
// caller's job. A wrong guess becomes undefined and the row is rejected.
const text = (v: unknown): string | undefined => (typeof v === "string" ? v : undefined);
const list = (v: unknown): string[] =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : [];

/**
 * XML and JSON both arrive nested, with repeated fields already collapsed to an
 * array — so they share one normalize rather than having one each. That is the
 * finding, not a shortcut: what differs between those two feeds is the parser,
 * and it stops at the parser. `XmlNode` and `JsonRow` are both this shape.
 */
export const nestedProduct = (row: Record<string, unknown>) => {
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
