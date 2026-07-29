import { z } from "zod";
import type { RunReport } from "@gristmill/core";

/**
 * What the sink receives, and the only thing that decides what a valid row is.
 * Shared by every example on purpose: the schema describes a Product, not a
 * feed, so CSV and XML reuse it and differ only in their `normalize`.
 *
 * Zod because it satisfies Standard Schema out of the box — the pipeline never
 * imports it, it only calls `~standard`, so Valibot, ArkType or TypeBox+Ajv
 * drop in here unchanged. packages/bench says the choice barely matters: on
 * JavaScriptCore every compiled validator lands within 2x and validation is a
 * few percent of a run, so pick the one that reads well.
 *
 * No z.coerce and no transforms — this only asserts, @gristmill/coerce does the
 * parsing. A schema transform is the convenient way to read money and the slow
 * one, and it would tie this file to one feed's spelling.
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

export function summarize(report: RunReport, kept: number): void {
  console.log(
    `\n${report.rows.toLocaleString()} rows read, ${kept.toLocaleString()} kept,` +
      ` ${report.issues.rows} rejected`,
  );
  console.log("why rejected:", report.issues.byPath);
  console.log("first rejects:", report.issues.sample.slice(0, 2));
}
