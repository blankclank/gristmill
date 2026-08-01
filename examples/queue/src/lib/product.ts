// This example's own copy, trimmed to the CSV feed it reads. See lib/fixture.ts for why.

import { z } from "zod";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import type { Row } from "@gristmill/parsers";

/** No z.coerce and no transforms: this only asserts, @gristmill/coerce parses. */
export const productSchema = z.object({
  id: z.string().min(1),
  title: z.string().min(1),
  /** Minor units. Never a float. */
  priceMinor: z.int().positive(),
  currency: z.string().length(3, "not an ISO 4217 code"),
  stock: z.int().nonnegative(),
  availability: z.enum(["in_stock", "out_of_stock", "preorder", "backorder"]),
  /** Epoch milliseconds. */
  updatedAt: z.number(),
  images: z.array(z.string().min(1)).min(1),
});

export type Product = z.output<typeof productSchema>;

/** A value that won't coerce becomes undefined and the schema rejects the row; `Number()` would make it 0. */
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
