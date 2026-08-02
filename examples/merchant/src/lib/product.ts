// One Product, and what has to be true of it. The fields are the ones a Google Merchant feed
// is imported for downstream; the rules are the ones the importer this was adapted from
// enforces — its `GoogleMerchantExtractionSchema` plus the mapper that reads the result.
//
// Assertions only. Nothing here coerces, trims or maps a synonym: `normalize.ts` does that,
// and a value it could not make sense of arrives as-is so that the rejection names it.

import { z } from "zod";

/** The types the importer files an attribute under. A value it cannot place is dropped. */
export const ATTRIBUTES = [
  "google_category",
  "category",
  "color",
  "gender",
  "size",
  "size_system",
  "size_type",
  "material",
  "pattern",
  "age_group",
] as const;

export const STOCK = ["in_stock", "out_of_stock", "preorder", "backorder", "unknown"] as const;

/** GTIN-8/12/13/14 mod-10, or ISBN-10 mod-11. Wrong check digit, wrong product. */
export function hasValidCheckDigit(value: string): boolean {
  if (/^\d{8}$|^\d{12,14}$/.test(value)) {
    const digits = [...value].map(Number);
    const check = digits.pop()!;
    const sum = digits
      .reverse()
      .reduce((total, digit, i) => total + digit * (i % 2 === 0 ? 3 : 1), 0);
    return (10 - (sum % 10)) % 10 === check;
  }
  if (/^\d{9}[\dXx]$/.test(value)) {
    return (
      [...value.toUpperCase()].reduce(
        (total, digit, i) => total + (digit === "X" ? 10 : Number(digit)) * (10 - i),
        0,
      ) %
        11 ===
      0
    );
  }
  return false;
}

export const productSchema = z.object({
  /** Truncated by `normalize`, so a row that trips this has a title the truncation missed. */
  title: z.string().min(1).max(500),
  originalUrl: z.url(),
  /** The primary image is required; the additional ones are not, and drop out silently. */
  imageUrls: z.array(z.url()).min(1),

  /** Major units, as the importer carries them: 449.95, not 44995. Both halves or neither. */
  priceAmount: z.number().positive(),
  priceCurrency: z.string().length(3, "not an ISO 4217 code"),
  salePriceAmount: z.number().positive().nullable(),
  shippingPriceAmount: z.number().nonnegative().nullable(),

  stockStatus: z.enum(STOCK),
  availabilityDate: z.string().nullable(),

  description: z.string().max(5000).nullable(),
  brand: z.string().max(255).nullable(),
  condition: z.enum(["new", "refurbished", "used"]).nullable(),
  ageGroup: z.enum(["newborn", "infant", "toddler", "kids", "adult"]).nullable(),

  identifiers: z.object({
    /** Present but unreadable is a rejection, not a shrug: a wrong GTIN is a wrong product. */
    gtin: z.string().max(100).refine(hasValidCheckDigit, "GTIN failed checksum").nullable(),
    mpn: z.string().max(100).nullable(),
    itemGroupId: z.string().max(100).nullable(),
  }),

  attributes: z.array(z.object({ type: z.enum(ATTRIBUTES), value: z.string().min(1).max(255) })),

  feedId: z.string().min(1),
  isAdult: z.boolean().nullable(),
});

export type Product = z.infer<typeof productSchema>;

/** What the importer knows about the feed rather than the row. */
export type ImportInformation = {
  feedId: string;
  isAdult: boolean;
  /** Required, not optional: the published event types it required, and an absent one would
   * drop out of the envelope on `JSON.stringify` rather than fail anywhere. */
  countryCode: string;
};
