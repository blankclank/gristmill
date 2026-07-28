import type { StandardSchemaV1 } from "@standard-schema/spec";

/** What the sink receives. Nothing optional: coercion already happened. */
export type Product = {
  id: string;
  title: string;
  /** Minor units. Never a float — money in a float is a bug waiting for scale. */
  priceMinor: number;
  currency: string;
  stock: number;
};

/**
 * A Standard Schema written by hand, ~30 lines and no dependency.
 *
 * The real choice is TypeBox+Ajv or ArkType, both of which are 20x faster than
 * interpreted Zod on a per-row loop — but they get that speed from runtime
 * codegen benchmarked on V8, and this runs on JavaScriptCore. DESIGN.md says
 * benchmark on Bun before committing to one. Until then the port is what
 * matters: swapping this for any of them touches this file and nothing else.
 */
export const productSchema: StandardSchemaV1<unknown, Product> = {
  "~standard": {
    version: 1,
    vendor: "gristmill-example",
    validate(value) {
      const row = value as Partial<Product>;
      const issues: { message: string; path: [string] }[] = [];

      if (!row.id) issues.push({ message: "required", path: ["id"] });
      if (!row.title) issues.push({ message: "required", path: ["title"] });
      if (typeof row.priceMinor !== "number") {
        issues.push({ message: "unparseable price", path: ["priceMinor"] });
      } else if (row.priceMinor <= 0) {
        issues.push({ message: "must be positive", path: ["priceMinor"] });
      }
      if (!row.currency || row.currency.length !== 3) {
        issues.push({ message: "not an ISO 4217 code", path: ["currency"] });
      }
      if (!Number.isInteger(row.stock)) issues.push({ message: "not an integer", path: ["stock"] });

      // Returned, never thrown: one bad row must not cost a stack trace.
      return issues.length ? { issues } : { value: row as Product };
    },
  },
};
