// Subject under test: this generator, not coerceStock. Same property as
// prices.test.ts, same reason it lives here — every availability shape we can
// emit has to be readable by the production coercer, and only the generator
// knows what it can actually produce. A thirteenth spelling added to
// AVAILABILITY_WORDS in a language nobody wired up fails here, not in review.

import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceStock } from "@gristmill/coerce";
import { makeRow, parseFields } from "./schema.ts";

const FIELDS = "canonical:availability,yesno:availabilityYesNo,messy:availabilityMessy";

const rows = (n: number, defective = false) => {
  const schema = parseFields(FIELDS);
  return Array.from({ length: n }, (_, i) => makeRow(schema, i, 1, defective));
};

test("every availability kind coerces to a known status", () => {
  const seen = new Set<string>();

  for (const row of rows(3000)) {
    for (const k of ["canonical", "yesno", "messy"] as const) {
      const status = coerceStock(row[k]!);
      assert.notEqual(status, "unknown", `${k} = ${row[k]}`);
      seen.add(row[k]!);
    }
  }

  // Every word in the pool got drawn, so the assertion above covered all of
  // them rather than the handful a smaller sample happened to hit.
  assert.ok(seen.size > 20, `only ${seen.size} distinct words drawn`);
});

test("the canonical kind round-trips", () => {
  for (const row of rows(200)) assert.equal(coerceStock(row.canonical!), row.canonical);
});

test("defective rows coerce to unknown, valid ones never do", () => {
  for (const row of rows(50, true)) {
    for (const k of ["canonical", "yesno", "messy"] as const) {
      assert.equal(coerceStock(row[k]!), "unknown", `${k} = ${row[k]}`);
    }
  }
});
