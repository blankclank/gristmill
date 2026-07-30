// Subject under test: this generator, not coerceMoney.
//
// The property is "every money shape we can emit is readable by the production
// coercer" — which is what makes the generated data realistic rather than merely
// plausible. It catches the regression coerce.test.ts structurally cannot: a new
// price kind, or a new locale (Switzerland groups with apostrophes: 1'299.00),
// that the coercer has never seen. Those literals only know what was written by
// hand on the day; this knows what the generator can actually produce.
//
// It lives here because fixtures depends on @gristmill/coerce. The reverse would
// be a cycle, and the failing subject would still be this generator.

import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceMoney } from "@gristmill/coerce";
import { makeRow, parseFields, PRESETS } from "./schema.ts";

const rows = (n: number, fields: string) => {
  const schema = parseFields(fields);
  return Array.from({ length: n }, (_, i) => makeRow(schema, i, 1));
};

const PRICE_KINDS = ["dot", "comma", "spaced", "iso", "pre", "post", "messy"] as const;

test("every price kind coerces to a positive amount", () => {
  for (const row of rows(2000, PRESETS.prices)) {
    for (const k of PRICE_KINDS) {
      const m = coerceMoney(row[k]!, { currency: row.currency });
      assert.notEqual(m, null, `${k} = ${row[k]}`);
      assert.ok(m!.minor > 0, `${k} = ${row[k]}`);
    }
    assert.ok(coerceMoney(row.cents!, { minorUnits: true })!.minor > 0);
  }
});

test("priceIso round-trips exactly — its format is unambiguous", () => {
  for (const row of rows(2000, PRESETS.prices)) {
    const [value, code] = row.iso!.split(" ");
    const m = coerceMoney(row.iso!)!;
    assert.equal(m.currency, code!);
    assert.equal(m.minor, Math.round(Number(value) * (code === "JPY" ? 1 : 100)));
  }
});

test("JPY never gains two decimal places", () => {
  const jp = rows(3000, PRESETS.prices).filter((r) => r.currency === "JPY");
  assert.ok(jp.length > 100, `only ${jp.length} JPY rows drawn`);

  for (const row of jp) {
    // ¥308,486 is 308486 minor units, not 30,848,600.
    const post = coerceMoney(row.post!)!;
    assert.equal(post.currency, "JPY");
    assert.equal(post.minor, Number(row.post!.replace(/\D/g, "")));
    assert.equal(coerceMoney(row.iso!)!.minor, Number(row.iso!.split(" ")[0]));
  }
});

test("the locale rendering coerces in every country in the pool", () => {
  const seen = new Set<string>();

  for (const row of rows(3000, "countryCode,currency,loc:priceLocale")) {
    seen.add(row.countryCode!);
    const m = coerceMoney(row.loc!);
    assert.notEqual(m, null, `${row.countryCode} ${row.loc}`);
    // Digits in, digits out — coercion must not invent or lose any. Compared as
    // numbers because "$0.06" -> "006" -> 6.
    assert.equal(m!.minor, Number(row.loc!.replace(/\D/g, "")));
  }
  // Exact, on purpose: adding a locale should fail here until someone confirms
  // the coercer can read the way that country writes money.
  assert.equal(seen.size, 6);
});

test("defective prices coerce to null, valid ones never do", () => {
  const schema = parseFields("price:priceLocale");
  for (let i = 0; i < 200; i++) {
    assert.equal(coerceMoney(makeRow(schema, i, 1, true).price!), null);
    assert.notEqual(coerceMoney(makeRow(schema, i, 1).price!), null);
  }
});
