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

import { expect, test } from "bun:test";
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
      expect(m, `${k} = ${row[k]}`).not.toBeNull();
      expect(m!.minor, `${k} = ${row[k]}`).toBeGreaterThan(0);
    }
    expect(coerceMoney(row.cents!, { minorUnits: true })!.minor).toBeGreaterThan(0);
  }
});

test("priceIso round-trips exactly — its format is unambiguous", () => {
  for (const row of rows(2000, PRESETS.prices)) {
    const [value, code] = row.iso!.split(" ");
    const m = coerceMoney(row.iso!)!;
    expect(m.currency).toBe(code!);
    expect(m.minor).toBe(Math.round(Number(value) * (code === "JPY" ? 1 : 100)));
  }
});

test("JPY never gains two decimal places", () => {
  const jp = rows(3000, PRESETS.prices).filter((r) => r.currency === "JPY");
  expect(jp.length).toBeGreaterThan(100);

  for (const row of jp) {
    // ¥308,486 is 308486 minor units, not 30,848,600.
    const post = coerceMoney(row.post!)!;
    expect(post.currency).toBe("JPY");
    expect(post.minor).toBe(Number(row.post!.replace(/\D/g, "")));
    expect(coerceMoney(row.iso!)!.minor).toBe(Number(row.iso!.split(" ")[0]));
  }
});

test("the locale rendering coerces in every country in the pool", () => {
  const seen = new Set<string>();

  for (const row of rows(3000, "countryCode,currency,loc:priceLocale")) {
    seen.add(row.countryCode!);
    const m = coerceMoney(row.loc!);
    expect(m, `${row.countryCode} ${row.loc}`).not.toBeNull();
    // Digits in, digits out — coercion must not invent or lose any. Compared as
    // numbers because "$0.06" -> "006" -> 6.
    expect(m!.minor).toBe(Number(row.loc!.replace(/\D/g, "")));
  }
  // Exact, on purpose: adding a locale should fail here until someone confirms
  // the coercer can read the way that country writes money.
  expect(seen.size).toBe(6);
});

test("defective prices coerce to null, valid ones never do", () => {
  const schema = parseFields("price:priceLocale");
  for (let i = 0; i < 200; i++) {
    expect(coerceMoney(makeRow(schema, i, 1, true).price!)).toBeNull();
    expect(coerceMoney(makeRow(schema, i, 1).price!)).not.toBeNull();
  }
});
