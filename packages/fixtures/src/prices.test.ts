// Subject under test: this generator, not coerceMoney. The property is "every
// money shape we can emit is readable by the production coercer" — the
// regression coerce.test.ts structurally cannot catch, since its literals only
// know what was written by hand on the day.
//
// Here rather than in coerce because fixtures depends on @gristmill/coerce.

import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceMoney } from "@gristmill/coerce";
import { makeRow, parseFields, PRESETS } from "./schema.ts";

const rows = (n: number, fields: string) => {
  const schema = parseFields(fields);
  return Array.from({ length: n }, (_, i) => makeRow(schema, i, 1));
};

const PRICE_KINDS = ["dot", "comma", "spaced", "iso", "pre", "post", "messy"] as const;

test("each price kind renders its own shape, whatever the row's locale", () => {
  const r = rows(4, PRESETS.prices)[3]!;
  assert.match(r.dot!, /^\d+([.]\d{2})?$/);
  assert.match(r.comma!, /^\d+([,]\d{2})?$/);
  assert.ok(r.iso!.endsWith(` ${r.currency}`), `${r.iso} / ${r.currency}`);
  assert.match(r.cents!, /^\d+$/);
  // priceSpaced is a fixed shape, independent of the row's locale.
  assert.match(r.spaced!, /^\d{1,3}( \d{3})*(,\d{2})?$/);
});

test("JPY renders without decimals at all", () => {
  const jp = rows(300, "countryCode,iso:priceIso,post:priceSymbolPost,cents:priceCents").filter(
    (r) => r.countryCode === "JP",
  );
  assert.ok(jp.length > 0, "no JP rows drawn");
  for (const r of jp) {
    assert.match(r.iso!, /^\d+ JPY$/); // no fractional part at all
    assert.ok(r.post!.endsWith(" ¥"), r.post);
    assert.match(r.cents!, /^\d+$/);
  }
});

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
    assert.equal(m!.minor, Number(row.loc!.replace(/\D/g, "")));
  }
  // Exact on purpose: adding a locale fails here until someone confirms the
  // coercer reads the way that country writes money.
  assert.equal(seen.size, 6);
});

test("defective prices coerce to null, valid ones never do", () => {
  const schema = parseFields("price:priceLocale");
  for (let i = 0; i < 200; i++) {
    assert.equal(coerceMoney(makeRow(schema, i, 1, true).price!), null);
    assert.notEqual(coerceMoney(makeRow(schema, i, 1).price!), null);
  }
});
