import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceMoney } from "./money.ts";
import { exponentOf, symbolOf } from "./currency.ts";

const minor = (s: string, opts?: Parameters<typeof coerceMoney>[1]) => coerceMoney(s, opts)?.minor;

test("the eight fixture renderings of the same amount", () => {
  // Every one of these is 1299.00 in some feed somewhere.
  assert.equal(minor("1299.00"), 129_900); // priceDot
  assert.equal(minor("1299,00"), 129_900); // priceComma
  assert.equal(minor("1 299,00"), 129_900); // priceSpaced
  assert.equal(minor("1299.00 PLN"), 129_900); // priceIso
  assert.equal(minor("$1,299.00"), 129_900); // priceSymbolPre
  assert.equal(minor("1 299,00 zł"), 129_900); // priceSymbolPost
  assert.equal(minor("1.299,00 €"), 129_900); // priceLocale, de-DE
  assert.equal(minor("129900", { minorUnits: true }), 129_900); // priceCents
});

test("the last separator is the decimal one when both appear", () => {
  assert.equal(minor("1.299,00"), 129_900); // de-DE
  assert.equal(minor("1,299.00"), 129_900); // en-US
  assert.equal(minor("1.234.567,89"), 123_456_789);
  assert.equal(minor("1,234,567.89"), 123_456_789);
});

test("a lone separator with three digits after it is grouping", () => {
  // The genuinely ambiguous case. 1.299 is 1299 in Germany, and a price of
  // 1.299 with three decimals is not a thing in a 2-decimal currency.
  assert.equal(minor("1.299"), 129_900);
  assert.equal(minor("1,299"), 129_900);
  // One or two digits after it is a decimal fraction.
  assert.equal(minor("1.29"), 129);
  assert.equal(minor("1,29"), 129);
  assert.equal(minor("1.5"), 150);
  // Unless the currency actually has three decimals.
  assert.equal(minor("1.299 BHD"), 1299);
  assert.equal(minor("1,299", { currency: "KWD" }), 1299);
});

test("zero-decimal currencies do not get multiplied by 100", () => {
  assert.equal(minor("1515 JPY"), 1515);
  assert.equal(minor("¥308,486"), 308_486);
  assert.equal(minor("308 486 ¥"), 308_486);
  assert.deepEqual(coerceMoney("1515 JPY"), { minor: 1515, currency: "JPY" });
  assert.equal(exponentOf("JPY"), 0);
  assert.equal(exponentOf("KWD"), 3);
  assert.equal(exponentOf("PLN"), 2);
  assert.equal(exponentOf(), 2);
  assert.equal(exponentOf(""), 2); // not "" — falsy is not the same as absent
  assert.equal(exponentOf("XXX"), 2); // unknown code falls back, never NaN
  assert.equal(symbolOf("PLN"), "zł");
  assert.equal(symbolOf("XXX"), undefined);
});

test("currency comes from an ISO code, else a symbol, else the caller", () => {
  assert.equal(coerceMoney("12.99 EUR")?.currency, "EUR");
  assert.equal(coerceMoney("12,99 zł")?.currency, "PLN");
  assert.equal(coerceMoney("£12.99")?.currency, "GBP");
  assert.equal(coerceMoney("12.99")?.currency, undefined);
  assert.equal(coerceMoney("12.99", { currency: "SEK" })?.currency, "SEK");
  // An ISO code in the string beats the caller's guess.
  assert.equal(coerceMoney("12.99 USD", { currency: "SEK" })?.currency, "USD");
});

test("non-breaking spaces are group separators, because real feeds use them", () => {
  assert.equal(minor("1 299,00"), 129_900); // NBSP
  assert.equal(minor("1 299,00"), 129_900); // narrow NBSP
  assert.equal(minor("  12,99  "), 1299);
});

test("negatives and finer-than-currency inputs", () => {
  assert.equal(minor("-12,99"), -1299);
  assert.equal(minor("-1 299,00 zł"), -129_900);
  // Three trailing digits is grouping, so this is twelve thousand, not 13.00.
  assert.equal(minor("12.999"), 1_299_900);
  // Four is unambiguously a fraction, and rounds rather than truncates:
  // dropping the tail of 12.9999 is a worse answer than 13.00.
  assert.equal(minor("12.9999"), 1300);
  assert.equal(minor("12.9949"), 1299);
});

test("garbage returns null instead of throwing", () => {
  // Bad rows are counted, not thrown on — exceptions cost a stack trace each.
  assert.equal(coerceMoney("n/a"), null);
  assert.equal(coerceMoney(""), null);
  assert.equal(coerceMoney(null), null);
  assert.equal(coerceMoney(undefined), null);
  assert.equal(coerceMoney("free"), null);
  assert.equal(coerceMoney("PLN"), null); // currency, no amount
  // "already minor units" plus a decimal point is a contradiction, not a guess.
  assert.equal(coerceMoney("12.99", { minorUnits: true }), null);
});

test("accepts numbers as well as strings", () => {
  assert.equal(minor(12.99 as unknown as string), 1299);
  assert.equal(minor(0 as unknown as string), 0);
});
