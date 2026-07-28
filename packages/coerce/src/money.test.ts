import { expect, test } from "bun:test";
import { coerceMoney } from "./money.ts";
import { exponentOf, symbolOf } from "./currency.ts";

const minor = (s: string, opts?: Parameters<typeof coerceMoney>[1]) => coerceMoney(s, opts)?.minor;

test("the eight fixture renderings of the same amount", () => {
  // Every one of these is 1299.00 in some feed somewhere.
  expect(minor("1299.00")).toBe(129_900); // priceDot
  expect(minor("1299,00")).toBe(129_900); // priceComma
  expect(minor("1 299,00")).toBe(129_900); // priceSpaced
  expect(minor("1299.00 PLN")).toBe(129_900); // priceIso
  expect(minor("$1,299.00")).toBe(129_900); // priceSymbolPre
  expect(minor("1 299,00 zł")).toBe(129_900); // priceSymbolPost
  expect(minor("1.299,00 €")).toBe(129_900); // priceLocale, de-DE
  expect(minor("129900", { minorUnits: true })).toBe(129_900); // priceCents
});

test("the last separator is the decimal one when both appear", () => {
  expect(minor("1.299,00")).toBe(129_900); // de-DE
  expect(minor("1,299.00")).toBe(129_900); // en-US
  expect(minor("1.234.567,89")).toBe(123_456_789);
  expect(minor("1,234,567.89")).toBe(123_456_789);
});

test("a lone separator with three digits after it is grouping", () => {
  // The genuinely ambiguous case. 1.299 is 1299 in Germany, and a price of
  // 1.299 with three decimals is not a thing in a 2-decimal currency.
  expect(minor("1.299")).toBe(129_900);
  expect(minor("1,299")).toBe(129_900);
  // One or two digits after it is a decimal fraction.
  expect(minor("1.29")).toBe(129);
  expect(minor("1,29")).toBe(129);
  expect(minor("1.5")).toBe(150);
  // Unless the currency actually has three decimals.
  expect(minor("1.299 BHD")).toBe(1299);
  expect(minor("1,299", { currency: "KWD" })).toBe(1299);
});

test("zero-decimal currencies do not get multiplied by 100", () => {
  expect(minor("1515 JPY")).toBe(1515);
  expect(minor("¥308,486")).toBe(308_486);
  expect(minor("308 486 ¥")).toBe(308_486);
  expect(coerceMoney("1515 JPY")).toEqual({ minor: 1515, currency: "JPY" });
  expect(exponentOf("JPY")).toBe(0);
  expect(exponentOf("KWD")).toBe(3);
  expect(exponentOf("PLN")).toBe(2);
  expect(exponentOf()).toBe(2);
  expect(exponentOf("")).toBe(2); // not "" — falsy is not the same as absent
  expect(exponentOf("XXX")).toBe(2); // unknown code falls back, never NaN
  expect(symbolOf("PLN")).toBe("zł");
  expect(symbolOf("XXX")).toBeUndefined();
});

test("currency comes from an ISO code, else a symbol, else the caller", () => {
  expect(coerceMoney("12.99 EUR")?.currency).toBe("EUR");
  expect(coerceMoney("12,99 zł")?.currency).toBe("PLN");
  expect(coerceMoney("£12.99")?.currency).toBe("GBP");
  expect(coerceMoney("12.99")?.currency).toBeUndefined();
  expect(coerceMoney("12.99", { currency: "SEK" })?.currency).toBe("SEK");
  // An ISO code in the string beats the caller's guess.
  expect(coerceMoney("12.99 USD", { currency: "SEK" })?.currency).toBe("USD");
});

test("non-breaking spaces are group separators, because real feeds use them", () => {
  expect(minor("1 299,00")).toBe(129_900); // NBSP
  expect(minor("1 299,00")).toBe(129_900); // narrow NBSP
  expect(minor("  12,99  ")).toBe(1299);
});

test("negatives and finer-than-currency inputs", () => {
  expect(minor("-12,99")).toBe(-1299);
  expect(minor("-1 299,00 zł")).toBe(-129_900);
  // Three trailing digits is grouping, so this is twelve thousand, not 13.00.
  expect(minor("12.999")).toBe(1_299_900);
  // Four is unambiguously a fraction, and rounds rather than truncates:
  // dropping the tail of 12.9999 is a worse answer than 13.00.
  expect(minor("12.9999")).toBe(1300);
  expect(minor("12.9949")).toBe(1299);
});

test("garbage returns null instead of throwing", () => {
  // Bad rows are counted, not thrown on — exceptions cost a stack trace each.
  expect(coerceMoney("n/a")).toBeNull();
  expect(coerceMoney("")).toBeNull();
  expect(coerceMoney(null)).toBeNull();
  expect(coerceMoney(undefined)).toBeNull();
  expect(coerceMoney("free")).toBeNull();
  expect(coerceMoney("PLN")).toBeNull(); // currency, no amount
  // "already minor units" plus a decimal point is a contradiction, not a guess.
  expect(coerceMoney("12.99", { minorUnits: true })).toBeNull();
});

test("accepts numbers as well as strings", () => {
  expect(minor(12.99 as unknown as string)).toBe(1299);
  expect(minor(0 as unknown as string)).toBe(0);
});
