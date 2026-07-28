import { expect, test } from "bun:test";
import { coerceStock } from "./stock.ts";

test("one status, however the feed spells it", () => {
  for (const s of ["in_stock", "In Stock", "IN-STOCK", "instock", "available", "yes", "true"]) {
    expect(coerceStock(s)).toBe("in_stock");
  }
  for (const s of ["out_of_stock", "Out Of Stock", "sold out", "unavailable", "no", "false"]) {
    expect(coerceStock(s)).toBe("out_of_stock");
  }
});

test("the merchant's language, not ours", () => {
  expect(coerceStock("på lager")).toBe("in_stock"); // da
  expect(coerceStock("Ikke på lager")).toBe("out_of_stock");
  expect(coerceStock("auf Lager")).toBe("in_stock"); // de
  expect(coerceStock("ausverkauft")).toBe("out_of_stock");
  expect(coerceStock("dostępny")).toBe("in_stock"); // pl
  expect(coerceStock("en stock")).toBe("in_stock"); // fr
  expect(coerceStock("rupture de stock")).toBe("out_of_stock");
});

test("a quantity column doubles as an availability column", () => {
  expect(coerceStock("12")).toBe("in_stock");
  expect(coerceStock("0")).toBe("out_of_stock");
  expect(coerceStock("-3")).toBe("out_of_stock");
  expect(coerceStock(12)).toBe("in_stock");
  expect(coerceStock(0)).toBe("out_of_stock");
  // Grouped, because a merchant with over 999 units is not out of stock. These
  // read as the *word* "1234" if the noise strip runs before the number does.
  expect(coerceStock("1 234")).toBe("in_stock");
  expect(coerceStock("1,234")).toBe("in_stock");
  expect(coerceStock("12.0")).toBe("in_stock");
});

test("neither in stock nor out of it", () => {
  expect(coerceStock("preorder")).toBe("preorder");
  expect(coerceStock("back-order")).toBe("backorder");
  expect(coerceStock("Vorbestellung")).toBe("preorder");
});

test("absent is not the same as no", () => {
  expect(coerceStock("")).toBe("unknown");
  expect(coerceStock("   ")).toBe("unknown");
  expect(coerceStock(null)).toBe("unknown");
  expect(coerceStock(undefined)).toBe("unknown");
  expect(coerceStock("maybe")).toBe("unknown"); // what the fixture injects
  expect(coerceStock(NaN)).toBe("unknown");
});

test("feed values are untrusted keys", () => {
  // A plain object would hand back Object.prototype.constructor here.
  expect(coerceStock("constructor")).toBe("unknown");
  expect(coerceStock("toString")).toBe("unknown");
  expect(coerceStock("__proto__")).toBe("unknown");
});

test("booleans, for parsers that already coerced", () => {
  expect(coerceStock(true)).toBe("in_stock");
  expect(coerceStock(false)).toBe("out_of_stock");
});
