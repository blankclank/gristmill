import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceStock } from "./stock.ts";

test("one status, however the feed spells it", () => {
  for (const s of ["in_stock", "In Stock", "IN-STOCK", "instock", "available", "yes", "true"]) {
    assert.equal(coerceStock(s), "in_stock");
  }
  for (const s of ["out_of_stock", "Out Of Stock", "sold out", "unavailable", "no", "false"]) {
    assert.equal(coerceStock(s), "out_of_stock");
  }
});

test("the merchant's language, not ours", () => {
  assert.equal(coerceStock("på lager"), "in_stock"); // da
  assert.equal(coerceStock("Ikke på lager"), "out_of_stock");
  assert.equal(coerceStock("auf Lager"), "in_stock"); // de
  assert.equal(coerceStock("ausverkauft"), "out_of_stock");
  assert.equal(coerceStock("dostępny"), "in_stock"); // pl
  assert.equal(coerceStock("en stock"), "in_stock"); // fr
  assert.equal(coerceStock("rupture de stock"), "out_of_stock");
});

test("a quantity column doubles as an availability column", () => {
  assert.equal(coerceStock("12"), "in_stock");
  assert.equal(coerceStock("0"), "out_of_stock");
  assert.equal(coerceStock("-3"), "out_of_stock");
  assert.equal(coerceStock(12), "in_stock");
  assert.equal(coerceStock(0), "out_of_stock");
  // Grouped, because a merchant with over 999 units is not out of stock. These
  // read as the *word* "1234" if the noise strip runs before the number does.
  assert.equal(coerceStock("1 234"), "in_stock");
  assert.equal(coerceStock("1,234"), "in_stock");
  assert.equal(coerceStock("12.0"), "in_stock");
});

test("neither in stock nor out of it", () => {
  assert.equal(coerceStock("preorder"), "preorder");
  assert.equal(coerceStock("back-order"), "backorder");
  assert.equal(coerceStock("Vorbestellung"), "preorder");
});

test("absent is not the same as no", () => {
  assert.equal(coerceStock(""), "unknown");
  assert.equal(coerceStock("   "), "unknown");
  assert.equal(coerceStock(null), "unknown");
  assert.equal(coerceStock(undefined), "unknown");
  assert.equal(coerceStock("maybe"), "unknown"); // what the fixture injects
  assert.equal(coerceStock(NaN), "unknown");
});

test("feed values are untrusted keys", () => {
  // A plain object would hand back Object.prototype.constructor here.
  assert.equal(coerceStock("constructor"), "unknown");
  assert.equal(coerceStock("toString"), "unknown");
  assert.equal(coerceStock("__proto__"), "unknown");
});

test("booleans, for parsers that already coerced", () => {
  assert.equal(coerceStock(true), "in_stock");
  assert.equal(coerceStock(false), "out_of_stock");
});
