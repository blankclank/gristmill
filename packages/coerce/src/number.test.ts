import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceInt } from "./number.ts";

test("the holes Number() leaves open", () => {
  // Every one of these is 0 under `Number`, and `Number.isInteger(0)` is true —
  // so a missing column validates as "0 in stock" instead of failing the row.
  assert.equal(coerceInt(""), undefined);
  assert.equal(coerceInt("   "), undefined);
  assert.equal(coerceInt(null), undefined);
  assert.equal(coerceInt(undefined), undefined);
  // And these are numbers no feed ever meant to send.
  assert.equal(coerceInt("0x10"), undefined); // Number -> 16
  assert.equal(coerceInt("1e3"), undefined); // Number -> 1000
  assert.equal(coerceInt("Infinity"), undefined);
});

test("grouped thousands", () => {
  assert.equal(coerceInt("1 234"), 1234);
  assert.equal(coerceInt("1 234"), 1234); // NBSP
  assert.equal(coerceInt("1'234"), 1234); // de-CH
  assert.equal(coerceInt("1,234"), 1234);
  assert.equal(coerceInt("1.234"), 1234);
  assert.equal(coerceInt("1.234.567"), 1234567);
});

test("a fractional part is only an integer when it is zeros", () => {
  assert.equal(coerceInt("12.00"), 12);
  assert.equal(coerceInt("12,0"), 12);
  assert.equal(coerceInt("12.5"), undefined); // never silently truncates
  assert.equal(coerceInt("12.50"), undefined);
});

test("plain integers, signs, and numbers", () => {
  assert.equal(coerceInt("0"), 0);
  assert.equal(coerceInt("42"), 42);
  assert.equal(coerceInt("-7"), -7);
  assert.equal(coerceInt("+7"), 7);
  assert.equal(coerceInt("-1 234"), -1234);
  assert.equal(coerceInt(42), 42);
  assert.equal(coerceInt(42.5), undefined);
  assert.equal(coerceInt(NaN), undefined);
});

test("junk", () => {
  assert.equal(coerceInt("TWO"), undefined); // what the fixture injects
  assert.equal(coerceInt("12 units"), undefined);
  assert.equal(coerceInt("n/a"), undefined);
  assert.equal(coerceInt("1.2.3"), undefined);
});
