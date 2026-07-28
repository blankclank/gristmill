import { expect, test } from "bun:test";
import { coerceInt } from "./number.ts";

test("the holes Number() leaves open", () => {
  // Every one of these is 0 under `Number`, and `Number.isInteger(0)` is true —
  // so a missing column validates as "0 in stock" instead of failing the row.
  expect(coerceInt("")).toBeUndefined();
  expect(coerceInt("   ")).toBeUndefined();
  expect(coerceInt(null)).toBeUndefined();
  expect(coerceInt(undefined)).toBeUndefined();
  // And these are numbers no feed ever meant to send.
  expect(coerceInt("0x10")).toBeUndefined(); // Number -> 16
  expect(coerceInt("1e3")).toBeUndefined(); // Number -> 1000
  expect(coerceInt("Infinity")).toBeUndefined();
});

test("grouped thousands", () => {
  expect(coerceInt("1 234")).toBe(1234);
  expect(coerceInt("1 234")).toBe(1234); // NBSP
  expect(coerceInt("1'234")).toBe(1234); // de-CH
  expect(coerceInt("1,234")).toBe(1234);
  expect(coerceInt("1.234")).toBe(1234);
  expect(coerceInt("1.234.567")).toBe(1234567);
});

test("a fractional part is only an integer when it is zeros", () => {
  expect(coerceInt("12.00")).toBe(12);
  expect(coerceInt("12,0")).toBe(12);
  expect(coerceInt("12.5")).toBeUndefined(); // never silently truncates
  expect(coerceInt("12.50")).toBeUndefined();
});

test("plain integers, signs, and numbers", () => {
  expect(coerceInt("0")).toBe(0);
  expect(coerceInt("42")).toBe(42);
  expect(coerceInt("-7")).toBe(-7);
  expect(coerceInt("+7")).toBe(7);
  expect(coerceInt("-1 234")).toBe(-1234);
  expect(coerceInt(42)).toBe(42);
  expect(coerceInt(42.5)).toBeUndefined();
  expect(coerceInt(NaN)).toBeUndefined();
});

test("junk", () => {
  expect(coerceInt("TWO")).toBeUndefined(); // what the fixture injects
  expect(coerceInt("12 units")).toBeUndefined();
  expect(coerceInt("n/a")).toBeUndefined();
  expect(coerceInt("1.2.3")).toBeUndefined();
});
