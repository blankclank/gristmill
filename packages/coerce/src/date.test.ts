import { expect, test } from "bun:test";
import { coerceDate } from "./date.ts";

const iso = (ms: number | undefined) => (ms === undefined ? undefined : new Date(ms).toISOString());

test("ISO 8601, with and without a time", () => {
  expect(iso(coerceDate("2024-01-15"))).toBe("2024-01-15T00:00:00.000Z");
  expect(iso(coerceDate("2024-01-15T10:30:00Z"))).toBe("2024-01-15T10:30:00.000Z");
  expect(iso(coerceDate("2024-01-15T10:30:00.500Z"))).toBe("2024-01-15T10:30:00.500Z");
  expect(iso(coerceDate("2024-01-15 10:30"))).toBe("2024-01-15T10:30:00.000Z");
});

test("no zone means UTC, never the host's zone", () => {
  // The same feed must import identically in Warsaw and in San Francisco.
  expect(iso(coerceDate("2024-01-15T10:00:00"))).toBe("2024-01-15T10:00:00.000Z");
  expect(iso(coerceDate("2024-01-15T10:00:00+01:00"))).toBe("2024-01-15T09:00:00.000Z");
  expect(iso(coerceDate("2024-01-15T10:00:00+0100"))).toBe("2024-01-15T09:00:00.000Z");
});

test("Merchant Center availability windows take the start", () => {
  expect(iso(coerceDate("2016-02-24T11:07+0100 / 2016-02-29T23:07+0100"))).toBe(
    "2016-02-24T10:07:00.000Z",
  );
});

test("epoch, in whichever unit the feed picked", () => {
  expect(iso(coerceDate("1750000000"))).toBe("2025-06-15T15:06:40.000Z");
  expect(iso(coerceDate("1750000000000"))).toBe("2025-06-15T15:06:40.000Z");
  // The unit comes from the digits, never from the argument's type.
  expect(coerceDate(1_750_000_000_000)).toBe(1_750_000_000_000);
  expect(coerceDate(1_750_000_000)).toBe(1_750_000_000_000);
});

test("junk, and shapes Date.parse would accept but a feed shouldn't", () => {
  expect(coerceDate("not-a-date")).toBeUndefined(); // what the fixture injects
  expect(coerceDate("soon")).toBeUndefined();
  expect(coerceDate("")).toBeUndefined();
  expect(coerceDate(null)).toBeUndefined();
  expect(coerceDate("March 5 2024")).toBeUndefined(); // engine-dependent
  expect(coerceDate("2024-13-45")).toBeUndefined(); // ISO-shaped, not a date
  expect(coerceDate(NaN)).toBeUndefined();
});
