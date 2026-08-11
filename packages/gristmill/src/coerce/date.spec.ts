import assert from "node:assert/strict";
import { test } from "vitest";
import { coerceDate } from "./date.ts";

const iso = (ms: number | undefined) =>
	ms === undefined ? undefined : new Date(ms).toISOString();

test("ISO 8601, with and without a time", () => {
	assert.equal(iso(coerceDate("2024-01-15")), "2024-01-15T00:00:00.000Z");
	assert.equal(
		iso(coerceDate("2024-01-15T10:30:00Z")),
		"2024-01-15T10:30:00.000Z",
	);
	assert.equal(
		iso(coerceDate("2024-01-15T10:30:00.500Z")),
		"2024-01-15T10:30:00.500Z",
	);
	assert.equal(iso(coerceDate("2024-01-15 10:30")), "2024-01-15T10:30:00.000Z");
});

test("no zone means UTC, never the host's zone", () => {
	// The same feed must import identically in Warsaw and in San Francisco.
	assert.equal(
		iso(coerceDate("2024-01-15T10:00:00")),
		"2024-01-15T10:00:00.000Z",
	);
	assert.equal(
		iso(coerceDate("2024-01-15T10:00:00+01:00")),
		"2024-01-15T09:00:00.000Z",
	);
	assert.equal(
		iso(coerceDate("2024-01-15T10:00:00+0100")),
		"2024-01-15T09:00:00.000Z",
	);
});

test("Merchant Center availability windows take the start", () => {
	assert.equal(
		iso(coerceDate("2016-02-24T11:07+0100 / 2016-02-29T23:07+0100")),
		"2016-02-24T10:07:00.000Z",
	);
});

test("epoch, in whichever unit the feed picked", () => {
	assert.equal(iso(coerceDate("1750000000")), "2025-06-15T15:06:40.000Z");
	assert.equal(iso(coerceDate("1750000000000")), "2025-06-15T15:06:40.000Z");
	// The unit comes from the digits, never from the argument's type.
	assert.equal(coerceDate(1_750_000_000_000), 1_750_000_000_000);
	assert.equal(coerceDate(1_750_000_000), 1_750_000_000_000);
});

test("junk, and shapes Date.parse would accept but a feed shouldn't", () => {
	assert.equal(coerceDate("not-a-date"), undefined); // what the fixture injects
	assert.equal(coerceDate("soon"), undefined);
	assert.equal(coerceDate(""), undefined);
	assert.equal(coerceDate(null), undefined);
	assert.equal(coerceDate("March 5 2024"), undefined); // engine-dependent
	assert.equal(coerceDate("2024-13-45"), undefined); // ISO-shaped, not a date
	assert.equal(coerceDate(NaN), undefined);
});
