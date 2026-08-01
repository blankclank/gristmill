// Stream mechanics: shape of a clean document, and the knobs that govern how
// its bytes arrive. Per-tier damage contracts are defects.test.ts; the HTTP
// surface is server.test.ts.

import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceDate, coerceInt, coerceMoney } from "@gristmill/coerce";
import { feed } from "./stream.ts";
import { feedText } from "./testing.ts";
import { defaultSchema } from "./schema.ts";

const COLUMNS = defaultSchema().map((f) => f.name);

test("csv: header + row count, deterministic", async () => {
  const a = await feedText({ rows: 50 });
  const b = await feedText({ rows: 50 });
  assert.equal(a, b);
  const lines = a.trimEnd().split("\n");
  assert.equal(lines[0], COLUMNS.join(","));
  assert.equal(lines.length, 51);
  assert.ok(a.includes('""')); // fields with quotes got escaped
});

test("seed and from change output", async () => {
  assert.notEqual(await feedText({ rows: 5, seed: 2 }), await feedText({ rows: 5, seed: 3 }));
  assert.ok((await feedText({ rows: 5, from: 10 })).includes("p-10"));
});

test("json / jsonl / xml parse back", async () => {
  const json = JSON.parse(await feedText({ rows: 20, format: "json" }));
  assert.equal(json.items.length, 20);

  const jsonl = (await feedText({ rows: 20, format: "jsonl" })).trimEnd().split("\n");
  assert.equal(jsonl.length, 20);
  assert.equal(JSON.parse(jsonl[19]!).id, "p-19");

  const xml = await feedText({ rows: 20, format: "xml" });
  assert.equal(xml.match(/<\/item>/g)?.length, 20);
  assert.ok(xml.endsWith("</feed>\n"));
  assert.ok(!xml.includes("<most>")); // escaped
});

test("bytes target and chunk size", async () => {
  const n = Buffer.byteLength(await feedText({ bytes: 200_000, chunk: 4096 }));
  assert.ok(n >= 200_000, `${n} bytes`);
  assert.ok(n < 200_000 + 4096 + 1024, `${n} bytes`);
});

// That the document survives `bad` is defects.test.ts, per format. What is
// asserted here is the coercion contract on the default schema: a row goes bad
// whole, so every kind in it fails to read, and only some rows are picked.
test("a bad row is bad in every field, and not every row is bad", async () => {
  const jsonl = (await feedText({ rows: 500, bad: 0.2, format: "jsonl" })).trimEnd().split("\n");
  const parsed = jsonl.map((l) => JSON.parse(l));
  const invalid = parsed.filter((p) => coerceMoney(p.price, { currency: p.currency }) === null);
  assert.ok(invalid.length > 50, `${invalid.length} invalid rows`);
  assert.ok(invalid.length < 450, `${invalid.length} invalid rows`);
  assert.equal(parsed.filter((p) => coerceInt(p.stock) === undefined).length, invalid.length);
  assert.equal(parsed.filter((p) => coerceDate(p.updatedAt) === undefined).length, invalid.length);
});

test("bps throttles", async () => {
  const t = Date.now();
  await feedText({ bytes: 40_000, bps: 100_000, chunk: 8192 });
  assert.ok(Date.now() - t > 250);
});

test("abortAt errors the stream", async () => {
  const s = feed({ rows: 100_000, abortAt: 10_000, chunk: 4096 });
  await assert.rejects(async () => { for await (const _ of s); }, /abort/);
});

// A one-row feed is otherwise instant, so the elapsed time is the delay.
test("ttfb delays the first byte", async () => {
  const t = Date.now();
  await feedText({ rows: 1, ttfb: 200 });
  assert.ok(Date.now() - t > 150, `${Date.now() - t}ms`);
});
