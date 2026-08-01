import { gunzipSync } from "node:zlib";
import { test } from "node:test";
import assert from "node:assert/strict";
import { feed } from "./stream.ts";
import { feedText } from "./testing.ts";
import { handle } from "./server.ts";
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

test("bad rows fail validation but keep the document parseable", async () => {
  const jsonl = (await feedText({ rows: 500, bad: 0.2, format: "jsonl" })).trimEnd().split("\n");
  const parsed = jsonl.map((l) => JSON.parse(l)); // every line still valid JSON
  // Each kind supplies its own bad value: prices "n/a", numerics "TWO", dates "not-a-date".
  const invalid = parsed.filter((p) => p.price === "n/a").length;
  assert.ok(invalid > 50, `${invalid} invalid rows`);
  assert.equal(parsed.filter((p) => p.stock === "TWO").length, invalid);
  assert.equal(parsed.filter((p) => p.updatedAt === "not-a-date").length, invalid);
  assert.ok(invalid < 450, `${invalid} invalid rows`);

  const json = JSON.parse(await feedText({ rows: 500, bad: 0.2, format: "json" }));
  assert.equal(json.items.length, 500);

  const xml = await feedText({ rows: 500, bad: 0.2, format: "xml" });
  assert.equal(xml.match(/<item>/g)?.length, 500);
  assert.equal(xml.match(/<\/item>/g)?.length, 500); // no unclosed tags
  assert.ok(xml.endsWith("</feed>\n"));

  const csv = (await feedText({ rows: 500, bad: 0.2 })).trimEnd().split("\n");
  assert.equal(csv.length, 501); // one line per row, no quote swallowing

  // deterministic
  assert.equal(await feedText({ rows: 500, bad: 0.2, format: "xml" }), xml);
});

test("broken rows are structurally corrupt", async () => {
  const xml = await feedText({ rows: 500, broken: 0.02, format: "xml" });
  const opens = xml.match(/<item>/g)!.length;
  assert.ok(xml.match(/<\/item>/g)!.length < opens);

  const jsonl = (await feedText({ rows: 500, broken: 0.02, format: "jsonl" })).trimEnd().split("\n");
  assert.ok(jsonl.some((l) => { try { JSON.parse(l); return false; } catch { return true; } }));
});

test("bad and broken pick different rows", async () => {
  assert.notEqual(
    await feedText({ rows: 200, bad: 0.5, format: "jsonl" }),
    await feedText({ rows: 200, broken: 0.5, format: "jsonl" }),
  );
});

test("bps throttles", async () => {
  const t = Date.now();
  await feedText({ bytes: 40_000, bps: 100_000, chunk: 8192 });
  assert.ok(Date.now() - t > 250);
});

test("abortAt errors the stream", async () => {
  const r = feed({ rows: 100_000, abortAt: 10_000, chunk: 4096 }).getReader();
  await assert.rejects((async () => { for (;;) if ((await r.read()).done) break; })(), /abort/);
});

test("server: params, gzip, errors", async () => {
  const res = handle(new Request("http://x/feed?rows=10&format=tsv"));
  assert.ok(res.headers.get("content-type")!.startsWith("text/tab-separated-values"));
  assert.equal((await res.text()).trimEnd().split("\n").length, 11);

  // An object, not an encoding: content-encoding here would make fetch undo the
  // compression in transit and the caller would never see a gzip byte.
  const gz = handle(new Request("http://x/feed?rows=10&gzip=1"));
  assert.equal(gz.headers.get("content-encoding"), null);
  assert.equal(gz.headers.get("content-type"), "application/gzip");
  assert.match(gz.headers.get("content-disposition")!, /feed\.csv\.gz/);
  const raw = new Uint8Array(await gz.arrayBuffer());
  assert.deepEqual([raw[0], raw[1]], [0x1f, 0x8b]);
  assert.ok(new TextDecoder().decode(gunzipSync(raw)).includes("p-9"));

  const enc = handle(new Request("http://x/feed?rows=10&gzip=transport"));
  assert.equal(enc.headers.get("content-encoding"), "gzip");
  assert.ok(enc.headers.get("content-type")!.startsWith("text/csv"));

  assert.equal(handle(new Request("http://x/feed?format=dsv")).status, 400);
  assert.equal(handle(new Request("http://x/feed?status=503")).status, 503);
  assert.equal(handle(new Request("http://x/nope")).status, 404);
});
