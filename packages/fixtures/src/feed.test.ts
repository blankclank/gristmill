import { expect, test } from "bun:test";
import { feed } from "./stream.ts";
import { feedText } from "./testing.ts";
import { handle } from "./server.ts";
import { defaultSchema } from "./schema.ts";

const COLUMNS = defaultSchema().map((f) => f.name);

test("csv: header + row count, deterministic", async () => {
  const a = await feedText({ rows: 50 });
  const b = await feedText({ rows: 50 });
  expect(a).toBe(b);
  const lines = a.trimEnd().split("\n");
  expect(lines[0]).toBe(COLUMNS.join(","));
  expect(lines.length).toBe(51);
  expect(a).toContain('""'); // fields with quotes got escaped
});

test("seed and from change output", async () => {
  expect(await feedText({ rows: 5, seed: 2 })).not.toBe(await feedText({ rows: 5, seed: 3 }));
  expect(await feedText({ rows: 5, from: 10 })).toContain("p-10");
});

test("json / jsonl / xml parse back", async () => {
  const json = JSON.parse(await feedText({ rows: 20, format: "json" }));
  expect(json.items.length).toBe(20);

  const jsonl = (await feedText({ rows: 20, format: "jsonl" })).trimEnd().split("\n");
  expect(jsonl.length).toBe(20);
  expect(JSON.parse(jsonl[19]!).id).toBe("p-19");

  const xml = await feedText({ rows: 20, format: "xml" });
  expect(xml.match(/<\/item>/g)?.length).toBe(20);
  expect(xml).toEndWith("</feed>\n");
  expect(xml).not.toContain("<most>"); // escaped
});

test("bytes target and chunk size", async () => {
  const n = Buffer.byteLength(await feedText({ bytes: 200_000, chunk: 4096 }));
  expect(n).toBeGreaterThanOrEqual(200_000);
  expect(n).toBeLessThan(200_000 + 4096 + 1024);
});

test("bad rows fail validation but keep the document parseable", async () => {
  const jsonl = (await feedText({ rows: 500, bad: 0.2, format: "jsonl" })).trimEnd().split("\n");
  const parsed = jsonl.map((l) => JSON.parse(l)); // every line still valid JSON
  // Each kind supplies its own bad value: prices "n/a", numerics "TWO", dates "not-a-date".
  const invalid = parsed.filter((p) => p.price === "n/a").length;
  expect(invalid).toBeGreaterThan(50);
  expect(parsed.filter((p) => p.stock === "TWO").length).toBe(invalid);
  expect(parsed.filter((p) => p.updatedAt === "not-a-date").length).toBe(invalid);
  expect(invalid).toBeLessThan(450);

  const json = JSON.parse(await feedText({ rows: 500, bad: 0.2, format: "json" }));
  expect(json.items.length).toBe(500);

  const xml = await feedText({ rows: 500, bad: 0.2, format: "xml" });
  expect(xml.match(/<item>/g)?.length).toBe(500);
  expect(xml.match(/<\/item>/g)?.length).toBe(500); // no unclosed tags
  expect(xml).toEndWith("</feed>\n");

  const csv = (await feedText({ rows: 500, bad: 0.2 })).trimEnd().split("\n");
  expect(csv.length).toBe(501); // one line per row, no quote swallowing

  // deterministic
  expect(await feedText({ rows: 500, bad: 0.2, format: "xml" })).toBe(xml);
});

test("broken rows are structurally corrupt", async () => {
  const xml = await feedText({ rows: 500, broken: 0.02, format: "xml" });
  const opens = xml.match(/<item>/g)!.length;
  expect(xml.match(/<\/item>/g)!.length).toBeLessThan(opens);

  const jsonl = (await feedText({ rows: 500, broken: 0.02, format: "jsonl" })).trimEnd().split("\n");
  expect(jsonl.some((l) => { try { JSON.parse(l); return false; } catch { return true; } })).toBe(true);
});

test("bad and broken pick different rows", async () => {
  expect(await feedText({ rows: 200, bad: 0.5, format: "jsonl" }))
    .not.toBe(await feedText({ rows: 200, broken: 0.5, format: "jsonl" }));
});

test("bps throttles", async () => {
  const t = Date.now();
  await feedText({ bytes: 40_000, bps: 100_000, chunk: 8192 });
  expect(Date.now() - t).toBeGreaterThan(250);
});

test("abortAt errors the stream", async () => {
  const r = feed({ rows: 100_000, abortAt: 10_000, chunk: 4096 }).getReader();
  await expect((async () => { for (;;) if ((await r.read()).done) break; })()).rejects.toThrow(/abort/);
});

test("server: params, gzip, errors", async () => {
  const res = await handle(new Request("http://x/feed?rows=10&format=tsv"));
  expect(res.headers.get("content-type")).toStartWith("text/tab-separated-values");
  expect((await res.text()).trimEnd().split("\n").length).toBe(11);

  const gz = await handle(new Request("http://x/feed?rows=10&gzip=1"));
  expect(gz.headers.get("content-encoding")).toBe("gzip");
  const raw = new Uint8Array(await gz.arrayBuffer());
  expect(new TextDecoder().decode(Bun.gunzipSync(raw))).toContain("p-9");

  expect(handle(new Request("http://x/feed?format=dsv")).status).toBe(400);
  expect(handle(new Request("http://x/feed?status=503")).status).toBe(503);
  expect(handle(new Request("http://x/nope")).status).toBe(404);
});
