import { afterAll, expect, test } from "bun:test";
import { RangeUnsupported, SourceChanged } from "@gristmill/core";
import { handle } from "@gristmill/fixtures/server";
import { httpSource } from "./http-source.ts";

const server = Bun.serve({ port: 0, idleTimeout: 0, fetch: handle });
afterAll(() => server.stop(true));

const uri = (qs: string) => `${server.url.origin}/feed?${qs}`;
const src = httpSource();

const drain = async (s: ReadableStream<Uint8Array>) =>
  new Uint8Array(await new Response(s).arrayBuffer());

test("stat: sized source advertises ranges", async () => {
  const s = await src.stat({ kind: "http", uri: uri("bytes=100000") });
  expect(s.size).toBe(100_000);
  expect(s.acceptsRanges).toBe(true);
  expect(s.etag).toBeTruthy();
});

test("stat: chunked source reports no size, no ranges", async () => {
  const s = await src.stat({ kind: "http", uri: uri("rows=100") });
  expect(s.size).toBeUndefined();
  expect(s.acceptsRanges).toBe(false);
});

test("open: full read matches the fixture byte count", async () => {
  const body = await drain(await src.open({ kind: "http", uri: uri("bytes=50000") }));
  expect(body.byteLength).toBe(50_000);
});

test("open: ranged reads splice back into the whole file", async () => {
  const ref = { kind: "http", uri: uri("bytes=50000") } as const;
  const whole = await drain(await src.open(ref));

  const a = await drain(await src.open(ref, { start: 0, end: 19_999 }));
  const b = await drain(await src.open(ref, { start: 20_000 }));
  expect(a.byteLength).toBe(20_000);
  expect(b.byteLength).toBe(30_000);

  const joined = new Uint8Array(50_000);
  joined.set(a, 0);
  joined.set(b, 20_000);
  expect(joined).toEqual(whole);
});

test("open: range against a no-Range server throws instead of restarting silently", async () => {
  // The dangerous case: server returns 200 + full body, caller thinks it got
  // bytes from the offset, every row before it lands twice.
  const ref = { kind: "http", uri: uri("rows=1000") } as const;
  await expect(src.open(ref, { start: 5000 })).rejects.toThrow(RangeUnsupported);
  // Same source without a range is fine — degrade to restart-from-zero.
  expect((await drain(await src.open(ref))).byteLength).toBeGreaterThan(0);
});

test("open: 416 when the range is past the end", async () => {
  await expect(src.open({ kind: "http", uri: uri("bytes=1000") }, { start: 5000 })).rejects.toThrow(
    /416/,
  );
});

test("open: etag mismatch is refused, match is served", async () => {
  const ref = { kind: "http", uri: uri("bytes=1000") } as const;
  const { etag } = await src.stat(ref);

  await expect(src.open({ ...ref, etag: 'W/"stale"' })).rejects.toThrow(SourceChanged);
  expect((await drain(await src.open({ ...ref, etag }))).byteLength).toBe(1000);
});

test("open: server error surfaces", async () => {
  await expect(src.open({ kind: "http", uri: uri("status=503") })).rejects.toThrow(/503/);
});
