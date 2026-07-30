import { after, test } from "node:test";
import assert from "node:assert/strict";
import { RangeUnsupported, SourceChanged } from "@gristmill/core";
import { handle } from "@gristmill/fixtures/server";
import { serve } from "@gristmill/fixtures/serve";
import { httpSource } from "./http-source.ts";

const server = await serve(handle);
after(() => server.close());

const uri = (qs: string) => `${server.origin}/feed?${qs}`;
const src = httpSource();

const drain = async (s: ReadableStream<Uint8Array>) =>
  new Uint8Array(await new Response(s).arrayBuffer());

test("stat: sized source advertises ranges", async () => {
  const s = await src.stat({ kind: "http", uri: uri("bytes=100000") });
  assert.equal(s.size, 100_000);
  assert.equal(s.acceptsRanges, true);
  assert.ok(s.etag, "no etag on a sized source");
});

test("stat: chunked source reports no size, no ranges", async () => {
  const s = await src.stat({ kind: "http", uri: uri("rows=100") });
  assert.equal(s.size, undefined);
  assert.equal(s.acceptsRanges, false);
});

test("open: full read matches the fixture byte count", async () => {
  const body = await drain(await src.open({ kind: "http", uri: uri("bytes=50000") }));
  assert.equal(body.byteLength, 50_000);
});

test("open: ranged reads splice back into the whole file", async () => {
  const ref = { kind: "http", uri: uri("bytes=50000") } as const;
  const whole = await drain(await src.open(ref));

  const a = await drain(await src.open(ref, { start: 0, end: 19_999 }));
  const b = await drain(await src.open(ref, { start: 20_000 }));
  assert.equal(a.byteLength, 20_000);
  assert.equal(b.byteLength, 30_000);

  const joined = new Uint8Array(50_000);
  joined.set(a, 0);
  joined.set(b, 20_000);
  assert.deepEqual(joined, whole);
});

test("open: range against a no-Range server throws instead of restarting silently", async () => {
  // The dangerous case: server returns 200 + full body, caller thinks it got
  // bytes from the offset, every row before it lands twice.
  const ref = { kind: "http", uri: uri("rows=1000") } as const;
  await assert.rejects(src.open(ref, { start: 5000 }), RangeUnsupported);
  // Same source without a range is fine — degrade to restart-from-zero.
  assert.ok((await drain(await src.open(ref))).byteLength > 0);
});

test("open: 416 when the range is past the end", async () => {
  await assert.rejects(src.open({ kind: "http", uri: uri("bytes=1000") }, { start: 5000 }), /416/);
});

test("open: etag mismatch is refused, match is served", async () => {
  const ref = { kind: "http", uri: uri("bytes=1000") } as const;
  const { etag } = await src.stat(ref);

  await assert.rejects(src.open({ ...ref, etag: 'W/"stale"' }), SourceChanged);
  assert.equal((await drain(await src.open({ ...ref, etag }))).byteLength, 1000);
});

test("open: server error surfaces", async () => {
  await assert.rejects(src.open({ kind: "http", uri: uri("status=503") }), /503/);
});

test("open: a feed that dies mid-body fails the read instead of ending short", async () => {
  // `abortAt` errors the fixture stream after N bytes, and the server has to
  // destroy the socket rather than end cleanly. A short-but-clean body is the
  // dangerous shape: the caller reads 20 KB of a 200 KB feed, sees `done`, and
  // records a successful import that silently dropped 90% of the rows.
  //
  // `chunk` is small so the abort lands mid-body. At the default 64 KB the very
  // first pull already exceeds abortAt and the socket dies before the headers
  // flush, which fails `open()` instead — also loud, but a different path.
  const ref = { kind: "http", uri: uri("bytes=200000&abortAt=20000&chunk=4096") } as const;
  await assert.rejects(drain(await src.open(ref)));
});
