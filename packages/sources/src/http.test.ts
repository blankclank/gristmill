import { after, test } from "node:test";
import assert from "node:assert/strict";
import { RangeUnsupported, SourceChanged } from "@gristmill/core";
import { handle } from "@gristmill/fixtures/server";
import { serve } from "@gristmill/fixtures/serve";
import { httpSource } from "./http.ts";
import { drain } from "./testing.ts";

const server = await serve(handle);
after(() => server.close());

const uri = (qs: string) => `${server.origin}/feed?${qs}`;
const src = httpSource();

test("stat: sized source advertises ranges", async () => {
  const s = await src.stat({ uri: uri("bytes=100000") });
  assert.equal(s.size, 100_000);
  assert.equal(s.acceptsRanges, true);
  assert.ok(s.etag, "no etag on a sized source");
});

test("stat: chunked source reports no size, no ranges", async () => {
  const s = await src.stat({ uri: uri("rows=100") });
  assert.equal(s.size, undefined);
  assert.equal(s.acceptsRanges, false);
});

test("open: the stat comes back with the body, so nobody needs a HEAD", async () => {
  // The whole reason open returns one: run() would otherwise pay a second round
  // trip to learn what the response headers already said.
  const { stream, stat } = await src.open({ uri: uri("bytes=100000") });
  await stream.cancel();
  assert.deepEqual(stat, await src.stat({ uri: uri("bytes=100000") }));
});

test("open: a ranged stat reports the object's size, not the slice's", async () => {
  // content-length on a 206 is the slice. Reporting it as the size would make a
  // resumed run think the feed shrank to whatever is left of it.
  const { stream, stat } = await src.open({ uri: uri("bytes=50000") }, { start: 20_000 });
  await stream.cancel();
  assert.equal(stat.size, 50_000);
  assert.equal(stat.acceptsRanges, true);
});

test("open: a 206 that won't name the total reports no size, not the slice's", async () => {
  // `bytes 0-99/*` is legal and means "partial, total unknown". Falling back to
  // content-length there reports 100 bytes for a file of unknown size — the same
  // shrinking-feed lie as above, arrived at from the other direction. The fixture
  // can't produce it, so this one brings its own server.
  const odd = await serve(
    () =>
      new Response("x".repeat(100), {
        status: 206,
        headers: { "content-range": "bytes 0-99/*", "content-length": "100" },
      }),
  );
  try {
    const { stream, stat } = await src.open({ uri: odd.origin }, { start: 0 });
    await stream.cancel();
    assert.equal(stat.size, undefined);
    assert.equal(stat.acceptsRanges, true);
  } finally {
    await odd.close();
  }
});

test("open: full read matches the fixture byte count", async () => {
  const body = await drain(await src.open({ uri: uri("bytes=50000") }));
  assert.equal(body.byteLength, 50_000);
});

test("open: ranged reads splice back into the whole file", async () => {
  const ref = { uri: uri("bytes=50000") } as const;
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
  const ref = { uri: uri("rows=1000") } as const;
  await assert.rejects(src.open(ref, { start: 5000 }), RangeUnsupported);
  // Same source without a range is fine — degrade to restart-from-zero.
  assert.ok((await drain(await src.open(ref))).byteLength > 0);
});

test("open: 416 when the range is past the end", async () => {
  await assert.rejects(src.open({ uri: uri("bytes=1000") }, { start: 5000 }), /416/);
});

test("open: etag mismatch is refused, match is served", async () => {
  const ref = { uri: uri("bytes=1000") } as const;
  const { etag } = await src.stat(ref);

  await assert.rejects(src.open({ ...ref, etag: 'W/"stale"' }), SourceChanged);
  assert.equal((await drain(await src.open({ ...ref, etag }))).byteLength, 1000);
});

test("open: a weak etag is still a guard, without asking for a 412", async () => {
  // RFC 9110 13.1.1 makes If-Match a strong comparison, so sending a weak tag
  // asks a compliant origin to refuse every time — and nginx weakens etags on
  // gzip, so the feeds most worth resuming are exactly the ones carrying one.
  // Sending it is what breaks; comparing the response ourselves is what works.
  const ref = { uri: uri("bytes=1000&etag=weak") } as const;
  const { etag } = await src.stat(ref);
  assert.ok(etag?.startsWith('W/'), `fixture served a strong etag: ${etag}`);

  // The matching case would 412 if we had pinned it in the header.
  assert.equal((await drain(await src.open({ ...ref, etag }))).byteLength, 1000);
  // And a stale one is still caught, by the response rather than the server.
  await assert.rejects(src.open({ ...ref, etag: 'W/"stale"' }), SourceChanged);
});

test("open: the fixture refuses a weak If-Match, the way a real origin does", async () => {
  // Guards the guard: if the fixture ever went back to string equality, the
  // test above would pass for the wrong reason.
  const res = await fetch(uri("bytes=1000&etag=weak"), {
    headers: { "if-match": (await src.stat({ uri: uri("bytes=1000&etag=weak") })).etag! },
  });
  assert.equal(res.status, 412);
  await res.body?.cancel();
});

test("open: server error surfaces", async () => {
  await assert.rejects(src.open({ uri: uri("status=503") }), /503/);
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
  const ref = { uri: uri("bytes=200000&abortAt=20000&chunk=4096") } as const;
  await assert.rejects(drain(await src.open(ref)));
});

test("headers ride on both verbs, and the per-call ones win", async () => {
  const seen: Record<string, Headers> = {};
  const echo = await serve((req) => {
    seen[req.method] = req.headers;
    const range = req.headers.get("range");
    return new Response("x".repeat(10), {
      status: range ? 206 : 200,
      headers: range ? { "content-range": "bytes 5-14/15" } : {},
    });
  });
  try {
    const authed = httpSource({
      headers: { authorization: "Bearer t", "user-agent": "gristmill", range: "bytes=999-" },
    });
    await authed.stat({ uri: echo.origin });
    await (await authed.open({ uri: echo.origin }, { start: 5 })).stream.cancel();

    assert.equal(seen.HEAD?.get("authorization"), "Bearer t");
    assert.equal(seen.GET?.get("authorization"), "Bearer t");
    assert.equal(seen.GET?.get("user-agent"), "gristmill");
    // A static range header overriding the caller's would resume at the wrong offset.
    assert.equal(seen.GET?.get("range"), "bytes=5-");
  } finally {
    await echo.close();
  }
});

test("open: a gzipped object arrives compressed, a gzipped encoding does not", async () => {
  // The distinction `decompress` exists for. undici undoes content-encoding
  // before the adapter sees a byte, so only the object reaches core as gzip —
  // and a test that used the wrong one would prove nothing but that fetch works.
  const object = await drain(await src.open({ uri: uri("rows=100&gzip=1") }));
  assert.deepEqual([object[0], object[1]], [0x1f, 0x8b]);

  const transport = await drain(await src.open({ uri: uri("rows=100&gzip=transport") }));
  assert.match(new TextDecoder().decode(transport.subarray(0, 20)), /^id,/);
});
