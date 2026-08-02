import { after, test } from "node:test";
import assert from "node:assert/strict";
import { NotModified, RangeUnsupported, Retryable, SourceChanged } from "@gristmill/core";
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
  const { stream, stat } = await src.open({ uri: uri("bytes=100000") });
  await stream.cancel();
  assert.deepEqual(stat, await src.stat({ uri: uri("bytes=100000") }));
});

test("open: a ranged stat reports the object's size, not the slice's", async () => {
  const { stream, stat } = await src.open({ uri: uri("bytes=50000") }, { start: 20_000 });
  await stream.cancel();
  assert.equal(stat.size, 50_000);
  assert.equal(stat.acceptsRanges, true);
});

test("open: a 206 that won't name the total reports no size, not the slice's", async () => {
  // `bytes 0-99/*` means "partial, total unknown"; the fixture can't produce it.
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
  const ref = { uri: uri("rows=1000") } as const;
  await assert.rejects(src.open(ref, { start: 5000 }), RangeUnsupported);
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
  // RFC 9110 13.1.1 makes If-Match a strong comparison, so a weak tag is refused every time.
  const ref = { uri: uri("bytes=1000&etag=weak") } as const;
  const { etag } = await src.stat(ref);
  assert.ok(etag?.startsWith('W/'), `fixture served a strong etag: ${etag}`);

  assert.equal((await drain(await src.open({ ...ref, etag }))).byteLength, 1000);
  await assert.rejects(src.open({ ...ref, etag: 'W/"stale"' }), SourceChanged);
});

test("open: the fixture refuses a weak If-Match, the way a real origin does", async () => {
  const res = await fetch(uri("bytes=1000&etag=weak"), {
    headers: { "if-match": (await src.stat({ uri: uri("bytes=1000&etag=weak") })).etag! },
  });
  assert.equal(res.status, 412);
  await res.body?.cancel();
});

test("open: server error surfaces", async () => {
  await assert.rejects(src.open({ uri: uri("status=500") }), /500/);
});

test("stat: an origin that refuses HEAD is probed with a one-byte GET", async () => {
  const ref = { uri: uri("bytes=100000&headStatus=405") } as const;
  // Same answer as a working HEAD: the 206 names the whole object, not the byte asked for.
  assert.deepEqual(await src.stat(ref), {
    size: 100_000,
    etag: (await src.open(ref)).stat.etag,
    acceptsRanges: true,
  });

  // 501 is the same problem said differently, and the probe answers it the same way.
  assert.equal((await src.stat({ uri: uri("bytes=1000&headStatus=501") })).size, 1000);

  // The probe is a GET like any other: a rate-limited origin is retryable through it too.
  await assert.rejects(src.stat({ uri: uri("bytes=1000&headStatus=405&status=429") }), Retryable);
});

test("stat: the probe fails as itself when the GET is refused too", async () => {
  let served = 0;
  const whole = await serve(() => {
    served++;
    return new Response("x".repeat(1000), {
      status: 405,
      headers: { "content-length": "1000" },
    });
  });
  // 405 to the HEAD, 200 and a whole body to the probe: the stat is still right, and the body
  // is cancelled rather than read.
  const noHead = await serve((req) =>
    req.method === "HEAD"
      ? new Response(null, { status: 405 })
      : new Response("x".repeat(1000), { headers: { "content-length": "1000" } }),
  );
  try {
    // Two requests and then it stops: an origin that 405s the probe as well is a plain
    // failure, not a fallback that tries forever.
    await assert.rejects(src.stat({ uri: whole.origin }), /405/);
    assert.equal(served, 2, "the 405 origin was asked twice: the HEAD and the probe");

    // And the probe's other bad case: the range ignored, so the answer is a 200 and the whole
    // feed. The stat is still right and the body is cancelled rather than read.
    assert.deepEqual(await src.stat({ uri: noHead.origin }), {
      size: 1000,
      etag: undefined,
      acceptsRanges: false,
    });
  } finally {
    await Promise.all([noHead.close(), whole.close()]);
  }
});

test("429 and 503 are retryable on both verbs, and carry the origin's figure", async () => {
  for (const status of [429, 503]) {
    const ref = { uri: uri(`status=${status}&retryAfter=2`) } as const;
    // Thunks: both verbs started at once leaves one rejection unhandled for a turn.
    for (const call of [() => src.stat(ref), () => src.open(ref)]) {
      const err = await call().then(
        () => assert.fail(`${status} resolved`),
        (e: unknown) => e,
      );
      assert.ok(err instanceof Retryable, `${status} was a bare ${(err as Error).name}`);
      assert.equal(err.status, status);
      assert.equal(err.retryAfterMs, 2000);
    }
  }
});

test("a Retry-After date is a wait, and a missing one is not a zero", async () => {
  const dated = await serve(
    () =>
      new Response("slow down", {
        status: 429,
        headers: { "retry-after": new Date(Date.now() + 30_000).toUTCString() },
      }),
  );
  try {
    const err: Retryable = await src.stat({ uri: dated.origin }).catch((e) => e);
    // Whole seconds in the header, and the clock moves between sending and parsing.
    assert.ok(err.retryAfterMs! > 28_000 && err.retryAfterMs! <= 30_000, `${err.retryAfterMs}`);

    const bare: Retryable = await src.stat({ uri: uri("status=429") }).catch((e) => e);
    assert.equal(bare.retryAfterMs, undefined, "an absent header must not read as retry now");
  } finally {
    await dated.close();
  }
});

test("open: a 304 is NotModified, not a failed GET", async () => {
  const ref = { uri: uri("bytes=1000") } as const;
  const { etag } = await src.stat(ref);

  // `ref.etag` is the opposite question, so the condition is the caller's header.
  const conditional = httpSource({ headers: { "if-none-match": etag! } });
  await assert.rejects(conditional.open(ref), NotModified);
  // Weak comparison: RFC 9110 13.1.2, unlike If-Match above.
  await assert.rejects(httpSource({ headers: { "if-none-match": `W/${etag}` } }).open(ref), NotModified);

  // And a moved feed still serves a body under the same header.
  const moved = { uri: uri("bytes=2000") } as const;
  assert.equal((await drain(await conditional.open(moved))).byteLength, 2000);
});

test("open: a feed that dies mid-body fails the read instead of ending short", async () => {
  // `chunk` is small so the abort lands mid-body: at 64 KB the first pull
  // exceeds abortAt and `open()` fails instead, which is a different path.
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
    assert.equal(seen.GET?.get("range"), "bytes=5-");
  } finally {
    await echo.close();
  }
});

test("open: a gzipped object arrives compressed, a gzipped encoding does not", async () => {
  const object = await drain(await src.open({ uri: uri("rows=100&gzip=1") }));
  assert.deepEqual([object[0], object[1]], [0x1f, 0x8b]);

  const encoded = await src.open({ uri: uri("rows=100&gzip=transport") });
  // `content-length` counted the compressed bytes, and fetch already undid that.
  assert.equal(encoded.stat.size, undefined);
  assert.match(new TextDecoder().decode((await drain(encoded)).subarray(0, 20)), /^id,/);
});
