// Correctness only. The bounded-memory property cannot be tested here — these
// run under Bun, which is the thing that breaks it. `bench:memory` spawns Node.
import http from "node:http";
import zlib from "node:zlib";
import { afterAll, expect, test } from "bun:test";
import { RangeUnsupported, SourceChanged } from "@gristmill/core";
import { handle } from "@gristmill/fixtures/server";
import { nodeHttpSource } from "./http-source.ts";

const server = Bun.serve({ port: 0, idleTimeout: 0, fetch: handle });

const extras = Bun.serve({
  port: 0,
  idleTimeout: 0,
  fetch(req): Response {
    const { pathname, origin } = new URL(req.url);
    if (pathname === "/hop") return Response.redirect(`${origin}/landed`, 302);
    if (pathname === "/loop") return Response.redirect(`${origin}/loop`, 302);
    if (pathname === "/landed") return new Response("arrived");
    return new Response("nope", { status: 404 });
  },
});

afterAll(() => {
  server.stop(true);
  extras.stop(true);
});

const uri = (qs: string) => `${server.url.origin}/feed?${qs}`;
const src = nodeHttpSource();
const drain = async (s: ReadableStream<Uint8Array>) =>
  new Uint8Array(await new Response(s).arrayBuffer());

test("stat: sized source advertises ranges, chunked one does not", async () => {
  const sized = await src.stat({ kind: "http", uri: uri("bytes=100000") });
  expect(sized.size).toBe(100_000);
  expect(sized.acceptsRanges).toBe(true);
  expect(sized.etag).toBeTruthy();

  const chunked = await src.stat({ kind: "http", uri: uri("rows=100") });
  expect(chunked.size).toBeUndefined();
  expect(chunked.acceptsRanges).toBe(false);
});

test("open: full read matches the fixture byte count", async () => {
  expect((await drain(await src.open({ kind: "http", uri: uri("bytes=50000") }))).byteLength).toBe(50_000);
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

test("open: gzip is inflated here, and never asked for with a range", async () => {
  // `node:http` does not decompress, so this only reads if the adapter does.
  const gz = { kind: "http", uri: uri("bytes=50000&gzip=1") } as const;
  const plain = await drain(await src.open({ kind: "http", uri: uri("bytes=50000") }));
  expect(await drain(await src.open(gz))).toEqual(plain);

  // Compressed offsets are not the ones anyone counted, so the request asks for
  // identity and the fixture stops advertising ranges.
  expect((await src.stat(gz)).acceptsRanges).toBe(false);

  // With decompression off, the same URL hands back the bytes as sent.
  const raw = await drain(await nodeHttpSource({ decompress: false }).open(gz));
  expect(raw.byteLength).toBeLessThan(plain.byteLength);
});

test("open: a connection that dies mid-body fails the read instead of hanging", async () => {
  // Guards against silence, not an error: with `.pipe()` a dead socket left the
  // read pending forever, and a hung import neither reports nor retries.
  const flaky = http.createServer((_req, res) => {
    res.writeHead(200, { "content-encoding": "gzip", "transfer-encoding": "chunked" });
    const gz = zlib.createGzip();
    gz.pipe(res);
    gz.write("x".repeat(200_000));
    setTimeout(() => res.socket?.destroy(), 50);
  });
  await new Promise<void>((ok) => flaky.listen(0, ok));
  const { port } = flaky.address() as { port: number };

  const reader = (await nodeHttpSource().open({ kind: "http", uri: `http://localhost:${port}/` })).getReader();
  const drained = (async () => {
    for (;;) if ((await reader.read()).done) return "closed";
  })();

  // Settling at all is the assertion; the timer makes a hang fail rather than sit.
  const settled = await Promise.race([
    drained.then(
      (r) => r,
      (e: Error) => `errored: ${e.message}`,
    ),
    Bun.sleep(2000).then(() => "hung"),
  ]);
  flaky.close();

  expect(settled).not.toBe("hung");
  expect(settled).toStartWith("errored:");
});

test("open: range against a no-Range server throws instead of restarting silently", async () => {
  const ref = { kind: "http", uri: uri("rows=1000") } as const;
  await expect(src.open(ref, { start: 5000 })).rejects.toThrow(RangeUnsupported);
  expect((await drain(await src.open(ref))).byteLength).toBeGreaterThan(0);
});

test("open: 416 when the range is past the end", async () => {
  await expect(src.open({ kind: "http", uri: uri("bytes=1000") }, { start: 5000 })).rejects.toThrow(/416/);
});

test("open: etag mismatch is refused, match is served", async () => {
  const ref = { kind: "http", uri: uri("bytes=1000") } as const;
  const { etag } = await src.stat(ref);

  await expect(src.open({ ...ref, etag: 'W/"stale"' })).rejects.toThrow(SourceChanged);
  expect((await drain(await src.open({ ...ref, etag }))).byteLength).toBe(1000);
});

test("open: redirects are followed, a loop gives up, errors surface", async () => {
  const landed = await drain(await src.open({ kind: "http", uri: `${extras.url.origin}/hop` }));
  expect(new TextDecoder().decode(landed)).toBe("arrived");

  await expect(
    nodeHttpSource({ maxRedirects: 2 }).open({ kind: "http", uri: `${extras.url.origin}/loop` }),
  ).rejects.toThrow(/redirects/);

  await expect(src.open({ kind: "http", uri: uri("status=503") })).rejects.toThrow(/503/);
});
