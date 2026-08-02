// The HTTP surface: params in, headers and status out. The bytes are feed.test.ts.

import { gunzipSync } from "node:zlib";
import { test } from "node:test";
import assert from "node:assert/strict";
import { handle } from "./server.ts";

test("params reach the generator", async () => {
  const res = handle(new Request("http://x/feed?rows=10&format=tsv"));
  assert.ok(res.headers.get("content-type")!.startsWith("text/tab-separated-values"));
  assert.equal((await res.text()).trimEnd().split("\n").length, 11);

  const fields = handle(new Request("http://x/feed?rows=2&fields=id,c:countryCode,p:priceIso"));
  assert.equal((await fields.text()).split("\n")[0], "id,c,p");

  const gmc = handle(new Request("http://x/feed?rows=2&preset=gmc"));
  assert.ok((await gmc.text()).split("\n")[0]!.includes("image_link"));
});

test("gzip=1 is an object, gzip=transport is an encoding", async () => {
  // content-encoding on the object form would have fetch undo the compression in transit.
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
});

test("nonsense is a 400, never a 200 serving something odd", () => {
  assert.equal(handle(new Request("http://x/feed?fields=id,wat")).status, 400);
  assert.equal(handle(new Request("http://x/feed?preset=nope")).status, 400);
  assert.equal(handle(new Request("http://x/feed?format=bogus")).status, 400);
  assert.equal(handle(new Request("http://x/feed?format=dsv")).status, 400); // no delimiter
  // ns becomes part of every tag, so `<bad` would serve `<<bad:item>`.
  assert.equal(handle(new Request("http://x/feed?format=xml&ns=%3Cbad")).status, 400);
  assert.equal(handle(new Request("http://x/feed?format=xml&ns=g")).status, 200);
});

test("status forces a code, an unknown path is a 404", () => {
  assert.equal(handle(new Request("http://x/feed?status=503")).status, 503);
  assert.equal(handle(new Request("http://x/nope")).status, 404);

  const limited = handle(new Request("http://x/feed?status=429&retryAfter=2"));
  assert.equal(limited.headers.get("retry-after"), "2");
});

test("headStatus is the verb-conditional one: metadata refused, body served", async () => {
  const q = "http://x/feed?bytes=1000&headStatus=405";
  assert.equal(handle(new Request(q, { method: "HEAD" })).status, 405);

  const get = handle(new Request(q));
  assert.equal(get.status, 200);
  await get.body?.cancel();
});

test("etag=none serves no validator, so If-None-Match cannot answer 304", async () => {
  const tagged = handle(new Request("http://x/feed?rows=5"));
  const etag = tagged.headers.get("etag")!;
  await tagged.body?.cancel();

  const fresh = handle(new Request("http://x/feed?rows=5", { headers: { "if-none-match": etag } }));
  assert.equal(fresh.status, 304);
  assert.equal(fresh.headers.get("etag"), etag);
  // Weak comparison, per RFC 9110 13.1.2 — the opposite of If-Match above.
  const weak = handle(
    new Request("http://x/feed?rows=5", { headers: { "if-none-match": `W/${etag}` } }),
  );
  assert.equal(weak.status, 304);

  const none = handle(new Request("http://x/feed?rows=5&etag=none"));
  assert.equal(none.headers.get("etag"), null);
  await none.body?.cancel();

  const stale = handle(
    new Request("http://x/feed?rows=5", { headers: { "if-none-match": '"gone"' } }),
  );
  assert.equal(stale.status, 200);
  await stale.body?.cancel();
});

test("ranges need a known total, which only bytes= gives", async () => {
  const chunked = handle(new Request("http://x/feed?rows=10"));
  assert.equal(chunked.headers.get("accept-ranges"), "none");
  assert.equal(chunked.headers.get("content-length"), null);
  await chunked.body?.cancel();

  const sized = handle(new Request("http://x/feed?bytes=10000"));
  assert.equal(sized.headers.get("accept-ranges"), "bytes");
  assert.equal(sized.headers.get("content-length"), "10000");
  await sized.body?.cancel();

  const ranged = handle(
    new Request("http://x/feed?bytes=10000", { headers: { range: "bytes=100-199" } }),
  );
  assert.equal(ranged.status, 206);
  assert.equal(ranged.headers.get("content-range"), "bytes 100-199/10000");
  assert.equal((await ranged.arrayBuffer()).byteLength, 100);

  const over = handle(
    new Request("http://x/feed?bytes=10000", { headers: { range: "bytes=99999-" } }),
  );
  assert.equal(over.status, 416);
});

test("a weak etag can never satisfy If-Match, which is the point of etag=weak", async () => {
  const strong = handle(new Request("http://x/feed?rows=5"));
  const etag = strong.headers.get("etag")!;
  assert.ok(!etag.startsWith("W/"));
  await strong.body?.cancel();

  const matched = handle(new Request("http://x/feed?rows=5", { headers: { "if-match": etag } }));
  assert.equal(matched.status, 200);
  await matched.body?.cancel();

  const weak = handle(new Request("http://x/feed?rows=5&etag=weak"));
  const weakTag = weak.headers.get("etag")!;
  assert.ok(weakTag.startsWith('W/"'));
  await weak.body?.cancel();

  // Strong comparison per RFC 9110 13.1.1: the tag it just served still fails.
  const refused = handle(
    new Request("http://x/feed?rows=5&etag=weak", { headers: { "if-match": weakTag } }),
  );
  assert.equal(refused.status, 412);
});
