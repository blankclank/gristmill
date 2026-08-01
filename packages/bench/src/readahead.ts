// Does the source hold bytes when the consumer falls behind?
//
//   node packages/bench/src/readahead.ts <url>
//
// Run by `bench:memory` as a child. The consumer must be rate-limited: one that keeps up shows
// nothing. The stream goes through `decompressed()` because `run()` does, and a gzipped feed
// used to drain the source here whatever the consumer was doing.

import { decompressed } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";

const [, , url] = process.argv;
/** Well under what the fixture delivers over loopback (~90 MB/s). */
const CONSUMER_BYTES_PER_SEC = 20e6;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const source = httpSource();

let wire = 0;
let bytes = 0;
let peakRss = 0;
let peakExternal = 0;

// `wire` is a size label for the gzip column, read once at the end: what the feed cost compressed.
const raw = (await source.open({ uri: url! })).stream.getReader();
const counted = new ReadableStream<Uint8Array>({
  async pull(c) {
    const { done, value } = await raw.read();
    if (done) return c.close();
    wire += value.byteLength;
    c.enqueue(value);
  },
  cancel: (reason) => raw.cancel(reason),
});

for await (const value of await decompressed(counted)) {
  bytes += value.byteLength;
  const m = process.memoryUsage();
  if (m.rss > peakRss) peakRss = m.rss;
  // External, not heap: the gzip path's growth is all off-heap inflate buffers.
  if (m.external > peakExternal) peakExternal = m.external;
  // Sleep, not spin: a busy loop starves the socket and measures nothing.
  await sleep((value.byteLength / CONSUMER_BYTES_PER_SEC) * 1000);
}

console.log(
  JSON.stringify({
    wireMb: +(wire / 1e6).toFixed(1),
    readMb: +(bytes / 1e6).toFixed(1),
    peakRssMb: +(peakRss / 1e6).toFixed(1),
    peakExternalMb: +(peakExternal / 1e6).toFixed(1),
  }),
);
