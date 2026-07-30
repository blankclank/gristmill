// Does the source hold bytes when the consumer falls behind?
//
//   bun  packages/bench/src/readahead.ts <url> bun
//   node packages/bench/src/readahead.ts <url> node
//
// Run by `bench:memory` as a child. Free of runtime-specific imports so Node's
// type stripping can execute it too. The consumer is rate-limited, not merely
// bursty: one that keeps up never exposes this, which is why every parser
// measurement in memory.ts reads clean.

import { httpSource } from "@gristmill/adapter-bun";
import { nodeHttpSource } from "@gristmill/adapter-node";

const [, , url, adapter] = process.argv;
/** Well under what the fixture delivers over loopback (~90 MB/s). */
const CONSUMER_BYTES_PER_SEC = 20e6;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const source = adapter === "node" ? nodeHttpSource() : httpSource();

const reader = (await source.open({ kind: "http", uri: url! })).getReader();
let bytes = 0;
let peakRss = 0;

for (;;) {
  const { done, value } = await reader.read();
  if (done) break;
  bytes += value.byteLength;
  const rss = process.memoryUsage().rss;
  if (rss > peakRss) peakRss = rss;
  // Sleep, not spin: a busy loop starves the socket and measures nothing.
  await sleep((value.byteLength / CONSUMER_BYTES_PER_SEC) * 1000);
}

console.log(JSON.stringify({ readMb: +(bytes / 1e6).toFixed(1), peakRssMb: +(peakRss / 1e6).toFixed(1) }));
