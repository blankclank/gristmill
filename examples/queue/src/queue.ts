#!/usr/bin/env node
// The same CSV ingest as the sqlite example, landing in a queue instead of a table.
//
//   pnpm queue:up                  # start the broker, wait for it to be healthy
//   pnpm example:queue             # ROWS=n for a different size
//   pnpm queue:down
//
// The sink is the whole point. `node:sqlite` is synchronous, so that example blocks the
// event loop rather than yielding it and can never show whether the pipeline keeps
// reading across an `await`. A JetStream publish is a real network round trip per
// product, so here the broker sets the pace — and peak RSS staying flat while it does
// is what "the source is held" looks like from the outside.
//
// ACK=0 drops the per-message ack for one flush per batch: 4x the throughput, and at 800k
// rows about a tenth of the feed silently missing. The README has the numbers.

import { run } from "@gristmill/core";
import { csvRows } from "@gristmill/parsers";
import { httpSource } from "@gristmill/sources";
import { startFixture } from "@gristmill/fixtures/spawn";
import { csvFeed } from "./lib/fixture.ts";
import { csvProduct, productSchema } from "./lib/product.ts";
import { openPublisher } from "./lib/publisher.ts";

const ROWS = Number(process.env.ROWS ?? 300_000);
const SERVERS = process.env.NATS_URL ?? "localhost:4222";
// PUBLISH=0 leaves the pipeline with no broker in it; ACK=0 trades delivery for throughput.
const BATCH = Number(process.env.BATCH ?? 1000);
const PUBLISH = process.env.PUBLISH !== "0";
const ACK = process.env.ACK !== "0";

using fixture = await startFixture();
await using queue = await openPublisher({
  servers: SERVERS,
  stream: "PRODUCTS",
  subject: "products.import",
  ack: ACK,
});

let published = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: csvFeed(fixture.origin, ROWS) },
  batchSize: BATCH,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  async sink(batch) {
    published += PUBLISH ? await queue.publish(batch) : batch.length;
  },
});

const stored = PUBLISH ? await queue.count() : 0;
const stats = queue.stats();

console.log(
  `\n${report.rows.toLocaleString()} rows read, ${report.issues.rows} rejected,` +
    ` ${published.toLocaleString()} published, ${stored.toLocaleString()} in the stream`,
);
console.log(`peak RSS ${report.peakRssMb} MB over ${(report.bytes / 1e6).toFixed(1)} MB of feed`);
for (const [name, p] of Object.entries(report.phases)) {
  console.log(`  ${name.padEnd(9)} ${String(p.ms).padStart(6)} ms  ${p.pct}%`);
  if (name === "sink" && stats.msgs) {
    console.log(
      `    encode  ${stats.encodeMs.toFixed(0).padStart(4)} ms` +
        `   publish ${stats.publishMs.toFixed(0)} ms   ` +
        (ACK
          ? `mean ack ${(stats.waitMs / stats.msgs).toFixed(2)} ms` +
            `   ~${Math.round(stats.waitMs / stats.publishMs)} in flight`
          : `flush ${stats.waitMs.toFixed(0)} ms`),
    );
  }
}

console.log(
  !PUBLISH
    ? `\nnothing published: ${report.rowsPerSec.toLocaleString()} rows/sec is the rest of the pipeline`
    : stored === published
      ? "\nevery published row is in the stream, and the feed never outran the broker"
      : `\n${published - stored} published rows are missing from the stream`,
);
