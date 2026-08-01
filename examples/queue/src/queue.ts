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

import { run } from "@gristmill/core";
import { csvRows } from "@gristmill/parsers";
import { httpSource } from "@gristmill/sources";
import { csvFeed, startFixture } from "./lib/fixture.ts";
import { csvProduct, productSchema } from "./lib/product.ts";
import { openPublisher } from "./lib/publisher.ts";

const ROWS = Number(process.env.ROWS ?? 300_000);
const SERVERS = process.env.NATS_URL ?? "localhost:4222";

using fixture = await startFixture();
await using queue = await openPublisher({
  servers: SERVERS,
  stream: "PRODUCTS",
  subject: "products.import",
});

let published = 0;

const report = await run({
  source: httpSource(),
  ref: { uri: csvFeed(fixture.origin, ROWS) },
  batchSize: 1000,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  async sink(batch) {
    published += await queue.publish(batch);
  },
});

const stored = await queue.count();

console.log(
  `\n${report.rows.toLocaleString()} rows read, ${report.issues.rows} rejected,` +
    ` ${published.toLocaleString()} published, ${stored.toLocaleString()} in the stream`,
);
console.log(`peak RSS ${report.peakRssMb} MB over ${(report.bytes / 1e6).toFixed(1)} MB of feed`);
for (const [name, p] of Object.entries(report.phases)) {
  console.log(`  ${name.padEnd(9)} ${String(p.ms).padStart(6)} ms  ${p.pct}%`);
}

console.log(
  stored === published
    ? "\nevery published row is in the stream, and the feed never outran the broker"
    : `\n${published - stored} published rows are missing from the stream`,
);
