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

import { createLogger, run } from "@gristmill/core";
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
await using queue = PUBLISH
  ? await openPublisher({
      servers: SERVERS,
      stream: "PRODUCTS",
      subject: "products.import",
      ack: ACK,
    })
  : null;

const log = createLogger();

const report = await run({
  source: httpSource(),
  ref: { uri: csvFeed(fixture.origin, ROWS) },
  batchSize: BATCH,
  logger: log,

  parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
  normalize: csvProduct,
  schema: productSchema,

  async sink(batch, ctx) {
    if (queue) await queue.publish(batch, ctx);
    else ctx.count("published", batch.length);
  },
});

const stored = queue ? await queue.count() : 0;
const published = report.counts.published ?? 0;
const t = report.timings;

log.info("stream", { published, stored });

// On the timing, not on `published`: PUBLISH=0 counts rows through a sink that times nothing.
if (t.publish !== undefined) {
  log.info(
    "ack",
    ACK
      ? { meanAckMs: +(t.wait! / published).toFixed(2), inFlight: Math.round(t.wait! / t.publish) }
      : { flushMs: t.wait },
  );
}

if (!PUBLISH) {
  log.info("nothing published — this is the rest of the pipeline", {
    rowsPerSec: report.rowsPerSec,
  });
} else if (stored === published) {
  log.info("every published row is in the stream, and the feed never outran the broker");
} else {
  log.error("published rows are missing from the stream", { missing: published - stored });
}
