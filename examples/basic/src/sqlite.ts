#!/usr/bin/env node
// The same CSV ingest as csv.ts, landing in SQLite, run twice over the identical feed.
//
//   pnpm example:sqlite            # ROWS=n for a different size
//   LOG_LEVEL=debug pnpm example:sqlite
//
// Pass 2 writes nothing: the row hash matches, so the upsert's WHERE clause rejects it.

import { rmSync } from "node:fs";
import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { startFixture } from "@gristmill/fixtures/spawn";
import { csvProduct, productSchema } from "./lib/product.ts";
import { csvFeed, scratch } from "./lib/fixture.ts";
import { openStore } from "./lib/store.ts";

const ROWS = Number(process.env.ROWS ?? 250_000);
const BATCH_SIZE = 1000;
const DB = scratch("gristmill-example.db");

// Last run's database goes first, WAL sidecars included: a fresh file would
// otherwise recover from a stale journal.
for (const suffix of ["", "-wal", "-shm"]) rmSync(DB + suffix, { force: true });

using fixture = await startFixture();
const feed = csvFeed(fixture.origin, ROWS);
using store = openStore(DB);

async function pass(label: string) {
  let changed = 0;

  const report = await run({
    source: httpSource(),
    ref: { uri: feed },
    batchSize: BATCH_SIZE,

    parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
    normalize: csvProduct,
    schema: productSchema,

    // One transaction per batch, and where the backpressure comes from.
    sink(batch) {
      changed += store.upsert(batch);
    },
  });

  console.log(
    `${label}: ${report.rows.toLocaleString()} rows read,` +
      ` ${report.issues.rows} rejected, ${changed.toLocaleString()} written,` +
      ` ${store.count().toLocaleString()} in table`,
  );
  return changed;
}

await pass("pass 1");
const rewritten = await pass("pass 2");

console.log(
  rewritten === 0
    ? "\nre-import wrote nothing — the feed was unchanged, so the store was too"
    : `\n${rewritten} rows rewritten on an unchanged feed — the hash is not stable`,
);
