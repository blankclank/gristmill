#!/usr/bin/env node
// The same CSV ingest as csv.ts, landing in SQLite instead of a counter, run
// twice over the identical feed.
//
//   pnpm example:sqlite            # ROWS=n for a different size
//   LOG_LEVEL=debug pnpm example:sqlite
//
// Pass 2 reads and validates the same bytes and writes nothing: the row hash
// already matches, so the upsert's WHERE clause rejects it. That number at the
// end is the whole idempotency claim.
//
// A slow sink is the case that used to break bounded memory: on Bun < 1.4 peak
// RSS ran to 288/412/1058 MB across 250k/750k/1.5M rows, against 182/205/187 MB
// with a counting sink, because the HTTP response body filled whether or not
// anyone read it. That is the fault this repo moved to Node to escape — see
// DESIGN.md. Watch RSS while this runs; it should not track ROWS.

import { unlinkSync } from "node:fs";
import { run } from "@gristmill/core";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import { httpSource } from "@gristmill/adapter-fetch";
import { csvRows } from "@gristmill/parsers";
import { productSchema } from "./product.ts";
import { startFixture } from "./fixture.ts";
import { openStore } from "./store.ts";

// The other examples have no knob; a sweep needs a fresh process per size.
const ROWS = Number(process.env.ROWS ?? 250_000);
const BAD = 0.001;
const BATCH_SIZE = 1000;
const DB = "/tmp/gristmill-example.db";

for (const suffix of ["", "-wal", "-shm"]) {
  try {
    unlinkSync(DB + suffix);
  } catch {
    // A first run has nothing to clean up.
  }
}

const fixture = await startFixture();
const feed =
  `${fixture.origin}/feed?rows=${ROWS}&bad=${BAD}` +
  `&fields=id,title,price:priceLocale,currency,stock,availability:availabilityMessy,` +
  `updatedAt,img:additionalImage[3]`;

const store = openStore(DB);

async function pass(label: string) {
  let changed = 0;

  const report = await run({
    source: httpSource(),
    ref: { kind: "http", uri: feed },
    batchSize: BATCH_SIZE,

    parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),

    normalize: (row) => ({
      id: row.id,
      title: row.title,
      priceMinor: coerceMoney(row.price, { currency: row.currency })?.minor,
      currency: row.currency,
      stock: coerceInt(row.stock),
      availability: coerceStock(row.availability),
      updatedAt: coerceDate(row.updatedAt),
      images: [row.img_0, row.img_1, row.img_2].filter(Boolean),
    }),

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

store.close();
fixture.kill();
