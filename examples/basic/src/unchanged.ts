#!/usr/bin/env node
// The caller's poller: stat the feed, compare the etag last imported, and don't import at all
// when it matches.
//
//   pnpm example:unchanged
//
// sqlite.ts skips the *write* — it reads the whole feed, hashes every row and finds nothing to
// store. This skips the *read*: the second poll transfers no body, because the HEAD already
// answered. `RunReport.source` is what makes it possible; the etag rides back with the body, so
// pinning it costs no extra request.

import { run } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { startFixture } from "@gristmill/fixtures/spawn";
import { csvProduct, productSchema } from "./lib/product.ts";
import { csvFeed } from "./lib/fixture.ts";

const ROWS = Number(process.env.ROWS ?? 250_000);

using fixture = await startFixture();
const source = httpSource();
const feed = csvFeed(fixture.origin, ROWS);

// The whole of this importer's state. A real one keeps it on the feed row it just imported.
let lastEtag: string | undefined;
let wire = 0;

async function poll(label: string, uri: string) {
  const stat = await source.stat({ uri });

  // Both halves of the guard matter: an origin that serves no etag leaves this undefined on
  // every poll, and `undefined === undefined` would skip every import after the first.
  if (stat.etag !== undefined && stat.etag === lastEtag) {
    console.log(`${label}: ${stat.etag} unchanged — no import, 0 bytes`);
    return false;
  }

  let kept = 0;
  const report = await run({
    source,
    ref: { uri },

    parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
    normalize: csvProduct,
    schema: productSchema,

    sink(batch) {
      kept += batch.length; // stands in for upsertBatch
    },
  });

  // From the GET's own response, not a second HEAD — and from the read that actually landed,
  // so a feed that changed between the stat and the open pins the version this imported.
  lastEtag = report.source.etag;
  wire += report.bytes;
  console.log(
    `${label}: ${report.source.etag} imported —` +
      ` ${report.rows.toLocaleString()} rows, ${kept.toLocaleString()} kept,` +
      ` ${(report.bytes / 1e6).toFixed(1)} MB`,
  );
  return true;
}

await poll("cold    ", feed);
const repolled = await poll("repoll  ", feed);
// The fixture is deterministic: same URL, same bytes, same etag forever. A different seed is how
// a provider regenerating its feed looks from here — new content under a validator that moved.
const changed = await poll("changed ", `${feed}&seed=2`);

console.log(
  !repolled && changed
    ? `\n${(wire / 1e6).toFixed(1)} MB on the wire for two feed versions across three polls` +
        " — the unchanged one cost a HEAD"
    : "\nthe guard is wrong: it skipped a changed feed or re-read an unchanged one",
);
