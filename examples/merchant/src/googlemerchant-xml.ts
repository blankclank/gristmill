#!/usr/bin/env node
// A Google Merchant XML feed, end to end: fetch -> parse -> normalize -> validate -> publish.
//
//   pnpm merchant:up                        # the Pub/Sub emulator, waited on until healthy
//   pnpm example:merchant
//   pnpm merchant:down
//
//   PUBLISH=0 pnpm example:merchant         # no broker in the pipeline, and no emulator needed
//   LOG_LEVEL=debug pnpm example:merchant   # per-batch trace
//
// Adapted from a real importer's Google Merchant XML handler — same elements, same synonyms,
// same rows accepted — but split the way this package asks: coercion in `normalize`, judgement
// in `schema`. The feed is `@gristmill/fixtures` under `ns=g`; no partner is contacted.
//
// Edit the constants; no CLI on purpose.

import { run } from "@gristmill/core";
import { startFixture } from "@gristmill/fixtures/spawn";
import { xmlRows } from "@gristmill/parsers";
import { httpSource } from "@gristmill/sources";
import { googleMerchantProduct } from "./lib/normalize.ts";
import { productSchema, type ImportInformation, type Product } from "./lib/product.ts";
import { openPublisher, PUBSUB_TOPIC } from "./lib/publisher.ts";

const ROWS = 200_000;
const BATCH_SIZE = Number(process.env.BATCH ?? 1000);
/** Messages allowed unacked at once. The client bounds nothing unless this is set. */
const OUTSTANDING = Number(process.env.OUTSTANDING ?? 4000);

/** PUBLISH=0 leaves the pipeline with no broker in it, and needs no emulator running. */
const PUBLISH = process.env.PUBLISH !== "0";
/** SAMPLE=0 skips reading one message back, which is the only subscriber in the example. */
const SAMPLE = process.env.SAMPLE !== "0";
const EMULATOR = process.env.PUBSUB_HOST ?? "localhost:8085";

/** Fraction of rows the fixture makes invalid on purpose, and legal-but-hostile. */
const BAD = 0.01;
const MESSY = 0.05;

/** Every element the schema reads. */
const FIELDS =
  "id,title,description,link,image_link:imageLink,additional_image_link:additionalImage[3]," +
  "availability,availability_date:availabilityDate,price:priceIso,sale_price:priceIso," +
  "brand,gtin,mpn,condition,item_group_id:itemGroupId,color,size,gender,age_group:ageGroup," +
  "material,pattern,size_system:sizeSystem,size_type:sizeType," +
  "google_product_category:category,product_type:category," +
  "shipping.country:countryCode,shipping.price:priceIso";

/** What the feed's own record would carry, rather than any row of it. */
const IMPORT: ImportInformation = {
  feedId: "fixture-googlemerchant-xml",
  isAdult: false,
  countryCode: "DK",
};

// `using`: the fixture child dies with this scope, throw or not.
using fixture = await startFixture();
await using broker = PUBLISH
  ? await openPublisher({
      host: EMULATOR,
      projectId: "gristmill-example",
      topic: PUBSUB_TOPIC,
      info: IMPORT,
      feedFormat: "googlemerchant-xml",
      outstanding: OUTSTANDING,
      sample: SAMPLE,
    })
  : null;

const feed =
  `${fixture.origin}/feed?rows=${ROWS}&format=xml&ns=g&bad=${BAD}&messy=${MESSY}` +
  `&fields=${FIELDS}`;

let first: Product | undefined;

const report = await run({
  source: httpSource(),
  ref: { uri: feed },
  batchSize: BATCH_SIZE,

  // `stripPrefix: false`: only `title` and `link` have an unprefixed alternate, so stripping
  // puts `g:price` and `g:brand` out of reach entirely.
  parse: (bytes) => xmlRows(bytes, { stripPrefix: false }),
  normalize: googleMerchantProduct(IMPORT),
  schema: productSchema,

  async sink(batch, ctx) {
    first ??= batch[0];
    if (broker) await broker.publish(batch, ctx);
    else ctx.count("handed over", batch.length);
  },
});

// The last batches are still on the wire when `run` returns, so this is nobody's phase.
const drainAt = performance.now();
const acked = broker ? await broker.drain() : (report.counts["handed over"] ?? 0);
const drainMs = performance.now() - drainAt;

console.log("\nfirst product:", first);
console.log(
  `\n${report.rows.toLocaleString()} rows read, ${acked.toLocaleString()} ` +
    `${broker ? "acked" : "kept"}, ${report.issues.rows} rejected`,
);
console.log("why rejected:", report.issues.byPath);
console.log("first rejects:", report.issues.sample.slice(0, 3));
console.log("counted:", report.counts);

if (broker) {
  const t = report.timings;
  console.log(
    `\npublish: encode ${t.encode} ms, sink blocked ${t.blocked} ms` +
      ` on ${OUTSTANDING.toLocaleString()} outstanding, drain ${drainMs.toFixed(0)} ms`,
  );
  const handed = report.counts["handed over"] ?? 0;
  if (acked !== handed) console.log(`${handed - acked} handed over but never acked`);

  const back = await broker.sample();
  if (back) console.dir({ "one message read back": back }, { depth: 5 });
} else {
  console.log(`\nnothing published: ${report.rowsPerSec.toLocaleString()} rows/sec is the rest`);
}
