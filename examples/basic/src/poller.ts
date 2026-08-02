#!/usr/bin/env node
// The scheduled poller: many feeds, many origins, and the answers one well-behaved feed never
// gives — 405 to a HEAD, and 429 with a Retry-After.
//
//   pnpm example:poller
//
// unchanged.ts is this with a single cooperative origin. What N providers add is that they
// disagree: one serves no validator, one refuses HEAD, one is rate-limiting today. Every one of
// them takes the same path here — `stat()`, compare, import or don't — because the alternative
// is worth less than it looks. A conditional GET costs 1 request whether or not the feed moved;
// `stat()` first costs 1 when it hasn't and 2 when it has, which at a 5% change rate is 1.05
// against 1.00. Paying two shapes of answer for 5% of the requests is a bad trade, and the
// race it closes is benign: `run()` reports the etag it actually read, so importing a version
// newer than the one `stat()` saw records the version imported.

import { scheduler } from "node:timers/promises";
import { createLogger, Retryable, run, type SourceStat } from "@gristmill/core";
import { httpSource } from "@gristmill/sources";
import { csvRows } from "@gristmill/parsers";
import { startFixture } from "@gristmill/fixtures/spawn";
import { csvProduct, productSchema } from "./lib/product.ts";
import { csvFeed } from "./lib/fixture.ts";

const ROWS = Number(process.env.ROWS ?? 20_000);

using fixture = await startFixture();
const source = httpSource();
const log = createLogger();

/** What a real poller keeps on the feed row: where it is, what it knew last time, when to ask again. */
type Feed = {
  name: string;
  /** Takes the cycle because alpha's provider regenerates its file: new bytes, new validator. */
  uri: (cycle: number) => string;
  etag?: string;
  size?: number;
  /** From a 429's Retry-After. Before it, the feed is not asked at all. */
  notBefore: number;
};

const base = csvFeed(fixture.origin, ROWS);
const feeds: Feed[] = [
  // Serves an etag, which is the only field worth comparing when there is one.
  { name: "alpha", uri: (cycle) => (cycle < 3 ? base : `${base}&seed=2`), notBefore: 0 },
  // No validator, the way plenty of origins have none, so size is all there is.
  { name: "beta", uri: () => `${base}&etag=none&bytes=200000`, notBefore: 0 },
  // The same, from an origin that answers HEAD with 405. Without the ranged-GET probe under
  // `stat()`, this feed raises on every poll and never imports again.
  { name: "gamma", uri: () => `${base}&etag=none&bytes=150000&headStatus=405`, notBefore: 0 },
  // Rate-limited today, and it says for how long.
  { name: "delta", uri: () => `${base}&status=429&retryAfter=1`, notBefore: 0 },
];

/**
 * Which field decides is the origin's choice, not a per-feed setting: a validator if it served
 * one, size if it did not.
 *
 * ponytail: size is a weak validator — a feed regenerated at the same byte count reads as
 * unchanged forever. The fix if it bites is a periodic unconditional import, not a cleverer diff.
 */
function unchanged(f: Feed, stat: SourceStat): "etag" | "size" | null {
  // Both halves matter: an origin serving no etag leaves this undefined on every poll, and
  // `undefined === undefined` would skip every import after the first.
  if (stat.etag !== undefined) return stat.etag === f.etag ? "etag" : null;
  if (stat.size !== undefined && stat.size === f.size) return "size";
  return null;
}

const decisions: Record<string, string[]> = {};

async function poll(f: Feed, cycle: number): Promise<string> {
  if (Date.now() < f.notBefore) {
    log.info("deferred", { feed: f.name, cycle, inMs: f.notBefore - Date.now() });
    return "deferred";
  }

  const uri = f.uri(cycle);
  try {
    const stat = await source.stat({ uri });
    const same = unchanged(f, stat);
    if (same) {
      log.info(`unchanged by ${same}`, { feed: f.name, cycle, etag: stat.etag, size: stat.size });
      return `unchanged (${same})`;
    }

    let kept = 0;
    const report = await run({
      source,
      ref: { uri },
      logger: log.child({ feed: f.name }),

      parse: (bytes, { count }) => csvRows(bytes, { onSkip: () => count("unparseable") }),
      normalize: csvProduct,
      schema: productSchema,

      sink(batch) {
        kept += batch.length; // stands in for upsertBatch
      },
    });

    // From the read that landed, not from the stat above: a feed that moved in between records
    // the version this actually imported.
    f.etag = report.source.etag;
    f.size = report.source.size;
    log.info("imported", { feed: f.name, cycle, kept, etag: f.etag });
    return "imported";
  } catch (err) {
    if (err instanceof Retryable) {
      // A default matters: an origin may shed load without naming a figure.
      f.notBefore = Date.now() + (err.retryAfterMs ?? 60_000);
      log.warn("rate limited", {
        feed: f.name,
        cycle,
        status: err.status,
        retryAfterMs: err.retryAfterMs,
      });
      return "rate limited";
    }
    // Everything else is this feed's problem and not the cycle's: the others still get polled.
    log.error("feed failed", { feed: f.name, cycle, err });
    return "failed";
  }
}

async function cycle(n: number) {
  for (const f of feeds) (decisions[f.name] ??= []).push(await poll(f, n));
}

await cycle(1);
await cycle(2);
// The deferral is the point: nothing asks delta again until the second it named. The earliest
// due feed sets the wait, never the latest — two deferred to +1s and +60s means waking at +1s.
// Filtered first because a feed that is due now sits at 0, and unfiltered that is the minimum.
const due = feeds.map((f) => f.notBefore).filter((at) => at > Date.now());
if (due.length) await scheduler.wait(Math.min(...due) - Date.now());
await cycle(3);

const expected = {
  alpha: ["imported", "unchanged (etag)", "imported"],
  beta: ["imported", "unchanged (size)", "unchanged (size)"],
  gamma: ["imported", "unchanged (size)", "unchanged (size)"],
  delta: ["rate limited", "deferred", "rate limited"],
};

if (JSON.stringify(decisions) === JSON.stringify(expected)) {
  log.info("three cycles over four providers, each answered on its own terms", decisions);
} else {
  log.error("a poll decided something else", { decisions, expected });
  process.exitCode = 1;
}
