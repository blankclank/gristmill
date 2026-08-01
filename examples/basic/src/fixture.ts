// The fake feed: the server, the URLs it answers, and how to land one on disk.
// None of it is the lesson — product.ts is.

import { spawn } from "node:child_process";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { Readable } from "node:stream";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { feed, parseFields } from "@gristmill/fixtures";

/**
 * Runs the fixture feed server in a child process.
 *
 * It has to be a separate process. An in-process server shares this event loop,
 * so generating the feed starves the code reading it, and every number the
 * pipeline reports becomes a measurement of that instead: time-to-first-row went
 * 48ms -> 2738ms and peak RSS 183MB -> 753MB on an identical 400k feed.
 *
 * Take it with `using`, not a plain `const`: disposal is what kills the child
 * when the run throws. A trailing `kill()` only runs when nothing went wrong,
 * which is the case where cleanup matters least — the other one leaves a server
 * behind still holding its port.
 */
export async function startFixture(): Promise<{ origin: string } & Disposable> {
  // Resolved through the workspace, not by counting ../ up to the repo root.
  const server = fileURLToPath(import.meta.resolve("@gristmill/fixtures/server"));

  const proc = spawn(process.execPath, [server], {
    // Port 0, and the child prints whichever one the OS gave it. That line is
    // both the address and the readiness signal: a guessed port can collide with
    // a server that answers, and then the example measures someone else's.
    //
    // `process.execPath`, not "node": the child must be the same runtime as the
    // parent, whatever is on PATH.
    env: { ...process.env, PORT: "0" },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const dispose = () => void proc.kill();

  const lines = createInterface({ input: proc.stdout });
  const [banner] = await once(lines, "line", { signal: AbortSignal.timeout(10_000) }).catch(() => {
    dispose();
    throw new Error("fixture server never printed its origin");
  });
  lines.close();
  // Nothing reads the pipe after this, and a full one blocks the child.
  proc.stdout.resume();

  const origin = String(banner).match(/http:\/\/\S+/)?.[0];
  if (origin === undefined) {
    dispose();
    throw new Error(`fixture server said something unexpected: ${banner}`);
  }
  return { origin, [Symbol.dispose]: dispose };
}

// --- what the fixture serves -------------------------------------------------

/** Fraction of rows the fixture makes invalid on purpose. */
const BAD = 0.001;

/** Everything both formats carry. XML adds the two nested ones below. */
const FIELDS =
  "id,title,price:priceLocale,currency,stock,availability:availabilityMessy," +
  "updatedAt,img:additionalImage[3]";

export const csvFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&fields=${FIELDS}`;

/**
 * The same feed as a `.csv.gz` object. `gzip=1` deliberately does not set
 * `content-encoding` — that variant is `gzip=transport`, and fetch would undo
 * it before the pipeline saw a compressed byte.
 */
export const gzipFeed = (origin: string, rows: number): string =>
  `${csvFeed(origin, rows)}&gzip=1`;

/** The same feed as `csvFeed`, written to disk instead of served. */
export async function csvFile(path: string, rows: number): Promise<string> {
  await writeFile(path, Readable.fromWeb(feed({ rows, bad: BAD, schema: parseFields(FIELDS) })));
  return path;
}

/**
 * Everything CSV cannot express: a nested <shipping> group, a repeated image
 * link, and a `g:` prefix on every tag that the feed never declares.
 *
 * No throttle. `&bps=` was load-bearing on the old XML parser, whose allocation
 * rate outran the collector; the hand-written one made it a knob nobody turned.
 * `pnpm bench:memory` still throttles, which is where it belonged all along.
 */
export const xmlFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&format=xml&ns=g` +
  `&fields=${FIELDS},shipping.country:countryCode,shipping.price:priceIso`;
