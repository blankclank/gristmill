import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdirSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { Readable } from "node:stream";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { feed, parseFields } from "@gristmill/fixtures";

/**
 * A path under the repo's own `tmp/`, so an example never litters the host.
 * The directory is gitignored, hence absent in a fresh clone — creating it is
 * the reason this is a function and not a constant.
 */
export function scratch(name: string): string {
  const dir = join(import.meta.dirname, "../../../../tmp"); // lib → src → basic → examples → repo
  mkdirSync(dir, { recursive: true });
  return join(dir, name);
}

/**
 * The fixture server, in a child process. It has to be separate: in-process, the
 * generator starves the reader and every number becomes a measurement of that —
 * time-to-first-row 48ms -> 2738ms, peak RSS 183MB -> 753MB on the same feed.
 *
 * Take it with `using`: disposal is what kills the child when the run throws.
 */
export async function startFixture(): Promise<{ origin: string } & Disposable> {
  const server = fileURLToPath(import.meta.resolve("@gristmill/fixtures/server"));

  const proc = spawn(process.execPath, [server], {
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
  proc.stdout.resume();

  const origin = String(banner).match(/http:\/\/\S+/)?.[0];
  if (origin === undefined) {
    dispose();
    throw new Error(`fixture server said something unexpected: ${banner}`);
  }
  return { origin, [Symbol.dispose]: dispose };
}

/** Fraction of rows the fixture makes invalid on purpose. */
const BAD = 0.001;

/** Everything both formats carry. XML adds the two nested ones below. */
const FIELDS =
  "id,title,price:priceLocale,currency,stock,availability:availabilityMessy," +
  "updatedAt,img:additionalImage[3]";

export const csvFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&fields=${FIELDS}`;

/**
 * The same feed as a `.csv.gz` object. `gzip=1` sets no `content-encoding` —
 * that variant is `gzip=transport`, which fetch would undo before the pipeline
 * saw a compressed byte.
 */
export const gzipFeed = (origin: string, rows: number): string =>
  `${csvFeed(origin, rows)}&gzip=1`;

export async function csvFile(path: string, rows: number): Promise<string> {
  await writeFile(path, Readable.fromWeb(feed({ rows, bad: BAD, schema: parseFields(FIELDS) })));
  return path;
}

/**
 * Everything CSV cannot express: a nested <shipping> group, a repeated image
 * link, and an undeclared `g:` prefix on every tag.
 *
 * No throttle — `&bps=` was load-bearing on the old XML parser, whose allocation
 * rate outran the collector. `pnpm bench:memory` still throttles.
 */
export const xmlFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&format=xml&ns=g` +
  `&fields=${FIELDS},shipping.country:countryCode,shipping.price:priceIso`;

/** The same nesting as the XML feed, wrapped in `{"items":[…]}` the way JSON feeds ship. */
export const jsonFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&format=json` +
  `&fields=${FIELDS},shipping.country:countryCode,shipping.price:priceIso`;
