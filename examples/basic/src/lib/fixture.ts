import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdirSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { Readable } from "node:stream";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { feed, parseFields } from "@gristmill/fixtures";

/** A path under the repo's gitignored `tmp/`, created on demand. */
export function scratch(name: string): string {
  const dir = join(import.meta.dirname, "../../../../tmp"); // lib → src → basic → examples → repo
  mkdirSync(dir, { recursive: true });
  return join(dir, name);
}

/**
 * A child process, not in-process: the generator otherwise starves the reader and
 * every number measures that instead. Take it with `using` — disposal kills the child.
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

/** `gzip=1` sets no `content-encoding`; the `gzip=transport` variant fetch would undo. */
export const gzipFeed = (origin: string, rows: number): string =>
  `${csvFeed(origin, rows)}&gzip=1`;

export async function csvFile(path: string, rows: number): Promise<string> {
  await writeFile(path, Readable.fromWeb(feed({ rows, bad: BAD, schema: parseFields(FIELDS) })));
  return path;
}

/** Everything CSV cannot express: a nested group, a repeated link, an undeclared `g:` prefix. */
export const xmlFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&format=xml&ns=g` +
  `&fields=${FIELDS},shipping.country:countryCode,shipping.price:priceIso`;

/** The same nesting as the XML feed, wrapped in `{"items":[…]}`. */
export const jsonFeed = (origin: string, rows: number): string =>
  `${origin}/feed?rows=${rows}&bad=${BAD}&format=json` +
  `&fields=${FIELDS},shipping.country:countryCode,shipping.price:priceIso`;
