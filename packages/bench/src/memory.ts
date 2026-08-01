#!/usr/bin/env node
// Does a parser's footprint depend on feed length? It must not.
//
//   pnpm bench:memory     # needs --expose-gc, which the script passes
//
// Peak RSS is committed pages, so a garbage-churning parser climbs with feed
// length while the heap stays flat. Fresh child per size: peak RSS never comes down.

import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { getHeapStatistics } from "node:v8";
import { startFixture } from "@gristmill/fixtures/spawn";
import { csvRows, jsonRows, jsonlRows, xmlRows } from "@gristmill/parsers";

const SIZES = [200_000, 600_000, 1_200_000];
const CHUNK = 64 * 1024; // what an HTTP body actually hands over
/** Roughly a fast WAN feed, and slow enough for the page scavenger to keep up. */
const THROTTLE = 40_000_000;

/**
 * Read-ahead sizes, in bytes: that table measures the transport, not the rows. It runs to 800 MB
 * because the gzip column only looks flat below 200.
 */
const BYTE_SIZES = [50_000_000, 100_000_000, 200_000_000, 400_000_000, 800_000_000];

const FORMATS = ["csv", "xml", "json", "jsonl"] as const;
type Format = (typeof FORMATS)[number];
const mb = (n: number) => +(n / 1e6).toFixed(1);

/** The fixture wraps its JSON rows in `{"items":[…]}`; the others need no options. */
const parserFor = (format: Format) =>
  format === "csv"
    ? csvRows
    : format === "xml"
      ? xmlRows
      : format === "jsonl"
        ? jsonlRows
        : (s: ReadableStream<Uint8Array>) => jsonRows(s, { path: "items" });

/** One measurement, in this process. Invoked as a child; see below. */
async function measure(format: Format, url: string) {
  const body = (await fetch(url)).body!;

  // Re-chunked as core's `chunkBytes` does, not as fetch happened to coalesce.
  let unread = 0;
  let peakUnread = 0;
  let carry: Uint8Array | null = null;
  let at = 0;
  const up = body.getReader();

  /** One upstream chunk, or null at end of stream. */
  const next = async (): Promise<Uint8Array | null> => {
    const { done, value } = await up.read();
    // `value` is not narrowed by `done` under @types/node's stream/web types.
    if (done || value === undefined) return null;
    unread += value.byteLength;
    at = 0;
    return value;
  };

  const source = new ReadableStream<Uint8Array>({
    async pull(c) {
      const buf = carry ?? (await next());
      if (buf === null) return c.close();
      carry = buf;

      const end = Math.min(at + CHUNK, buf.byteLength);
      c.enqueue(buf.subarray(at, end));
      unread -= end - at;
      if (unread > peakUnread) peakUnread = unread;
      at = end;
      if (at >= buf.byteLength) carry = null;
    },
  });

  let peakRss = 0;
  let rows = 0;
  const t = performance.now();
  for await (const _ of parserFor(format)(source)) {
    rows++;
    if (rows % 2000 === 0) peakRss = Math.max(peakRss, process.memoryUsage.rss());
  }
  const ms = (performance.now() - t);

  // Every row has been dropped, so what survives a collection is still held by the parser.
  if (typeof globalThis.gc !== "function") {
    throw new Error("run with --expose-gc, or `retained` measures uncollected garbage");
  }
  globalThis.gc();
  return {
    rows,
    peakRssMb: mb(peakRss),
    peakUnreadMb: mb(peakUnread),
    retainedMb: mb(getHeapStatistics().used_heap_size),
    rowsPerSec: Math.round(rows / (ms / 1000)),
  };
}

const output = (args: string[]) =>
  new Promise<string>((ok, fail) => {
    const p = spawn(process.execPath, args, { stdio: ["ignore", "pipe", "inherit"] });
    let out = "";
    p.stdout.setEncoding("utf8");
    p.stdout.on("data", (d: string) => (out += d));
    p.on("error", fail);
    p.on("close", () => ok(out));
  });

// Both arguments means a child run; one alone names the only format to table.
const [, , childFormat, childUrl] = process.argv;
if (childFormat && childUrl) {
  console.log(JSON.stringify(await measure(childFormat as Format, childUrl)));
} else {
  const only = childFormat?.toLowerCase();
  if (only && !(FORMATS as readonly string[]).includes(only)) {
    throw new Error(`unknown format: ${only}. Pick from ${FORMATS.join(", ")}.`);
  }
  const { origin, [Symbol.dispose]: killServer } = await startFixture();

  const run = async (format: Format, rows: number, bps?: number) => {
    const url =
      `${origin}/feed?rows=${rows}&format=${format}` + (bps === undefined ? "" : `&bps=${bps}`);
    const out = await output(["--expose-gc", import.meta.filename, format, url]);
    return JSON.parse(out) as Awaited<ReturnType<typeof measure>>;
  };

  console.log(
    `Node ${process.version} (V8), ${CHUNK / 1024} KB chunks, over HTTP, ` +
      `one process per measurement`,
  );
  for (const format of FORMATS.filter((f) => only === undefined || f === only)) {
    console.log(`\n${format.toUpperCase()}\n`);
    console.log(
      "     rows   full speed             throttled to 40 MB/s      unread   retained",
    );
    for (const rows of SIZES) {
      const fast = await run(format, rows);
      const slow = await run(format, rows, THROTTLE);
      const cell = (r: Awaited<ReturnType<typeof measure>>) =>
        `${`${r.peakRssMb} MB`.padStart(9)} @ ${r.rowsPerSec.toLocaleString().padStart(7)}/s`;
      console.log(
        `${rows.toLocaleString().padStart(9)}   ${cell(fast)}   ${cell(slow)}   ` +
          `${`${Math.max(fast.peakUnreadMb, slow.peakUnreadMb)} MB`.padStart(7)}   ` +
          `${`${Math.max(fast.retainedMb, slow.retainedMb)} MB`.padStart(8)}`,
      );
    }
  }

  // Consumer held under wire speed: measures undici's receive queue, and the decompress path.
  const readAhead = async (bytes: number, gzip = false) => {
    const script = fileURLToPath(new URL("readahead.ts", import.meta.url));
    const out = await output([script, `${origin}/feed?bytes=${bytes}${gzip ? "&gzip=1" : ""}`]);
    if (out.trim() === "") throw new Error(`\`node ${script}\` produced no output`);
    return JSON.parse(out) as {
      wireMb: number; readMb: number; peakRssMb: number; peakExternalMb: number;
    };
  };

  // Skipped when a format was named: it parses nothing, so it has no format.
  if (only === undefined) {
    console.log("\nREAD-AHEAD — consumer held to 20 MB/s, source unthrottled\n");
    console.log("      feed   plain RSS   plain ext       wire   gzip RSS   gzip ext");
    for (const bytes of BYTE_SIZES) {
      const flat = await readAhead(bytes);
      const gz = await readAhead(bytes, true);
      const cell = (r: { peakRssMb: number; peakExternalMb: number }) =>
        `${`${r.peakRssMb} MB`.padStart(8)}   ${`${r.peakExternalMb} MB`.padStart(8)}`;
      console.log(
        `${`${mb(bytes)} MB`.padStart(10)}   ${cell(flat)}   ` +
          `${`${gz.wireMb} MB`.padStart(8)}   ${cell(gz)}`,
      );
    }
    console.log(
      "\nFlat across the sweep, not the absolute number, is the result. The plain column is.\n" +
        "The gzip one rises with the feed rather than levelling off, and the external column\n" +
        "says why: inflate buffers are off-heap, so they are collectable but exert little GC\n" +
        "pressure. Unconstrained, as here — under a memory limit the collector has a reason to\n" +
        "run, which is untested. See ROADMAP feature 7. No test in the suite covers any of this:\n" +
        "one that reads as fast as it can never builds a read-ahead queue in the first place.",
    );
  }

  killServer();
}
