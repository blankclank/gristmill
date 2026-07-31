#!/usr/bin/env node
// Does a parser's footprint depend on feed length? It must not — the check that
// fails if the project's central claim stops being true.
//
//   pnpm bench:memory     # needs --expose-gc, which the script passes
//
// Read both speed columns together. Peak RSS is committed pages, not the live
// heap, so a parser churning garbage climbs with feed length while the heap
// stays flat — and throttling hides it. DESIGN.md has the case that caught.
//
// Fresh child process per size (peak RSS never comes back down), feed generated
// elsewhere, rows never buffered or collected — each of those measures the
// harness instead of the parser.

import { spawn } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { getHeapStatistics } from "node:v8";
import { csvRows, xmlRows } from "@gristmill/parsers";

const SIZES = [200_000, 600_000, 1_200_000];
const CHUNK = 64 * 1024; // what an HTTP body actually hands over
/** Roughly a fast WAN feed, and slow enough for the page scavenger to keep up. */
const THROTTLE = 40_000_000;

/** Read-ahead sizes, in bytes: that table measures the transport, not the rows. */
const BYTE_SIZES = [50_000_000, 100_000_000, 200_000_000];

type Format = "csv" | "xml";
const mb = (n: number) => +(n / 1e6).toFixed(1);

/** One measurement, in this process. Invoked as a child; see below. */
async function measure(format: Format, url: string) {
  const body = (await fetch(url)).body!;

  // Re-chunked exactly as core's `chunkBytes` does, so the number reflects the
  // pipeline rather than whatever size fetch happened to coalesce into.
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
  const reader = (format === "csv" ? csvRows : xmlRows)(source).getReader();
  const t = performance.now();
  for (;;) {
    const { done } = await reader.read();
    if (done) break;
    rows++;
    if (rows % 2000 === 0) peakRss = Math.max(peakRss, process.memoryUsage.rss());
  }
  const ms = (performance.now() - t);

  // Every row has been read and dropped, so whatever survives a full collection
  // is genuinely still referenced by the parser.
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

/** A child's stdout, as text. */
const output = (args: string[]) =>
  new Promise<string>((ok, fail) => {
    const p = spawn(process.execPath, args, { stdio: ["ignore", "pipe", "inherit"] });
    let out = "";
    p.stdout.setEncoding("utf8");
    p.stdout.on("data", (d: string) => (out += d));
    p.on("error", fail);
    p.on("close", () => ok(out));
  });

const [, , childFormat, childUrl] = process.argv;
if (childFormat) {
  console.log(JSON.stringify(await measure(childFormat as Format, childUrl!)));
} else {
  const server = fileURLToPath(import.meta.resolve("@gristmill/fixtures/server"));
  const port = 8000 + Math.floor(Math.random() * 1000);
  const origin = `http://localhost:${port}`;
  const proc = spawn(process.execPath, [server], {
    env: { ...process.env, PORT: String(port) },
    stdio: ["ignore", "ignore", "inherit"],
  });
  for (let i = 0; i < 100; i++) {
    try {
      await fetch(`${origin}/`);
      break;
    } catch {
      await sleep(20);
    }
  }

  const run = async (format: Format, rows: number, bps?: number) => {
    const url =
      `${origin}/feed?rows=${rows}&format=${format}` + (bps === undefined ? "" : `&bps=${bps}`);
    // --expose-gc so the child's `retained` column means what it says.
    const out = await output(["--expose-gc", import.meta.filename, format, url]);
    return JSON.parse(out) as Awaited<ReturnType<typeof measure>>;
  };

  console.log(
    `Node ${process.version} (V8), ${CHUNK / 1024} KB chunks, over HTTP, ` +
      `one process per measurement`,
  );
  for (const format of ["csv", "xml"] as Format[]) {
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

  // One SourceReader, consumer held under wire speed — measures undici's receive
  // queue. The tables above read at full speed and never build one at all.
  const readAhead = async (bytes: number) => {
    const script = fileURLToPath(new URL("readahead.ts", import.meta.url));
    const out = await output([script, `${origin}/feed?bytes=${bytes}`]);
    if (out.trim() === "") throw new Error(`\`node ${script}\` produced no output`);
    return JSON.parse(out) as { readMb: number; peakRssMb: number };
  };

  console.log("\nREAD-AHEAD — consumer held to 20 MB/s, source unthrottled\n");
  console.log("      feed   peak RSS");
  for (const bytes of BYTE_SIZES) {
    const r = await readAhead(bytes);
    console.log(`${`${mb(bytes)} MB`.padStart(10)}   ${`${r.peakRssMb} MB`.padStart(8)}`);
  }
  console.log(
    "\nFlat across the sweep, not the absolute number, is the result. No test in\n" +
      "the suite covers this: one that reads as fast as it can never builds a\n" +
      "read-ahead queue in the first place.",
  );

  proc.kill();
}
