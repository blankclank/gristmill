#!/usr/bin/env node
// Does a parser's footprint depend on how long the feed is?
//
// The claim the whole project rests on is that it does not: a 40 GB feed costs
// the same as a 40 MB one, because nothing accumulates. This is the check that
// fails if that stops being true.
//
//   pnpm bench:memory     # needs --expose-gc, which the script passes
//
// It does not: every column is flat across a 6x feed length. Nothing is ever
// retained — a full collection at the end of every run leaves ~1 MB alive, and
// the bytes fetch has produced but the parser has not pulled never pass 0.5 MB,
// so backpressure is doing its job.
//
// The sweep runs at two speeds because the unthrottled column is the sensitive
// one, and it is what caught the last regression. Peak RSS is not the live heap
// — freed memory goes back to the allocator, which returns pages to the OS
// lazily, so a parser that churns garbage fast enough shows up here as committed
// pages climbing with feed length while the heap itself stays a few tens of MB.
// That is exactly what the XML column did on saxes: 222, 373, 568 MB for the
// three sizes, against a ~1 MB retained figure that looked perfectly healthy.
// Throttling below the rate at which the scavenger keeps up hid it. Read the two
// columns together or a leak-shaped allocation pattern reads clean. (Those
// figures were taken on JavaScriptCore; the shape of the trap is not specific
// to it, but the numbers have not been re-taken on V8.)
//
// Three things this deliberately does not do, all because they measure the
// harness rather than the parser:
//
//   - generate the feed in this process. It competes for the same event loop,
//     which quietly throttles the pipeline and makes every number look flat for
//     the wrong reason.
//   - buffer the feed first. At 1M XML rows the input array is 488 MB, larger
//     than everything else in the process combined.
//   - collect the rows. That measures an array.
//
// Every size runs in a fresh child process: peak RSS never comes back down, so
// two runs in one process measure the first plus the second, which is how a
// monotonic series can look like growth when it is only accumulation.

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

  // The tables above drain as fast as the parser goes, so their read-ahead queue
  // is always empty and every column reads clean — the fault this catches went
  // unseen for four phases because of it. This is one `SourceReader` against a
  // consumer held under wire speed: no parser, no sink.
  //
  // Nothing here bounds memory on purpose. `httpSource` hands `res.body` over as
  // fetch produced it, so this column is undici's receive queue, measured. Flat
  // is the whole assertion — if it starts tracking feed length, the runtime
  // stopped bounding reads and the project's one guarantee is gone. That is
  // exactly what Bun did, and why this table exists. See DESIGN.md.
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
