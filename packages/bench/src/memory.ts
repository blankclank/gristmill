#!/usr/bin/env bun
// Does a parser's footprint depend on how long the feed is?
//
// The claim the whole project rests on is that it does not: a 40 GB feed costs
// the same as a 40 MB one, because nothing accumulates. This is the check that
// fails if that stops being true.
//
//   bun run bench:memory
//
// It does not: every column is flat across a 6x feed length. Nothing is ever
// retained — a full collection at the end of every run leaves ~1 MB alive, and
// the bytes fetch has produced but the parser has not pulled never pass 0.5 MB,
// so backpressure is doing its job.
//
// The sweep runs at two speeds because the unthrottled column is the sensitive
// one, and it is what caught the last regression. Peak RSS is not the live heap
// — freed memory goes back to JavaScriptCore's allocator, which returns pages to
// the OS lazily, so a parser that churns garbage fast enough shows up here as
// committed pages climbing with feed length while the heap itself stays a few
// tens of MB. That is exactly what the XML column did on saxes: 222, 373, 568 MB
// for the three sizes, against a ~1 MB retained figure that looked perfectly
// healthy. Throttling below the rate at which the scavenger keeps up hid it.
// Read the two columns together or a leak-shaped allocation pattern reads clean.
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

import { heapStats } from "bun:jsc";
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
  const source = new ReadableStream<Uint8Array>({
    async pull(c) {
      if (carry === null) {
        const { done, value } = await up.read();
        if (done) return c.close();
        unread += value.byteLength;
        carry = value;
        at = 0;
      }
      const end = Math.min(at + CHUNK, carry.byteLength);
      c.enqueue(carry.subarray(at, end));
      unread -= end - at;
      if (unread > peakUnread) peakUnread = unread;
      at = end;
      if (at >= carry.byteLength) carry = null;
    },
  });

  let peakRss = 0;
  let rows = 0;
  const reader = (format === "csv" ? csvRows : xmlRows)(source).getReader();
  const t = Bun.nanoseconds();
  for (;;) {
    const { done } = await reader.read();
    if (done) break;
    rows++;
    if (rows % 2000 === 0) peakRss = Math.max(peakRss, process.memoryUsage.rss());
  }
  const ms = (Bun.nanoseconds() - t) / 1e6;

  // Every row has been read and dropped, so whatever survives a full collection
  // is genuinely still referenced by the parser.
  Bun.gc(true);
  return {
    rows,
    peakRssMb: mb(peakRss),
    peakUnreadMb: mb(peakUnread),
    retainedMb: mb(heapStats().heapSize),
    rowsPerSec: Math.round(rows / (ms / 1000)),
  };
}

const [, , childFormat, childUrl] = Bun.argv;
if (childFormat) {
  console.log(JSON.stringify(await measure(childFormat as Format, childUrl!)));
} else {
  const server = Bun.resolveSync("@gristmill/fixtures/server", import.meta.dir);
  const port = 8000 + Math.floor(Math.random() * 1000);
  const origin = `http://localhost:${port}`;
  const proc = Bun.spawn(["bun", "run", server], {
    env: { ...process.env, PORT: String(port) },
    stdout: "ignore",
    stderr: "inherit",
  });
  for (let i = 0; i < 100; i++) {
    try {
      await fetch(`${origin}/`);
      break;
    } catch {
      await Bun.sleep(20);
    }
  }

  const run = async (format: Format, rows: number, bps?: number) => {
    const url =
      `${origin}/feed?rows=${rows}&format=${format}` + (bps === undefined ? "" : `&bps=${bps}`);
    const out = await new Response(
      Bun.spawn(["bun", "run", import.meta.path, format, url], { stdout: "pipe" }).stdout,
    ).text();
    return JSON.parse(out) as Awaited<ReturnType<typeof measure>>;
  };

  console.log(
    `Bun ${Bun.version} (JavaScriptCore), ${CHUNK / 1024} KB chunks, over HTTP, ` +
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
  // is always empty and every column reads clean — the fault below went unseen
  // for four phases because of it. This is one `SourceReader` against a consumer
  // held under wire speed: no parser, no sink. Runtime and adapter are separate
  // arguments so the disagreeing cell exists. Needs `node` >= 22.6 on PATH.
  const readAhead = async (bytes: number, runtime: "bun" | "node", adapter: "bun" | "node") => {
    const script = `${import.meta.dir}/readahead.ts`;
    const url = `${origin}/feed?bytes=${bytes}`;
    const out = await new Response(
      Bun.spawn([runtime, script, url, adapter], { stdout: "pipe" }).stdout,
    ).text();
    if (out.trim() === "") {
      throw new Error(
        `\`${runtime} ${script}\` produced no output. Is ${runtime} on PATH, and (for node) 22.6 or newer?`,
      );
    }
    return JSON.parse(out) as { readMb: number; peakRssMb: number };
  };

  console.log("\nREAD-AHEAD — consumer held to 20 MB/s, source unthrottled\n");
  console.log("      feed   adapter-bun on Bun   adapter-node on Bun   adapter-node on Node");
  for (const bytes of BYTE_SIZES) {
    const bunAdapter = await readAhead(bytes, "bun", "bun");
    // The claim, run rather than asserted: the runtime bounds memory, not the
    // adapter. Worse than the cell on its left — Bun's compat buffers harder.
    const nodeAdapterOnBun = await readAhead(bytes, "bun", "node");
    const nodeAdapter = await readAhead(bytes, "node", "node");
    console.log(
      `${`${mb(bytes)} MB`.padStart(10)}   ${`${bunAdapter.peakRssMb} MB`.padStart(18)}` +
        `   ${`${nodeAdapterOnBun.peakRssMb} MB`.padStart(18)}` +
        `   ${`${nodeAdapter.peakRssMb} MB`.padStart(20)}`,
    );
  }
  console.log(
    "\nOnly the last column stays flat. The first two climb with feed size because\n" +
      "Bun fills a response body whether or not anyone is reading it — which is a\n" +
      "property of the runtime, so porting the reader to `node:http` does not escape\n" +
      "it. If the last column starts climbing, its socket pause stopped reaching the\n" +
      "consumer's demand, and that is the one thing the adapter is for. See DESIGN.md.",
  );

  proc.kill();
}
