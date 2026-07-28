import { expect, test } from "bun:test";
import { run } from "./pipeline.ts";
import type { SourceReader } from "./ports.ts";

// core has no adapters and no fixtures — an in-memory source keeps it that way.
const memorySource = (text: string, chunkSize = 64): SourceReader => {
  const bytes = new TextEncoder().encode(text);
  return {
    async stat() {
      return { size: bytes.byteLength, etag: 'W/"mem"', acceptsRanges: true };
    },
    async open() {
      let at = 0;
      return new ReadableStream<Uint8Array>({
        pull(c) {
          if (at >= bytes.byteLength) return c.close();
          c.enqueue(bytes.subarray(at, (at += chunkSize)));
        },
      });
    },
  };
};

/** Newline splitter. Enough to drive the pipeline without pulling in a parser. */
const lines = (bytes: ReadableStream<Uint8Array>): ReadableStream<string> => {
  let buf = "";
  // TextDecoderStream's writable is typed BufferSource — wider than our chunks.
  const text = bytes.pipeThrough(
    new TextDecoderStream() as unknown as ReadableWritablePair<string, Uint8Array>,
  );
  return text.pipeThrough(
    new TransformStream<string, string>({
      transform(chunk, c) {
        buf += chunk;
        const parts = buf.split("\n");
        buf = parts.pop() ?? "";
        for (const p of parts) c.enqueue(p);
      },
      flush(c) {
        if (buf) c.enqueue(buf);
      },
    }),
  );
};

const rowsText = (n: number) => Array.from({ length: n }, (_, i) => `row-${i}`).join("\n");
const ref = { kind: "file", uri: "mem://feed" } as const;

test("every row reaches the sink exactly once, in batches", async () => {
  const batches: number[] = [];
  const seen: string[] = [];

  const report = await run({
    source: memorySource(rowsText(2500)),
    ref,
    parse: lines,
    batchSize: 1000,
    quiet: true,
    sink(batch) {
      batches.push(batch.length);
      seen.push(...batch);
    },
  });

  expect(batches).toEqual([1000, 1000, 500]);
  expect(report.rows).toBe(2500);
  expect(new Set(seen).size).toBe(2500); // nothing delivered twice
  expect(report.bytes).toBe(new TextEncoder().encode(rowsText(2500)).byteLength);
});

test("a remainder smaller than one batch still flushes", async () => {
  const batches: number[] = [];
  await run({
    source: memorySource(rowsText(5)),
    ref,
    parse: lines,
    batchSize: 1000,
    quiet: true,
    sink: (b) => void batches.push(b.length),
  });
  expect(batches).toEqual([5]);
});

test("ctx.count lands in the returned report", async () => {
  const report = await run({
    source: memorySource(rowsText(100)),
    ref,
    parse: (bytes, { count }) => {
      count("streams-opened");
      return lines(bytes);
    },
    quiet: true,
    sink(batch, { count }) {
      for (const row of batch) if (row.endsWith("7")) count("lucky");
    },
  });
  expect(report.counts).toEqual({ "streams-opened": 1, lucky: 10 });
  expect(report.phases.sink).toBeDefined();
  expect(report.timeToFirstRowMs).not.toBeNull();
});

test("a failing sink surfaces instead of being swallowed", async () => {
  expect(
    run({
      source: memorySource(rowsText(5000)),
      ref,
      parse: lines,
      batchSize: 100,
      quiet: true,
      sink: () => {
        throw new Error("store is down");
      },
    }),
  ).rejects.toThrow("store is down");
});

test("stat's etag is pinned onto the read", async () => {
  let opened: string | undefined;
  const src = memorySource(rowsText(10));
  const spy: SourceReader = {
    stat: src.stat,
    open: (r) => {
      opened = r.etag;
      return src.open(r);
    },
  };
  await run({ source: spy, ref, parse: lines, quiet: true, sink: () => {} });
  expect(opened).toBe('W/"mem"');
});
