import { expect, test } from "bun:test";
import type { StandardSchemaV1 } from "@standard-schema/spec";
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

/** Spin, don't sleep: the timing tests need work the event loop can't yield out of. */
const burn = (ms: number) => {
  const t = performance.now();
  while (performance.now() - t < ms);
};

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
  await expect(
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

// --- normalize + schema ------------------------------------------------------

type Parsed = { n: number };

/**
 * A Standard Schema in 20 lines. The point of the port: the pipeline never
 * learns which validator you picked, and a test doesn't need one at all.
 */
const evenNumbers: StandardSchemaV1<unknown, Parsed> = {
  "~standard": {
    version: 1,
    vendor: "test",
    validate: (value) => {
      const v = value as Parsed;
      if (typeof v?.n !== "number" || Number.isNaN(v.n)) {
        return { issues: [{ message: "not a number", path: ["n"] }] };
      }
      if (v.n % 2 !== 0) return { issues: [{ message: "odd", path: ["n"] }] };
      return { value: v };
    },
  },
};

test("schema splits the batch and types what the sink receives", async () => {
  const kept: Parsed[] = [];

  const report = await run({
    source: memorySource(rowsText(100)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
    schema: evenNumbers,
    quiet: true,
    sink(batch) {
      // batch is Parsed[], inferred from the schema — not string[], not unknown[].
      for (const row of batch) kept.push(row);
    },
  });

  expect(kept.length).toBe(50);
  expect(kept.every((r) => r.n % 2 === 0)).toBe(true);
  // issues.rows is the only rejection count — counts is for the caller's tallies.
  expect(report.counts.rejected).toBeUndefined();
  expect(report.issues.rows).toBe(50);
  expect(report.issues.byPath).toEqual({ n: 50 });
  // Throughput counts rows read, not rows kept.
  expect(report.rows).toBe(100);
  expect(report.phases.normalize).toBeDefined();
  expect(report.phases.validate).toBeDefined();
});

test("the issue sample is bounded but the counts are complete", async () => {
  const report = await run({
    source: memorySource(rowsText(5000)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
    schema: evenNumbers,
    batchSize: 100,
    sampleIssues: 10,
    quiet: true,
    sink: () => {},
  });

  // A feed where everything fails must not OOM the process reporting on it.
  expect(report.issues.sample.length).toBe(10);
  expect(report.issues.rows).toBe(2500);
  expect(report.issues.byPath.n).toBe(2500);
  expect(report.issues.sample[0]).toEqual({ row: 1, path: "n", message: "odd" });
});

test("row numbers in issues are absolute, not batch-relative", async () => {
  const report = await run({
    source: memorySource(rowsText(300)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
    schema: evenNumbers,
    batchSize: 100,
    quiet: true,
    sink: () => {},
  });
  expect(report.issues.sample.map((s) => s.row).slice(0, 3)).toEqual([1, 3, 5]);
  expect(report.issues.sample.at(-1)!.row).toBe(299);
});

test("without a schema, transform in parse — the element type follows", async () => {
  // `normalize` is a pre-validation step and the types forbid it without a
  // schema: its output would have nothing to become, and the sink would still
  // be typed as raw rows. Mapping the stream keeps Raw honest instead.
  const seen: number[] = [];
  await run({
    source: memorySource(rowsText(10)),
    ref,
    parse: (bytes) =>
      lines(bytes).pipeThrough(
        new TransformStream<string, number>({
          transform: (row, c) => c.enqueue(Number(row.replace("row-", ""))),
        }),
      ),
    quiet: true,
    sink: (batch) => void seen.push(...batch),
  });
  expect(seen).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]); // numbers, not strings
});

test("an async schema is awaited, a sync one is not", async () => {
  let sawPromise = false;
  const asyncSchema: StandardSchemaV1<unknown, string> = {
    "~standard": {
      version: 1,
      vendor: "test",
      validate: async (value) => {
        sawPromise = true;
        return { value: value as string };
      },
    },
  };

  const report = await run({
    source: memorySource(rowsText(20)),
    ref,
    parse: lines,
    schema: asyncSchema,
    quiet: true,
    sink: () => {},
  });
  expect(sawPromise).toBe(true);
  expect(report.issues.rows).toBe(0);
  expect(report.rows).toBe(20);
});

/**
 * `validate` as a prototype method rather than a closure — legal per the spec,
 * and it throws if the pipeline detaches it from its props object. An arrow
 * property would not catch that: it captures `this` lexically and survives.
 */
class MaxProps {
  readonly version = 1 as const;
  readonly vendor = "test";
  constructor(private readonly max: number) {}
  validate(value: unknown): StandardSchemaV1.Result<number> {
    const n = Number(value);
    return n <= this.max ? { value: n } : { issues: [{ message: "too big", path: ["n"] }] };
  }
}

test("a schema whose validate is a method keeps its receiver", async () => {
  const report = await run({
    source: memorySource(rowsText(10)),
    ref,
    parse: lines,
    normalize: (row: string) => row.replace("row-", ""),
    schema: { "~standard": new MaxProps(4) },
    quiet: true,
    sink: () => {},
  });
  expect(report.issues.rows).toBe(5); // 5..9 rejected, 0..4 kept
});

test("fetch and parse are separated — a slow source shows up as fetch", async () => {
  const text = rowsText(2000);
  const bytes = new TextEncoder().encode(text);

  // 20ms per chunk of waiting, ~10 chunks. Nothing else in the run is slow, so
  // if this landed in `parse` the split would be meaningless.
  const slow: SourceReader = {
    async stat() {
      return { size: bytes.byteLength, acceptsRanges: false };
    },
    async open() {
      let at = 0;
      return new ReadableStream<Uint8Array>({
        async pull(c) {
          if (at >= bytes.byteLength) return c.close();
          await Bun.sleep(20);
          c.enqueue(bytes.subarray(at, (at += 4096)));
        },
      });
    },
  };

  const report = await run({
    source: slow,
    ref,
    parse: lines,
    quiet: true,
    sink: () => {},
  });

  expect(report.phases.fetch!.ms).toBeGreaterThan(100);
  expect(report.phases.parse!.ms).toBeLessThan(report.phases.fetch!.ms);
  // Phases still account for the whole run rather than double-counting it.
  const summed = Object.values(report.phases).reduce((a, p) => a + p.ms, 0);
  expect(summed).toBeLessThanOrEqual(report.ms + 5);
});

test("time spent in the flush is not charged to fetch", async () => {
  // A read stays in flight while normalize and validate run. Billing it end to
  // end put the flush in `fetch`, and since parse is the remainder, parse paid
  // for the same error a second time: 200ms of parsing reported as 81ms.

  // Asynchronous but never slow, which is what a buffered HTTP body is. A
  // source that enqueues synchronously can't reproduce this: the read has to
  // still be outstanding when the loop stops reading and flushes.
  const bytes = new TextEncoder().encode(rowsText(4000));
  const ready: SourceReader = {
    async stat() {
      return { size: bytes.byteLength, acceptsRanges: false };
    },
    async open() {
      let at = 0;
      return new ReadableStream<Uint8Array>({
        async pull(c) {
          // A zero timer, not Promise.resolve(): a microtask resolves at the
          // next await and is never in flight during the flush, while a real
          // socket read resolves on IO and is.
          await Bun.sleep(0);
          if (at >= bytes.byteLength) return c.close();
          c.enqueue(bytes.subarray(at, (at += 4096)));
        },
      });
    },
  };

  const report = await run({
    source: ready,
    ref,
    parse: lines,
    batchSize: 1000,
    // 20ms per batch, four batches. The source is memory, so nothing waits.
    normalize: (row) => {
      burn(0.02);
      return row;
    },
    schema: {
      "~standard": { version: 1, vendor: "test", validate: (value) => ({ value: value as string }) },
    } satisfies StandardSchemaV1<unknown, string>,
    quiet: true,
    sink: () => {},
  });

  expect(report.phases.normalize!.ms).toBeGreaterThan(50);
  // Under 20ms across the whole run: an in-memory source never makes anyone
  // wait, so anything larger is flush time that leaked into the read window.
  expect(report.phases.fetch!.ms).toBeLessThan(20);
});

test("time-to-first-row is the first row, not the first batch", async () => {
  // The number exists to say whether the parser streamed or buffered. Taking it
  // when the batch flushes charges it a thousand rows of normalize, validate and
  // sink, so a perfectly streaming parser looks like a slow one.

  const report = await run({
    source: memorySource(rowsText(2000)),
    ref,
    parse: lines,
    batchSize: 1000,
    // 100ms per batch. Rows reach the loop long before any of it runs.
    normalize: (row) => {
      burn(0.1);
      return row;
    },
    schema: {
      "~standard": { version: 1, vendor: "test", validate: (value) => ({ value: value as string }) },
    } satisfies StandardSchemaV1<unknown, string>,
    quiet: true,
    sink: () => {},
  });

  expect(report.phases.normalize!.ms).toBeGreaterThan(100);
  // Well inside one batch's normalize: taking it at flush time cannot land here.
  expect(report.timeToFirstRowMs).toBeLessThan(50);
});

test("chunkBytes caps what parse is handed, whatever the source answers with", async () => {
  // The source hands over the whole feed in one read, which is what fetch does
  // against a fast server. Without the cap, every stage downstream sizes its
  // working set to that, not to chunkBytes.
  const text = rowsText(500);
  const total = new TextEncoder().encode(text).byteLength;
  const sizes: number[] = [];
  const spy = (bytes: ReadableStream<Uint8Array>) =>
    lines(
      bytes.pipeThrough(
        new TransformStream<Uint8Array, Uint8Array>({
          transform(chunk, c) {
            sizes.push(chunk.byteLength);
            c.enqueue(chunk);
          },
        }),
      ),
    );

  const report = await run({
    source: memorySource(text, total), // one read, entire feed
    ref,
    parse: spy,
    chunkBytes: 256,
    quiet: true,
    sink: () => {},
  });

  expect(report.rows).toBe(500);
  expect(report.bytes).toBe(total); // counted where they arrived, not per slice
  expect(Math.max(...sizes)).toBe(256);
  expect(sizes.length).toBe(Math.ceil(total / 256));
});

test("a chunkBytes that cannot make progress is refused, not hung", async () => {
  // end = min(carryAt + 0, len) === carryAt, so pull enqueues an empty view and
  // never advances: 100,000 empty chunks and still going, in a run that has no
  // way to fail on its own.
  for (const chunkBytes of [0, -1, NaN]) {
    await expect(
      run({
        source: memorySource(rowsText(10)),
        ref,
        parse: lines,
        chunkBytes,
        quiet: true,
        sink: () => {},
      }),
    ).rejects.toThrow(/chunkBytes must be at least 1/);
  }
});
