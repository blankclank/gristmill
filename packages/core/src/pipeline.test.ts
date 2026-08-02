import { setTimeout as sleep } from "node:timers/promises";
import { test } from "node:test";
import assert from "node:assert/strict";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { Decompress } from "./decompress.ts";
import { createLogger, noopLogger } from "./logger.ts";
import { run } from "./pipeline.ts";
import { TruncatedRead, type SourceReader } from "./ports.ts";

const memorySource = (text: string, chunkSize = 64): SourceReader => {
  const bytes = new TextEncoder().encode(text);
  const stat = { size: bytes.byteLength, etag: 'W/"mem"', acceptsRanges: true };
  return {
    async stat() {
      return stat;
    },
    async open() {
      let at = 0;
      return {
        stat,
        stream: new ReadableStream<Uint8Array>({
          pull(c) {
            if (at >= bytes.byteLength) return c.close();
            c.enqueue(bytes.subarray(at, (at += chunkSize)));
          },
        }),
      };
    },
  };
};

// Decoding and splitting in one stage, the way every shipped parser does it. Two chained
// stages leak an unhandled rejection when the source reader is cancelled mid-flight, from
// node 26.4.0 on — no parser builds that shape, so neither should the stand-in for one.
const lines = (bytes: ReadableStream<Uint8Array>): ReadableStream<string> => {
  const decoder = new TextDecoder();
  let buf = "";
  return bytes.pipeThrough(
    new TransformStream<Uint8Array, string>({
      transform(chunk, c) {
        buf += decoder.decode(chunk, { stream: true });
        const parts = buf.split("\n");
        buf = parts.pop() ?? "";
        for (const p of parts) c.enqueue(p);
      },
      flush(c) {
        buf += decoder.decode();
        if (buf) c.enqueue(buf);
      },
    }),
  );
};

const rowsText = (n: number) => Array.from({ length: n }, (_, i) => `row-${i}`).join("\n");
const ref = { uri: "mem://feed" } as const;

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
    logger: noopLogger,
    sink(batch) {
      batches.push(batch.length);
      seen.push(...batch);
    },
  });

  assert.deepEqual(batches, [1000, 1000, 500]);
  assert.equal(report.rows, 2500);
  assert.equal(new Set(seen).size, 2500);
  assert.equal(report.bytes, new TextEncoder().encode(rowsText(2500)).byteLength);
});

test("a remainder smaller than one batch still flushes", async () => {
  const batches: number[] = [];
  await run({
    source: memorySource(rowsText(5)),
    ref,
    parse: lines,
    batchSize: 1000,
    logger: noopLogger,
    sink: (b) => void batches.push(b.length),
  });
  assert.deepEqual(batches, [5]);
});

test("a body shorter than the source stated fails the run", async () => {
  // Restated size only: the rows still parse, which is the whole problem.
  const resize = (text: string, size: number | undefined): SourceReader => {
    const inner = memorySource(text);
    return {
      stat: (r) => inner.stat(r),
      async open(r) {
        const { stream, stat } = await inner.open(r);
        return { stream, stat: { ...stat, size } };
      },
    };
  };

  await assert.rejects(
    run({ source: resize(rowsText(10), 9999), ref, parse: lines, logger: noopLogger, sink() {} }),
    TruncatedRead,
  );
  await run({
    source: resize(rowsText(10), undefined),
    ref,
    parse: lines,
    logger: noopLogger,
    sink() {},
  });
});

test("ctx.count lands in the returned report", async () => {
  const report = await run({
    source: memorySource(rowsText(100)),
    ref,
    parse: (bytes, { count }) => {
      count("streams-opened");
      return lines(bytes);
    },
    logger: noopLogger,
    sink(batch, { count }) {
      for (const row of batch) if (row.endsWith("7")) count("lucky");
    },
  });
  assert.deepEqual(report.counts, { "streams-opened": 1, lucky: 10 });
  assert.notEqual(report.phases.sink, undefined);
  assert.notEqual(report.timeToFirstRowMs, null);
});

test("ctx.time accumulates across batches, and stays out of the phases", async () => {
  const report = await run({
    source: memorySource(rowsText(30)),
    ref,
    parse: lines,
    batchSize: 10,
    logger: noopLogger,
    sink(_batch, { time }) {
      const stop = time("encode");
      burn(5);
      stop();
    },
  });

  assert.deepEqual(Object.keys(report.timings), ["encode"]);
  assert.equal(report.timings.encode! >= 12, true); // three batches, 5 ms each
  // A caller's span is a breakdown of the phase it ran in, not a row beside it.
  assert.equal(report.phases.encode, undefined);
  assert.equal(report.phases.sink!.ms >= report.timings.encode!, true);
});

test("normalize is handed the same ctx as the sink", async () => {
  const report = await run({
    source: memorySource(rowsText(20)),
    ref,
    parse: lines,
    batchSize: 10,
    // What a lossy read costs is only visible from inside it: this row still validates.
    normalize: (row: string, { count, time }) => {
      const stop = time("coerce");
      const n = Number(row.replace("row-", ""));
      if (n % 4 === 0) count("rounded");
      stop();
      return { n };
    },
    schema: evenNumbers,
    logger: noopLogger,
    sink: () => {},
  });

  assert.equal(report.counts.rounded, 5);
  assert.notEqual(report.timings.coerce, undefined);
});

test("a failed run says how far it got, since the report dies with the throw", async () => {
  const logged: string[] = [];

  await assert.rejects(
    run({
      source: memorySource(rowsText(1000)),
      ref,
      parse: lines,
      batchSize: 100,
      normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
      schema: evenNumbers,
      logger: createLogger({ level: "error", pretty: false, sink: (l) => logged.push(l) }),
      sink(batch, { count }) {
        if (batch[0]!.n >= 200) throw new Error("store is down");
        count("kept", batch.length);
      },
    }),
    /store is down/,
  );

  const failed = JSON.parse(logged.at(-1)!) as Record<string, unknown>;
  assert.equal(failed.msg, "ingest failed");
  assert.equal(failed.rows, 200); // the two batches that landed, not the one that threw
  assert.equal(failed.rejected, 150); // three batches validated, 50 odd rows each
  assert.equal(failed.kept, 100);
});

test("a failing sink surfaces instead of being swallowed", async () => {
  await assert.rejects(
    run({
      source: memorySource(rowsText(5000)),
      ref,
      parse: lines,
      batchSize: 100,
      logger: noopLogger,
      sink: () => {
        throw new Error("store is down");
      },
    }),
    /store is down/,
  );
});

test("a sink that throws closes the source instead of leaving the socket open", async () => {
  const bytes = new TextEncoder().encode(rowsText(5000));
  const stat = { size: bytes.byteLength, acceptsRanges: true };
  let cancelled = false;
  const source: SourceReader = {
    async stat() {
      return stat;
    },
    async open() {
      let at = 0;
      return {
        stat,
        stream: new ReadableStream<Uint8Array>({
          pull(c) {
            if (at >= bytes.byteLength) return c.close();
            c.enqueue(bytes.subarray(at, (at += 64)));
          },
          cancel: () => void (cancelled = true),
        }),
      };
    },
  };

  await assert.rejects(
    run({
      source,
      ref,
      parse: lines,
      batchSize: 100,
      logger: noopLogger,
      sink: () => {
        throw new Error("store is down");
      },
    }),
    /store is down/,
  );
  assert.equal(cancelled, true);
});

test("the caller's etag is pinned onto the read, and nothing else is asked", async () => {
  let opened;
  let statted = 0;
  const src = memorySource(rowsText(10));
  const spy: SourceReader = {
    stat: (r) => {
      statted++;
      return src.stat(r);
    },
    open: (r) => {
      opened = r.etag;
      return src.open(r);
    },
  };
  await run({
    source: spy,
    ref: { uri: "mem://feed", etag: 'W/"pinned"' },
    parse: lines,
    logger: noopLogger,
    sink: () => {},
  });
  assert.equal(opened, 'W/"pinned"');
  assert.equal(statted, 0);
});

test("the report carries the stat open() returned", async () => {
  const report = await run({
    source: memorySource(rowsText(10)),
    ref,
    parse: lines,
    logger: noopLogger,
    sink: () => {},
  });
  assert.deepEqual(report.source, {
    size: rowsText(10).length,
    etag: 'W/"mem"',
    acceptsRanges: true,
  });
});

type Parsed = { n: number };

/** Declares its input, so `Draft` has keys to hold `normalize` to. */
const evenNumbers: StandardSchemaV1<Parsed, Parsed> = {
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
    logger: noopLogger,
    sink(batch) {
      // batch is Parsed[], inferred from the schema.
      for (const row of batch) kept.push(row);
    },
  });

  assert.equal(kept.length, 50);
  assert.equal(kept.every((r) => r.n % 2 === 0), true);
  assert.equal(report.counts.rejected, undefined);
  assert.equal(report.issues.rows, 50);
  assert.deepEqual(report.issues.byPath, { n: 50 });
  assert.equal(report.rows, 100); // rows read, not rows kept
  assert.notEqual(report.phases.normalize, undefined);
  assert.notEqual(report.phases.validate, undefined);
});

// Never called — `tsc` is the assertion.
const _keyCheck = () =>
  run({
    source: memorySource(""),
    ref,
    parse: lines,
    // @ts-expect-error 'm' is not a key of the schema's input
    normalize: (row: string) => ({ m: Number(row) }),
    schema: evenNumbers,
    logger: noopLogger,
    sink: () => {},
  });

// A schema declaring no input checks nothing, a dropped row included.
const _inertCheck = () =>
  run({
    source: memorySource(""),
    ref,
    parse: lines,
    normalize: (row: string) => (row ? { n: Number(row) } : undefined),
    schema: { "~standard": new MaxProps(4) },
    logger: noopLogger,
    sink: () => {},
  });

test("normalize is held to the schema's keys, and its values are left to the schema", async () => {
  const report = await run({
    source: memorySource(rowsText(10)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: row === "row-4" ? undefined : Number(row.slice(4)) }),
    schema: evenNumbers,
    logger: noopLogger,
    sink: () => {},
  });

  assert.equal(report.issues.rows, 6); // the five odd rows, plus the one that would not parse
  assert.deepEqual(report.issues.byPath, { n: 6 });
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
    logger: noopLogger,
    sink: () => {},
  });

  assert.equal(report.issues.sample.length, 10);
  assert.equal(report.issues.rows, 2500);
  assert.equal(report.issues.byPath.n, 2500);
  assert.deepEqual(report.issues.sample[0], { row: 1, path: "n", message: "odd" });
});

test("row numbers in issues are absolute, not batch-relative", async () => {
  const report = await run({
    source: memorySource(rowsText(300)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
    schema: evenNumbers,
    batchSize: 100,
    logger: noopLogger,
    sink: () => {},
  });
  assert.deepEqual(report.issues.sample.map((s) => s.row).slice(0, 3), [1, 3, 5]);
  assert.equal(report.issues.sample.at(-1)!.row, 299);
});

test("without a schema, transform in parse — the element type follows", async () => {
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
    logger: noopLogger,
    sink: (batch) => void seen.push(...batch),
  });
  assert.deepEqual(seen, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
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
    logger: noopLogger,
    sink: () => {},
  });
  assert.equal(sawPromise, true);
  assert.equal(report.issues.rows, 0);
  assert.equal(report.rows, 20);
});

/** `validate` as a prototype method: it throws if the pipeline detaches it. */
class MaxProps {
  readonly version = 1 as const;
  readonly vendor = "test";
  // A `#` field, not a parameter property: see `erasableSyntaxOnly` in tsconfig.base.json.
  readonly #max: number;
  constructor(max: number) {
    this.#max = max;
  }
  validate(value: unknown): StandardSchemaV1.Result<number> {
    const n = Number(value);
    return n <= this.#max ? { value: n } : { issues: [{ message: "too big", path: ["n"] }] };
  }
}

test("a schema whose validate is a method keeps its receiver", async () => {
  const report = await run({
    source: memorySource(rowsText(10)),
    ref,
    parse: lines,
    normalize: (row: string) => row.replace("row-", ""),
    schema: { "~standard": new MaxProps(4) },
    logger: noopLogger,
    sink: () => {},
  });
  assert.equal(report.issues.rows, 5);
});

test("fetch and parse are separated — a slow source shows up as fetch", async () => {
  const text = rowsText(2000);
  const bytes = new TextEncoder().encode(text);

  const slow: SourceReader = {
    async stat() {
      return { size: bytes.byteLength, acceptsRanges: false };
    },
    async open() {
      let at = 0;
      return {
        stat: { size: bytes.byteLength, acceptsRanges: false },
        stream: new ReadableStream<Uint8Array>({
          async pull(c) {
            if (at >= bytes.byteLength) return c.close();
            await sleep(20);
            c.enqueue(bytes.subarray(at, (at += 4096)));
          },
        }),
      };
    },
  };

  const report = await run({
    source: slow,
    ref,
    parse: lines,
    logger: noopLogger,
    sink: () => {},
  });

  assert.ok(report.phases.fetch!.ms > 100, `fetch was ${report.phases.fetch!.ms}ms`);
  assert.ok(report.phases.parse!.ms < report.phases.fetch!.ms, `parse ${report.phases.parse!.ms}ms, fetch ${report.phases.fetch!.ms}ms`);
  const summed = Object.values(report.phases).reduce((a, p) => a + p.ms, 0);
  assert.ok(summed <= report.ms + 5, `phases summed to ${summed}, run was ${report.ms}ms`);
});

test("time spent in the flush is not charged to fetch", async () => {
  // Asynchronous but never slow, like a buffered HTTP body: a source that
  // enqueues synchronously has no read outstanding during the flush.
  const bytes = new TextEncoder().encode(rowsText(4000));
  const ready: SourceReader = {
    async stat() {
      return { size: bytes.byteLength, acceptsRanges: false };
    },
    async open() {
      let at = 0;
      return {
        stat: { size: bytes.byteLength, acceptsRanges: false },
        stream: new ReadableStream<Uint8Array>({
          async pull(c) {
            // A zero timer, not Promise.resolve(): a microtask is never in flight during the flush.
            await sleep(0);
            if (at >= bytes.byteLength) return c.close();
            c.enqueue(bytes.subarray(at, (at += 4096)));
          },
        }),
      };
    },
  };

  const report = await run({
    source: ready,
    ref,
    parse: lines,
    batchSize: 1000,
    // 20ms per batch, four batches.
    normalize: (row) => {
      burn(0.02);
      return row;
    },
    schema: {
      "~standard": { version: 1, vendor: "test", validate: (value) => ({ value: value as string }) },
    } satisfies StandardSchemaV1<unknown, string>,
    logger: noopLogger,
    sink: () => {},
  });

  assert.ok(
    report.phases.normalize!.ms > 50,
    `normalize was ${report.phases.normalize!.ms}ms`,
  );
  // Relative rather than a millisecond bound: a zero timer takes milliseconds under load.
  assert.ok(
    report.phases.fetch!.ms < report.phases.normalize!.ms / 2,
    `fetch ${report.phases.fetch!.ms}ms against normalize ${report.phases.normalize!.ms}ms`,
  );
});

test("time-to-first-row is the first row, not the first batch", async () => {
  const report = await run({
    source: memorySource(rowsText(2000)),
    ref,
    parse: lines,
    batchSize: 1000,
    // 100ms per batch.
    normalize: (row) => {
      burn(0.1);
      return row;
    },
    schema: {
      "~standard": { version: 1, vendor: "test", validate: (value) => ({ value: value as string }) },
    } satisfies StandardSchemaV1<unknown, string>,
    logger: noopLogger,
    sink: () => {},
  });

  assert.ok(report.phases.normalize!.ms > 100, `normalize was ${report.phases.normalize!.ms}ms`);
  assert.ok(report.timeToFirstRowMs! < 50, `ttfr was ${report.timeToFirstRowMs}ms`);
});

test("chunkBytes caps what parse is handed, whatever the source answers with", async () => {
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
    logger: noopLogger,
    sink: () => {},
  });

  assert.equal(report.rows, 500);
  assert.equal(report.bytes, total); // counted where they arrived, not per slice
  assert.equal(Math.max(...sizes), 256);
  assert.equal(sizes.length, Math.ceil(total / 256));
});

test("a chunkBytes that cannot make progress is refused, not hung", async () => {
  // Without the guard, pull enqueues an empty view forever and the run cannot fail on its own.
  for (const chunkBytes of [0, -1, NaN]) {
    await assert.rejects(
      run({
        source: memorySource(rowsText(10)),
        ref,
        parse: lines,
        chunkBytes,
        logger: noopLogger,
        sink: () => {},
      }),
      /chunkBytes must be at least 1/,
    );
  }
});

test("a batchSize that would disable the flush bound is refused, not honoured", async () => {
  // `batch.length >= NaN` is false forever, so the whole feed lands in one batch: measured
  // at 2238 MB against 266 MB for the same 800k rows.
  for (const batchSize of [0, -1, NaN]) {
    await assert.rejects(
      run({
        source: memorySource(rowsText(10)),
        ref,
        parse: lines,
        batchSize,
        logger: noopLogger,
        sink: () => {},
      }),
      /batchSize must be at least 1/,
      `batchSize: ${batchSize}`,
    );
  }
});

const compress = async (text: string, format: Decompress): Promise<Uint8Array> => {
  const s = new Blob([text]).stream().pipeThrough(
    new CompressionStream(format),
  );
  return new Uint8Array(await new Response(s).arrayBuffer());
};
const gzip = (text: string) => compress(text, "gzip");

/** `read()` is how much of the source has been pulled, so a sink can ask mid-run. */
const countingSource = (bytes: Uint8Array, chunkSize = 64) => {
  const stat = { size: bytes.byteLength, acceptsRanges: false };
  let chunks = 0;
  const source: SourceReader = {
    async stat() {
      return stat;
    },
    async open() {
      let at = 0;
      return {
        stat,
        stream: new ReadableStream<Uint8Array>({
          pull(c) {
            if (at >= bytes.byteLength) return c.close();
            chunks++;
            c.enqueue(bytes.subarray(at, (at += chunkSize)));
          },
        }),
      };
    },
  };
  return { source, total: Math.ceil(bytes.byteLength / chunkSize), read: () => chunks };
};

const byteSource = (bytes: Uint8Array, chunkSize = 64): SourceReader =>
  countingSource(bytes, chunkSize).source;

test("a gzipped source reaches the sink as the same rows as the plain one", async () => {
  const text = rowsText(2000);
  const seen: string[] = [];
  const report = await run({
    source: byteSource(await gzip(text)),
    ref,
    parse: lines,
    decompress: "gzip",
    logger: noopLogger,
    sink: (batch) => void seen.push(...batch),
  });
  assert.equal(report.rows, 2000);
  assert.deepEqual(seen, text.split("\n"));
});

test("every format the option names round-trips", async () => {
  const text = rowsText(500);
  for (const format of ["deflate", "deflate-raw"] as const) {
    const seen: string[] = [];
    await run({
      source: byteSource(await compress(text, format)),
      ref,
      parse: lines,
      decompress: format,
      logger: noopLogger,
      sink: (b) => void seen.push(...b),
    });
    assert.deepEqual(seen, text.split("\n"), format);
  }
});

test("an unnamed deflate feed is passed through, because it has no magic to read", async () => {
  const text = rowsText(500);
  const seen: string[] = [];
  await run({
    source: byteSource(await compress(text, "deflate")),
    ref,
    parse: lines,
    logger: noopLogger,
    sink: (b) => void seen.push(...b),
  });
  assert.ok(seen.length > 0, "nothing reached the sink at all");
  assert.notEqual(seen[0], "row-0");
});

test("bytes counts the wire, not what it inflated to", async () => {
  const text = rowsText(2000);
  const gz = await gzip(text);
  const plain = new TextEncoder().encode(text).byteLength;
  assert.ok(gz.byteLength < plain / 2, `gzip only got ${gz.byteLength} from ${plain}`);

  const report = await run({
    source: byteSource(gz),
    ref,
    parse: lines,
    decompress: "gzip",
    logger: noopLogger,
    sink: () => {},
  });
  assert.equal(report.bytes, gz.byteLength);
});

test("a truncated gzip fails the run instead of ending early", async () => {
  const gz = await gzip(rowsText(2000));
  const seen: string[] = [];
  await assert.rejects(
    run({
      source: byteSource(gz.subarray(0, gz.byteLength - 20)),
      ref,
      parse: lines,
      decompress: "gzip",
      logger: noopLogger,
      sink: (batch) => void seen.push(...batch),
    }),
  );
  assert.ok(seen.length < 2000, `${seen.length} rows arrived before the failure`);
});

test("plain bytes with decompress set fail loudly, not silently", async () => {
  await assert.rejects(
    run({
      source: memorySource(rowsText(10)),
      ref,
      parse: lines,
      decompress: "gzip",
      logger: noopLogger,
      sink: () => {},
    }),
  );
});

test("gzipped and plain feeds both import, with no option set on either", async () => {
  const text = rowsText(2000);
  const both = [await gzip(text), new TextEncoder().encode(text)];
  for (const bytes of both) {
    const seen: string[] = [];
    await run({
      source: byteSource(bytes),
      ref,
      parse: lines,
      logger: noopLogger,
      sink: (b) => void seen.push(...b),
    });
    assert.deepEqual(seen, text.split("\n"));
  }
});

test("the magic is found even when it is split across chunks", async () => {
  const seen: string[] = [];
  await run({
    source: byteSource(await gzip(rowsText(200)), 1),
    ref,
    parse: lines,
    chunkBytes: 1,
    logger: noopLogger,
    sink: (b) => void seen.push(...b),
  });
  assert.deepEqual(seen, rowsText(200).split("\n"));
});

test("a detected gzip still counts the wire", async () => {
  const gz = await gzip(rowsText(2000));
  const report = await run({
    source: byteSource(gz),
    ref,
    parse: lines,
    logger: noopLogger,
    sink: () => {},
  });
  assert.equal(report.bytes, gz.byteLength);
});

test("a feed too short to hold the magic is passed through", async () => {
  const seen: string[] = [];
  await run({
    source: byteSource(new TextEncoder().encode("x")),
    ref,
    parse: lines,
    logger: noopLogger,
    sink: (b) => void seen.push(...b),
  });
  assert.deepEqual(seen, ["x"]);
});

// The sqlite example cannot make this assertion: DatabaseSync blocks the loop
// rather than yielding it, so it never proves the read stops across an await.
test("an async sink stops the source, rather than only the loop", async () => {
  const { source, total, read } = countingSource(new TextEncoder().encode(rowsText(2000)));
  let first = -1;

  await run({
    source,
    ref,
    parse: lines,
    batchSize: 500,
    logger: noopLogger,
    async sink() {
      const at = read();
      await sleep(20);
      // Not zero: `counted` and each pipe in `parse` hold one chunk. Bounded is the property —
      // a broken chain drains the rest of the source during the sleep.
      assert.ok(read() - at <= 8, `source read ${read() - at} chunks ahead while the sink awaited`);
      if (first === -1) first = at;
    },
  });

  // 500 of 2000 rows is a quarter of the feed, so a quarter of the chunks is what the
  // first batch needs. Everything past that is read the sink never asked for.
  const share = total / 4;
  assert.ok(first <= share + 8, `first batch cost ${first} of ${total} chunks, not ~${share}`);
});

// The feed has to out-size zlib's own input buffer: a 5 KB one fits inside it and proves nothing.
test("a gzipped source holds the source too, not only a plain one", async () => {
  const CHUNK = 4096;
  const { source, total, read } = countingSource(await gzip(rowsText(300_000)), CHUNK);
  let atFirstBatch = -1;

  await run({
    source,
    ref,
    parse: lines,
    batchSize: 500,
    logger: noopLogger,
    // Only the first batch stalls: 600 of them at 20ms each is twelve seconds of nothing.
    async sink() {
      if (atFirstBatch !== -1) return;
      await sleep(20);
      atFirstBatch = read();
    },
  });

  // A constant, not a fraction: 140 KB whether the feed is 672 KB or 11 MB compressed. It is
  // what zlib and the two stream adapters hold, so a wider bound than the fraction it replaces.
  assert.ok(atFirstBatch * CHUNK <= 192 * 1024, `first batch cost ${atFirstBatch} chunks of ${total}`);
  assert.ok(atFirstBatch < total, "the whole source was read before the first batch landed");
});

test("an aborted run rejects with the reason, after the batch in flight lands", async () => {
  const stop = new AbortController();
  const got: string[] = [];

  await assert.rejects(
    run({
      source: memorySource(rowsText(50)),
      ref,
      parse: lines,
      batchSize: 10,
      logger: noopLogger,
      signal: stop.signal,
      sink(batch) {
        got.push(...batch);
        if (got.length >= 20) stop.abort();
      },
    }),
    (err: unknown) => err === stop.signal.reason,
  );
  assert.deepEqual(got, rowsText(50).split("\n").slice(0, 20));
});

test("a signal already aborted opens nothing", async () => {
  const inner = memorySource(rowsText(10));
  let opened = 0;
  const source: SourceReader = {
    stat: (r) => inner.stat(r),
    open: (r, range) => (opened++, inner.open(r, range)),
  };
  await assert.rejects(
    run({ source, ref, parse: lines, logger: noopLogger, signal: AbortSignal.abort(), sink: () => {} }),
    { name: "AbortError" },
  );
  assert.equal(opened, 0);
});

test("aborting cancels the source stream instead of leaving the socket open", async () => {
  const bytes = new TextEncoder().encode(rowsText(500));
  const stat = { size: bytes.byteLength, acceptsRanges: true };
  let cancelled: unknown = "still open";
  const stop = new AbortController();
  const source: SourceReader = {
    async stat() {
      return stat;
    },
    async open() {
      let at = 0;
      return {
        stat,
        stream: new ReadableStream<Uint8Array>({
          pull(c) {
            if (at >= bytes.byteLength) return c.close();
            c.enqueue(bytes.subarray(at, (at += 64)));
          },
          cancel: (reason) => void (cancelled = reason),
        }),
      };
    },
  };

  await assert.rejects(
    run({
      source,
      ref,
      parse: lines,
      batchSize: 10,
      logger: noopLogger,
      signal: stop.signal,
      sink: () => stop.abort("enough"),
    }),
    (err: unknown) => err === "enough",
  );
  assert.equal(cancelled, "enough");
});

test("aborting a stalled feed rejects instead of hanging on the read", async () => {
  const stat = { acceptsRanges: false };
  const source: SourceReader = {
    async stat() {
      return stat;
    },
    async open() {
      return { stat, stream: new ReadableStream<Uint8Array>({ pull: () => new Promise(() => {}) }) };
    },
  };
  const stop = new AbortController();
  void sleep(5).then(() => stop.abort());
  await assert.rejects(
    run({ source, ref, parse: lines, logger: noopLogger, signal: stop.signal, sink: () => {} }),
    { name: "AbortError" },
  );
});

test("an abort landing inside open() still interrupts the read", async () => {
  // `addEventListener` on an already aborted signal never fires: only a post-registration check sees this.
  const stat = { acceptsRanges: false };
  const source: SourceReader = {
    async stat() {
      return stat;
    },
    async open() {
      await sleep(30);
      return { stat, stream: new ReadableStream<Uint8Array>({ pull: () => new Promise(() => {}) }) };
    },
  };
  const stop = new AbortController();
  void sleep(5).then(() => stop.abort());
  await assert.rejects(
    Promise.race([
      run({ source, ref, parse: lines, logger: noopLogger, signal: stop.signal, sink: () => {} }),
      sleep(1000).then(() => assert.fail("the run never settled")),
    ]),
    { name: "AbortError" },
  );
});
