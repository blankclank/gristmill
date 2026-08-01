import { setTimeout as sleep } from "node:timers/promises";
import { test } from "node:test";
import assert from "node:assert/strict";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { Decompress } from "./decompress.ts";
import { run, type Ctx } from "./pipeline.ts";
import type { SourceReader } from "./ports.ts";

// core has no adapters and no fixtures — an in-memory source keeps it that way.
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

/** Newline splitter. Enough to drive the pipeline without pulling in a parser. */
const lines = (bytes: ReadableStream<Uint8Array>): ReadableStream<string> => {
  let buf = "";
  const text = bytes.pipeThrough(new TextDecoderStream());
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
    quiet: true,
    sink(batch) {
      batches.push(batch.length);
      seen.push(...batch);
    },
  });

  assert.deepEqual(batches, [1000, 1000, 500]);
  assert.equal(report.rows, 2500);
  assert.equal(new Set(seen).size, 2500); // nothing delivered twice
  assert.equal(report.bytes, new TextEncoder().encode(rowsText(2500)).byteLength);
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
  assert.deepEqual(batches, [5]);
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
  assert.deepEqual(report.counts, { "streams-opened": 1, lucky: 10 });
  assert.notEqual(report.phases.sink, undefined);
  assert.notEqual(report.timeToFirstRowMs, null);
});

test("a failing sink surfaces instead of being swallowed", async () => {
  await assert.rejects(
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
    /store is down/,
  );
});

test("the caller's etag is pinned onto the read, and nothing else is asked", async () => {
  // A checkpoint's etag is the one worth pinning. Statting first to pin the
  // answer onto a read issued microseconds later bought a round trip and no
  // safety, so `run` does not: one open, and the stat rides back with it.
  let opened: string | undefined;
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
    ref: { uri: "mem://feed", etag: 'W/"from-checkpoint"' },
    parse: lines,
    quiet: true,
    sink: () => {},
  });
  assert.equal(opened, 'W/"from-checkpoint"');
  assert.equal(statted, 0);
});

test("the report carries the stat open() returned", async () => {
  // A caller cannot checkpoint or skip an unchanged feed off a number it never
  // gets back. run() is the only thing that sees this stat.
  const report = await run({
    source: memorySource(rowsText(10)),
    ref,
    parse: lines,
    quiet: true,
    sink: () => {},
  });
  assert.deepEqual(report.source, {
    size: rowsText(10).length,
    etag: 'W/"mem"',
    acceptsRanges: true,
  });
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

  assert.equal(kept.length, 50);
  assert.equal(kept.every((r) => r.n % 2 === 0), true);
  // issues.rows is the only rejection count — counts is for the caller's tallies.
  assert.equal(report.counts.rejected, undefined);
  assert.equal(report.issues.rows, 50);
  assert.deepEqual(report.issues.byPath, { n: 50 });
  // Throughput counts rows read, not rows kept.
  assert.equal(report.rows, 100);
  assert.notEqual(report.phases.normalize, undefined);
  assert.notEqual(report.phases.validate, undefined);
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
    quiet: true,
    sink: () => {},
  });
  assert.deepEqual(report.issues.sample.map((s) => s.row).slice(0, 3), [1, 3, 5]);
  assert.equal(report.issues.sample.at(-1)!.row, 299);
});

// --- resume ------------------------------------------------------------------

test("an interrupted run resumes from its checkpoint, losing and repeating no rows", async () => {
  const got: string[] = [];
  let checkpoint = 0;

  await assert.rejects(
    run({
      source: memorySource(rowsText(50)),
      ref,
      parse: lines,
      batchSize: 10,
      quiet: true,
      sink(batch, ctx) {
        if (got.length >= 20) throw new Error("crash");
        got.push(...batch);
        checkpoint = ctx.rowsRead;
      },
    }),
    /crash/,
  );
  assert.equal(checkpoint, 20);

  const report = await run({
    source: memorySource(rowsText(50)),
    ref,
    parse: lines,
    batchSize: 10,
    startRow: checkpoint,
    quiet: true,
    sink(batch) {
      got.push(...batch);
    },
  });

  assert.deepEqual(got, rowsText(50).split("\n"));
  assert.equal(report.rows, 30);
});

test("the sink gets the etag its checkpoint belongs to", async () => {
  // A crashing run never returns a RunReport, and that is the run whose
  // checkpoint matters — so both halves have to reach the sink.
  let seen: { rows: number; etag?: string } | undefined;
  await assert.rejects(
    run({
      source: memorySource(rowsText(50)),
      ref,
      parse: lines,
      batchSize: 10,
      quiet: true,
      sink(_batch, ctx) {
        seen = { rows: ctx.rowsRead, etag: ctx.source.etag };
        throw new Error("crash");
      },
    }),
    /crash/,
  );
  assert.deepEqual(seen, { rows: 10, etag: 'W/"mem"' });
});

test("each batch gets its own ctx, so a deferred read cannot see a later one", async () => {
  // One mutated ctx would have every stashed reference reporting the last
  // batch's number — a checkpoint ahead of the rows actually written.
  const stashed: Ctx[] = [];
  await run({
    source: memorySource(rowsText(30)),
    ref,
    parse: lines,
    batchSize: 10,
    quiet: true,
    sink: (_batch, ctx) => void stashed.push(ctx),
  });
  assert.deepEqual(stashed.map((c) => c.rowsRead), [10, 20, 30]);
});

test("a resumed run says how many rows it skipped", async () => {
  // `rows` counts what reached the sink and `bytes` counts the whole read, so
  // without this the report has no way to say why they disagree.
  const report = await run({
    source: memorySource(rowsText(50)),
    ref,
    parse: lines,
    startRow: 20,
    quiet: true,
    sink: () => {},
  });
  assert.equal(report.rows, 30);
  assert.equal(report.counts.rowsSkipped, 20);
  assert.equal(report.bytes, new TextEncoder().encode(rowsText(50)).byteLength);
});

test("a checkpoint counts rows read, not rows kept", async () => {
  // The reason it cannot be summed from batch.length in the sink: half of these
  // are rejected before they get there, and resuming by rows-kept skips the rest.
  let last = 0;
  await run({
    source: memorySource(rowsText(100)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
    schema: evenNumbers,
    batchSize: 100,
    quiet: true,
    sink(batch, ctx) {
      assert.equal(batch.length, 50);
      last = ctx.rowsRead;
    },
  });
  assert.equal(last, 100);
});

test("issue rows stay absolute across a resume", async () => {
  const report = await run({
    source: memorySource(rowsText(300)),
    ref,
    parse: lines,
    normalize: (row: string) => ({ n: Number(row.replace("row-", "")) }),
    schema: evenNumbers,
    batchSize: 100,
    startRow: 200,
    quiet: true,
    sink: () => {},
  });
  assert.equal(report.issues.sample[0]!.row, 201);
});

test("resuming past the end fails instead of reporting a clean finish", async () => {
  // The file source learned this one the same way: a resume that reads nothing
  // looks exactly like a feed that finished.
  await assert.rejects(
    run({
      source: memorySource(rowsText(5)),
      ref,
      parse: lines,
      startRow: 10,
      quiet: true,
      sink: () => {},
    }),
    /feed ended after 5 rows/,
  );
});

test("a negative startRow is refused, not silently floored", async () => {
  await assert.rejects(
    run({ source: memorySource(rowsText(5)), ref, parse: lines, startRow: -1, sink: () => {} }),
    /startRow must not be negative/,
  );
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
  assert.deepEqual(seen, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]); // numbers, not strings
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
  assert.equal(sawPromise, true);
  assert.equal(report.issues.rows, 0);
  assert.equal(report.rows, 20);
});

/**
 * `validate` as a prototype method rather than a closure — legal per the spec,
 * and it throws if the pipeline detaches it from its props object. An arrow
 * property would not catch that: it captures `this` lexically and survives.
 */
class MaxProps {
  readonly version = 1 as const;
  readonly vendor = "test";
  // A `#` field, not a parameter property: Node strips types, so anything that
  // needs codegen is out (see `erasableSyntaxOnly` in tsconfig.base.json).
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
    quiet: true,
    sink: () => {},
  });
  assert.equal(report.issues.rows, 5); // 5..9 rejected, 0..4 kept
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
    quiet: true,
    sink: () => {},
  });

  assert.ok(report.phases.fetch!.ms > 100, `fetch was ${report.phases.fetch!.ms}ms`);
  assert.ok(report.phases.parse!.ms < report.phases.fetch!.ms, `parse ${report.phases.parse!.ms}ms, fetch ${report.phases.fetch!.ms}ms`);
  // Phases still account for the whole run rather than double-counting it.
  const summed = Object.values(report.phases).reduce((a, p) => a + p.ms, 0);
  assert.ok(summed <= report.ms + 5, `phases summed to ${summed}, run was ${report.ms}ms`);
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
      return {
        stat: { size: bytes.byteLength, acceptsRanges: false },
        stream: new ReadableStream<Uint8Array>({
          async pull(c) {
            // A zero timer, not Promise.resolve(): a microtask resolves at the
            // next await and is never in flight during the flush, while a real
            // socket read resolves on IO and is.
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

  assert.ok(
    report.phases.normalize!.ms > 50,
    `normalize was ${report.phases.normalize!.ms}ms`,
  );
  // Under 20ms across the whole run: an in-memory source never makes anyone
  // wait, so anything larger is flush time that leaked into the read window.
  assert.ok(report.phases.fetch!.ms < 20, `fetch was ${report.phases.fetch!.ms}ms`);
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

  assert.ok(report.phases.normalize!.ms > 100, `normalize was ${report.phases.normalize!.ms}ms`);
  // Well inside one batch's normalize: taking it at flush time cannot land here.
  assert.ok(report.timeToFirstRowMs! < 50, `ttfr was ${report.timeToFirstRowMs}ms`);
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

  assert.equal(report.rows, 500);
  assert.equal(report.bytes, total); // counted where they arrived, not per slice
  assert.equal(Math.max(...sizes), 256);
  assert.equal(sizes.length, Math.ceil(total / 256));
});

test("a chunkBytes that cannot make progress is refused, not hung", async () => {
  // end = min(carryAt + 0, len) === carryAt, so pull enqueues an empty view and
  // never advances: 100,000 empty chunks and still going, in a run that has no
  // way to fail on its own.
  for (const chunkBytes of [0, -1, NaN]) {
    await assert.rejects(
      run({
        source: memorySource(rowsText(10)),
        ref,
        parse: lines,
        chunkBytes,
        quiet: true,
        sink: () => {},
      }),
      /chunkBytes must be at least 1/,
    );
  }
});

// --- decompress ----------------------------------------------------------------

const compress = async (text: string, format: Decompress): Promise<Uint8Array> => {
  const s = new Blob([text]).stream().pipeThrough(
    new CompressionStream(format),
  );
  return new Uint8Array(await new Response(s).arrayBuffer());
};
const gzip = (text: string) => compress(text, "gzip");

/** memorySource takes text; a gzipped feed is bytes that are not text. */
const byteSource = (bytes: Uint8Array, chunkSize = 64): SourceReader => {
  const stat = { size: bytes.byteLength, acceptsRanges: false };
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

test("a gzipped source reaches the sink as the same rows as the plain one", async () => {
  const text = rowsText(2000);
  const seen: string[] = [];
  const report = await run({
    source: byteSource(await gzip(text)),
    ref,
    parse: lines,
    decompress: "gzip",
    quiet: true,
    sink: (batch) => void seen.push(...batch),
  });
  assert.equal(report.rows, 2000);
  assert.deepEqual(seen, text.split("\n"));
});

test("every format the option names round-trips", async () => {
  // gzip has the tests above; these two have nothing but this. A typo in the
  // union or a format DecompressionStream doesn't take would only show here.
  const text = rowsText(500);
  for (const format of ["deflate", "deflate-raw"] as const) {
    const seen: string[] = [];
    await run({
      source: byteSource(await compress(text, format)),
      ref,
      parse: lines,
      decompress: format,
      quiet: true,
      sink: (b) => void seen.push(...b),
    });
    assert.deepEqual(seen, text.split("\n"), format);
  }
});

test("an unnamed deflate feed is passed through, because it has no magic to read", async () => {
  // Documented behaviour, not an oversight: detection only knows gzip, so a raw
  // deflate body reaches the parser still compressed. Name the format for those.
  const text = rowsText(500);
  const seen: string[] = [];
  await run({
    source: byteSource(await compress(text, "deflate")),
    ref,
    parse: lines,
    quiet: true,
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
    quiet: true,
    sink: () => {},
  });
  assert.equal(report.bytes, gz.byteLength);
});

test("a truncated gzip fails the run instead of ending early", async () => {
  // Half a member decompresses fine and then stops — a partial import that
  // looks complete.
  const gz = await gzip(rowsText(2000));
  const seen: string[] = [];
  await assert.rejects(
    run({
      source: byteSource(gz.subarray(0, gz.byteLength - 20)),
      ref,
      parse: lines,
      decompress: "gzip",
      quiet: true,
      sink: (batch) => void seen.push(...batch),
    }),
  );
  assert.ok(seen.length < 2000, `${seen.length} rows arrived before the failure`);
});

test("plain bytes with decompress set fail loudly, not silently", async () => {
  // Where a Content-Encoding: gzip feed lands: fetch already undid it.
  await assert.rejects(
    run({
      source: memorySource(rowsText(10)),
      ref,
      parse: lines,
      decompress: "gzip",
      quiet: true,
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
      quiet: true,
      sink: (b) => void seen.push(...b),
    });
    assert.deepEqual(seen, text.split("\n"));
  }
});

test("the magic is found even when it is split across chunks", async () => {
  // chunkBytes of 1 hands the sniffer one byte at a time, so a peek that reads
  // only the first chunk would call a gzipped feed plain and hand binary to the
  // parser.
  const seen: string[] = [];
  await run({
    source: byteSource(await gzip(rowsText(200)), 1),
    ref,
    parse: lines,
    chunkBytes: 1,
    quiet: true,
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
    quiet: true,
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
    quiet: true,
    sink: (b) => void seen.push(...b),
  });
  assert.deepEqual(seen, ["x"]);
});

test("an aborted run rejects with the reason, and its checkpoint still resumes", async () => {
  const stop = new AbortController();
  const got: string[] = [];
  let checkpoint = 0;

  await assert.rejects(
    run({
      source: memorySource(rowsText(50)),
      ref,
      parse: lines,
      batchSize: 10,
      quiet: true,
      signal: stop.signal,
      sink(batch, ctx) {
        got.push(...batch);
        checkpoint = ctx.rowsRead;
        if (got.length >= 20) stop.abort();
      },
    }),
    (err: unknown) => err === stop.signal.reason,
  );
  // The running batch finished; none started after it. That is what makes the
  // checkpoint a `startRow` rather than an estimate.
  assert.equal(got.length, 20);
  assert.equal(checkpoint, 20);

  const report = await run({
    source: memorySource(rowsText(50)),
    ref,
    parse: lines,
    batchSize: 10,
    startRow: checkpoint,
    quiet: true,
    sink: (b) => void got.push(...b),
  });
  assert.deepEqual(got, rowsText(50).split("\n"));
  assert.equal(report.rows, 30);
});

test("a signal already aborted opens nothing", async () => {
  const inner = memorySource(rowsText(10));
  let opened = 0;
  const source: SourceReader = {
    stat: (r) => inner.stat(r),
    open: (r, range) => (opened++, inner.open(r, range)),
  };
  await assert.rejects(
    run({ source, ref, parse: lines, quiet: true, signal: AbortSignal.abort(), sink: () => {} }),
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
      quiet: true,
      signal: stop.signal,
      sink: () => stop.abort("enough"),
    }),
    (err: unknown) => err === "enough",
  );
  assert.equal(cancelled, "enough");
});

test("aborting a stalled feed rejects instead of hanging on the read", async () => {
  // The stall is before the first byte, so also before the parse loop exists.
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
    run({ source, ref, parse: lines, quiet: true, signal: stop.signal, sink: () => {} }),
    { name: "AbortError" },
  );
});

test("an abort landing inside open() still interrupts the read", async () => {
  // `addEventListener` on an already aborted signal never fires, so this abort
  // is only seen if `run` checks after registering.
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
  // Raced: the failure guarded against is a hang, which would otherwise stall
  // the suite instead of failing it.
  await assert.rejects(
    Promise.race([
      run({ source, ref, parse: lines, quiet: true, signal: stop.signal, sink: () => {} }),
      sleep(1000).then(() => assert.fail("the run never settled")),
    ]),
    { name: "AbortError" },
  );
});
