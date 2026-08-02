import { test } from "node:test";
import assert from "node:assert/strict";
import { createLogger } from "./logger.ts";
import { createMetrics, logReport } from "./metrics.ts";

/** Fake clock — wall time would make these assertions flaky by definition. */
const clock = () => {
  let t = 1_000;
  return { now: () => t, advance: (ms: number) => (t += ms) };
};

test("throughput is computed over elapsed time", () => {
  const c = clock();
  const m = createMetrics({ now: c.now });
  c.advance(1000);
  m.observe(5000, 1_000_000);
  c.advance(1000);
  m.observe(5000, 1_000_000);

  const r = m.report();
  assert.equal(r.rows, 10_000);
  assert.equal(r.bytes, 2_000_000);
  assert.equal(r.ms, 2000);
  assert.equal(r.rowsPerSec, 5000);
  assert.equal(r.mbPerSec, 1);
});

test("time-to-first-row ignores empty batches", () => {
  const c = clock();
  const m = createMetrics({ now: c.now });
  assert.equal(m.report().timeToFirstRowMs, null);

  c.advance(50);
  m.observe(0); // parser produced nothing yet
  c.advance(150);
  m.observe(10);
  assert.equal(m.report().timeToFirstRowMs, 200);
});

test("phases accumulate across calls and report a share", () => {
  const c = clock();
  const m = createMetrics({ now: c.now });

  for (let i = 0; i < 2; i++) {
    const stopParse = m.phase("parse");
    c.advance(300);
    stopParse();
    const stopSink = m.phase("sink");
    c.advance(200);
    stopSink();
  }

  const { phases } = m.report();
  assert.deepEqual(phases.parse, { ms: 600, pct: 60 });
  assert.deepEqual(phases.sink, { ms: 400, pct: 40 });
});

test("caller timings accumulate, overlap, and stay out of the phases", () => {
  const c = clock();
  const m = createMetrics({ now: c.now });

  const stopPhase = m.phase("sink");
  for (let i = 0; i < 2; i++) {
    const stopEncode = m.time("encode");
    c.advance(150);
    stopEncode();
  }
  // Two spans over the same 100 ms: a caller timing is a total, not an elapsed.
  const first = m.time("wait");
  const second = m.time("wait");
  c.advance(100);
  first();
  second();
  stopPhase();

  const r = m.report();
  assert.deepEqual(r.timings, { encode: 300, wait: 200 });
  assert.deepEqual(r.phases, { sink: { ms: 400, pct: 100 } });
});

test("counts tally by name", () => {
  const m = createMetrics({ now: clock().now });
  m.count("rejected");
  m.count("rejected", 4);
  m.count("unparseable");
  assert.deepEqual(m.report().counts, { rejected: 5, unparseable: 1 });
});

test("a caller's count cannot overwrite the run's own numbers", () => {
  const c = clock();
  const m = createMetrics({ now: c.now });
  c.advance(1000);
  m.observe(5000, 1_000_000);
  // `rejected` is what `run()` passes as a field, `rows` is the report's own.
  m.count("rejected", 7);
  m.count("rows", 3);

  const lines: string[] = [];
  const log = createLogger({ level: "info", pretty: false, sink: (l) => lines.push(l) });
  logReport(log, m.report(), { rejected: 42 });

  const done = JSON.parse(lines[0]!);
  assert.equal(done.rows, 5000);
  assert.equal(done.rejected, 42);
});

test("progress is throttled, not one line per batch", () => {
  const c = clock();
  const lines: string[] = [];
  const m = createMetrics({
    now: c.now,
    progressEveryMs: 1000,
    logger: createLogger({ level: "info", pretty: false, sink: (l) => lines.push(l) }),
  });

  for (let i = 0; i < 100; i++) {
    c.advance(50); // 100 batches over 5 simulated seconds
    m.observe(10, 100);
  }
  assert.equal(lines.length, 5);
});
