import { expect, test } from "bun:test";
import { createLogger } from "./logger.ts";
import { createMetrics } from "./metrics.ts";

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
  expect(r.rows).toBe(10_000);
  expect(r.bytes).toBe(2_000_000);
  expect(r.ms).toBe(2000);
  expect(r.rowsPerSec).toBe(5000);
  expect(r.mbPerSec).toBe(1);
});

test("time-to-first-row ignores empty batches", () => {
  const c = clock();
  const m = createMetrics({ now: c.now });
  expect(m.report().timeToFirstRowMs).toBeNull();

  c.advance(50);
  m.observe(0); // parser produced nothing yet
  c.advance(150);
  m.observe(10);
  expect(m.report().timeToFirstRowMs).toBe(200);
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
  expect(phases.parse).toEqual({ ms: 600, pct: 60 });
  expect(phases.sink).toEqual({ ms: 400, pct: 40 });
});

test("counts tally by name", () => {
  const m = createMetrics({ now: clock().now });
  m.count("rejected");
  m.count("rejected", 4);
  m.count("unparseable");
  expect(m.report().counts).toEqual({ rejected: 5, unparseable: 1 });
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
  expect(lines.length).toBe(5);
});
