import { test } from "node:test";
import assert from "node:assert/strict";
import { createLogger, noopLogger, type Level } from "./logger.ts";

const capture = (level: Level, pretty = false) => {
  const lines: string[] = [];
  const log = createLogger({
    level,
    pretty,
    sink: (l) => lines.push(l),
    now: () => new Date("2026-01-01T00:00:00.000Z"),
  });
  return { log, lines };
};

test("level filters below the threshold", () => {
  const { log, lines } = capture("warn");
  log.debug("no");
  log.info("no");
  log.warn("yes");
  log.error("yes");
  assert.equal(lines.length, 2);
  assert.equal(log.enabled("info"), false);
  assert.equal(log.enabled("error"), true);
});

test("json output is one parseable line per call", () => {
  const { log, lines } = capture("info");
  log.info("hello", { rows: 5, nested: { a: 1 } });
  const rec = JSON.parse(lines[0]!);
  assert.partialDeepStrictEqual(rec, { level: "info", msg: "hello", rows: 5, nested: { a: 1 } });
  assert.equal(rec.time, "2026-01-01T00:00:00.000Z");
});

test("errors survive serialisation", () => {
  const { log, lines } = capture("info");
  log.error("boom", { err: new TypeError("bad row") });
  const { err } = JSON.parse(lines[0]!);
  // JSON.stringify(new Error) is "{}" without the flattening.
  assert.equal(err.name, "TypeError");
  assert.equal(err.message, "bad row");
});

test("child bindings merge, call fields win", () => {
  const { log, lines } = capture("info");
  const child = log.child({ jobId: "j1", tenant: "acme" });
  child.info("a");
  child.info("b", { tenant: "other" });
  assert.partialDeepStrictEqual(JSON.parse(lines[0]!), { jobId: "j1", tenant: "acme" });
  assert.partialDeepStrictEqual(JSON.parse(lines[1]!), { jobId: "j1", tenant: "other" });
});

test("pretty output stays on one line and quotes spaced values", () => {
  const { log, lines } = capture("info", true);
  log.info("done", { uri: "http://x/y", note: "two words" });
  assert.ok(lines[0]!.includes("done"));
  assert.ok(lines[0]!.includes('"two words"'));
  assert.equal(lines[0]!.split("\n").length, 1);
});

test("a runtime with no `process` still gets a logger", () => {
  // Synchronous throughout: nothing else on the loop gets a turn while the global is gone.
  const saved = globalThis.process;
  // @ts-expect-error the point of the test is that the module survives without it
  delete globalThis.process;
  try {
    const lines: string[] = [];
    createLogger({ sink: (l) => lines.push(l) }).info("hello");
    assert.equal(lines.length, 1);
  } finally {
    globalThis.process = saved;
  }
});

test("noopLogger discards", () => {
  noopLogger.error("nothing happens");
  assert.equal(noopLogger.enabled("error"), false);
  assert.equal(noopLogger.child({ a: 1 }), noopLogger);
});
