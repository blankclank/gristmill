import { expect, test } from "bun:test";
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
  expect(lines.length).toBe(2);
  expect(log.enabled("info")).toBe(false);
  expect(log.enabled("error")).toBe(true);
});

test("json output is one parseable line per call", () => {
  const { log, lines } = capture("info");
  log.info("hello", { rows: 5, nested: { a: 1 } });
  const rec = JSON.parse(lines[0]!);
  expect(rec).toMatchObject({ level: "info", msg: "hello", rows: 5, nested: { a: 1 } });
  expect(rec.time).toBe("2026-01-01T00:00:00.000Z");
});

test("errors survive serialisation", () => {
  const { log, lines } = capture("info");
  log.error("boom", { err: new TypeError("bad row") });
  const { err } = JSON.parse(lines[0]!);
  // JSON.stringify(new Error) is "{}" without the flattening.
  expect(err.name).toBe("TypeError");
  expect(err.message).toBe("bad row");
});

test("child bindings merge, call fields win", () => {
  const { log, lines } = capture("info");
  const child = log.child({ jobId: "j1", tenant: "acme" });
  child.info("a");
  child.info("b", { tenant: "other" });
  expect(JSON.parse(lines[0]!)).toMatchObject({ jobId: "j1", tenant: "acme" });
  expect(JSON.parse(lines[1]!)).toMatchObject({ jobId: "j1", tenant: "other" });
});

test("pretty output stays on one line and quotes spaced values", () => {
  const { log, lines } = capture("info", true);
  log.info("done", { uri: "http://x/y", note: "two words" });
  expect(lines[0]).toContain("done");
  expect(lines[0]).toContain('"two words"');
  expect(lines[0]!.split("\n").length).toBe(1);
});

test("noopLogger discards", () => {
  noopLogger.error("nothing happens");
  expect(noopLogger.enabled("error")).toBe(false);
  expect(noopLogger.child({ a: 1 })).toBe(noopLogger);
});
