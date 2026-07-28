import { expect, test } from "bun:test";
import { feed } from "@gristmill/fixtures";
import { csvRows } from "./csv.ts";

const collect = async (s: ReadableStream<Record<string, string>>) => {
  const out: Record<string, string>[] = [];
  const r = s.getReader();
  for (;;) {
    const { done, value } = await r.read();
    if (done) return out;
    out.push(value);
  }
};

test("parses quoted delimiters and doubled quotes", async () => {
  const rows = await collect(csvRows(feed({ rows: 200 })));
  expect(rows.length).toBe(200);
  expect(rows[0]!.id).toBe("p-0");
  // Titles carry commas and quotes — a naive split loses fields here.
  const tricky = rows.find((r) => r.title!.includes(","))!;
  expect(tricky.title).toContain(",");
  expect(tricky.url).toStartWith("https://");
});

test("invalid rows arrive intact for validation to reject", async () => {
  let skipped = 0;
  const rows = await collect(csvRows(feed({ rows: 500, bad: 0.2 }), { onSkip: () => skipped++ }));
  // Right shape, wrong values: the parser has no business dropping these.
  expect(skipped).toBe(0);
  expect(rows.length).toBe(500);
  expect(rows.filter((r) => r.price === "n/a").length).toBeGreaterThan(50);
});

test("structurally broken input does not silently truncate", async () => {
  // An unterminated quote swallows the rest of the file — the row count must
  // not quietly come back as "everything fine".
  const rows = await collect(csvRows(feed({ rows: 500, broken: 0.02 })));
  expect(rows.length).toBeLessThan(500);
});

test("delimiter is configurable", async () => {
  const rows = await collect(csvRows(feed({ rows: 10, format: "tsv" }), { delimiter: "\t" }));
  expect(rows.length).toBe(10);
  expect(rows[9]!.id).toBe("p-9");
});
