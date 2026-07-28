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

/** Bytes in `size`-byte chunks, so field and row boundaries land mid-chunk. */
const chunked = (text: string, size: number): ReadableStream<Uint8Array> => {
  const bytes = new TextEncoder().encode(text);
  let at = 0;
  return new ReadableStream({
    pull(c) {
      if (at >= bytes.byteLength) return c.close();
      c.enqueue(bytes.subarray(at, (at += size)));
    },
  });
};

const parse = (text: string, size = 4096, opts?: Parameters<typeof csvRows>[1]) =>
  collect(csvRows(chunked(text, size), opts));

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

test("a ragged row pads or truncates — it never borrows the next line", async () => {
  // uDSV, the fastest parser measured, returns {id:"1",title:"ok\n2",price:"ok,9.99"}
  // here: two products fused into one. That is why this parser exists.
  const rows = await parse("id,title,price\n1,ok\n2,ok,9.99\n");
  expect(rows).toEqual([
    { id: "1", title: "ok", price: "" },
    { id: "2", title: "ok", price: "9.99" },
  ]);

  const long = await parse("id,title\n1,ok,extra\n2,ok\n");
  expect(long).toEqual([
    { id: "1", title: "ok" },
    { id: "2", title: "ok" },
  ]);
});

test("quotes, newlines, CRLF, BOM and a missing final newline", async () => {
  expect(await parse('id,title\n1,"Compact, Foldable"\n')).toEqual([
    { id: "1", title: "Compact, Foldable" },
  ]);
  expect(await parse('id,title\n1,"Pro ""Series"""\n')).toEqual([
    { id: "1", title: 'Pro "Series"' },
  ]);
  expect(await parse('id,title\n1,"two\nlines"\n')).toEqual([{ id: "1", title: "two\nlines" }]);
  expect(await parse("id,title\r\n1,ok\r\n")).toEqual([{ id: "1", title: "ok" }]);
  expect(await parse("﻿id,title\n1,ok\n")).toEqual([{ id: "1", title: "ok" }]);
  expect(await parse("id,title\n1,ok")).toEqual([{ id: "1", title: "ok" }]);
  expect(await parse("id,title\n1,\n")).toEqual([{ id: "1", title: "" }]);
});

test("input inside an unterminated quote is reported, not emitted as a row", async () => {
  let skipped = 0;
  const rows = await parse('id,title\n1,ok\n2,"never closed\n3,ok\n', 4096, {
    onSkip: () => skipped++,
  });
  expect(rows).toEqual([{ id: "1", title: "ok" }]);
  expect(skipped).toBe(1);
});

test("a delimiter that is not one character is refused, not truncated", () => {
  // "||" silently became "|" before, which parses the whole file wrong.
  expect(() => csvRows(chunked("a\n", 64), { delimiter: "||" })).toThrow("one character");
});

test("a BOM is stripped even when the first chunk is empty", async () => {
  const bytes = new TextEncoder().encode("﻿id,title\n1,ok\n");
  let sent = false;
  const stream = new ReadableStream<Uint8Array>({
    pull(c) {
      if (!sent) {
        sent = true;
        return c.enqueue(new Uint8Array(0)); // legal, and it used to consume the check
      }
      c.enqueue(bytes);
      c.close();
    },
  });
  expect(await collect(csvRows(stream))).toEqual([{ id: "1", title: "ok" }]);
});

test("a stray quote cannot buffer the rest of the file", async () => {
  // Without the cap this holds every byte after the quote in one string, which
  // on a 40 GB feed is an OOM rather than a skipped row. Measured before the
  // fix: 5 MB of input, 0 rows, the whole tail resident.
  let skipped = 0;
  const junk = "x".repeat(200_000);
  const rows = await parse(`id,title\n1,ok\n2,"${junk}\n3,ok\n4,ok\n`, 64 * 1024, {
    onSkip: () => skipped++,
    maxRowChars: 50_000,
  });

  expect(skipped).toBe(1);
  // Row 2 is lost — it is unparseable — but the parser resynchronises at the
  // newline that ends it rather than swallowing rows 3 and 4 with it.
  expect(rows).toEqual([
    { id: "1", title: "ok" },
    { id: "3", title: "ok" },
    { id: "4", title: "ok" },
  ]);
});

test("the result is identical whatever the chunk boundaries are", async () => {
  // The parser holds a partial field across chunks; one-byte chunks split every
  // quote, every CRLF and every multi-byte character.
  const text = await new Response(feed({ rows: 40 })).text();
  const whole = await parse(text, 1 << 20);
  expect(whole.length).toBe(40);
  for (const size of [1, 2, 3, 7, 64, 997]) {
    expect(await parse(text, size), `chunk size ${size}`).toEqual(whole);
  }
});
