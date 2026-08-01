import { test } from "node:test";
import assert from "node:assert/strict";
import { feed } from "@gristmill/fixtures";
import { csvRows } from "./csv.ts";
import { chunked, chunkedBytes, collect, latin1 } from "./testing.ts";

const parse = (text: string, size = 4096, opts?: Parameters<typeof csvRows>[1]) =>
  collect(csvRows(chunked(text, size), opts));

test("parses quoted delimiters and doubled quotes", async () => {
  const rows = await collect(csvRows(feed({ rows: 200 })));
  assert.equal(rows.length, 200);
  assert.equal(rows[0]!.id, "p-0");
  // Titles carry commas and quotes — a naive split loses fields here.
  const tricky = rows.find((r) => r.title!.includes(","))!;
  assert.ok(tricky.title!.includes(","));
  assert.ok(tricky.url!.startsWith("https://"), tricky.url);
});

test("invalid rows arrive intact for validation to reject", async () => {
  let skipped = 0;
  const rows = await collect(csvRows(feed({ rows: 500, bad: 0.2 }), { onSkip: () => skipped++ }));
  assert.equal(skipped, 0);
  assert.equal(rows.length, 500);
  // A bad price is one of a menu, so the property is that it has no digits.
  assert.ok(rows.filter((r) => !/\d/.test(r.price!)).length > 50);
});

test("a messy encoding reads the same as a plain one", async () => {
  let skipped = 0;
  const opts = { onSkip: () => skipped++ };
  const messy = await collect(csvRows(feed({ rows: 500, messy: 0.5 }), opts));
  const plain = await collect(csvRows(feed({ rows: 500 }), opts));
  assert.equal(skipped, 0);
  assert.deepEqual(messy, plain);
});

test("a malformed row is absorbed, and the feed still ends", async () => {
  const rows = await collect(csvRows(feed({ rows: 500, malformed: 0.2 })));
  // A lone CR splits one row into two, so the count can only grow.
  assert.ok(rows.length >= 500, `${rows.length} rows`);
  assert.ok(rows.some((r) => r.id === "p-499"), "the feed stopped short");
});

test("structurally broken input does not silently truncate", async () => {
  const rows = await collect(csvRows(feed({ rows: 500, broken: 0.02 })));
  assert.ok(rows.length < 500, `${rows.length} rows from a broken feed`);
});

test("delimiter is configurable", async () => {
  const rows = await collect(csvRows(feed({ rows: 10, format: "tsv" }), { delimiter: "\t" }));
  assert.equal(rows.length, 10);
  assert.equal(rows[9]!.id, "p-9");
});

test("a ragged row pads or truncates — it never borrows the next line", async () => {
  // uDSV, the fastest parser measured, fuses two products into one here.
  const rows = await parse("id,title,price\n1,ok\n2,ok,9.99\n");
  assert.deepEqual(rows, [
    { id: "1", title: "ok", price: "" },
    { id: "2", title: "ok", price: "9.99" },
  ]);

  const long = await parse("id,title\n1,ok,extra\n2,ok\n");
  assert.deepEqual(long, [
    { id: "1", title: "ok" },
    { id: "2", title: "ok" },
  ]);
});

test("quotes, newlines, CRLF, BOM and a missing final newline", async () => {
  assert.deepEqual(await parse('id,title\n1,"Compact, Foldable"\n'), [
    { id: "1", title: "Compact, Foldable" },
  ]);
  assert.deepEqual(await parse('id,title\n1,"Pro ""Series"""\n'), [
    { id: "1", title: 'Pro "Series"' },
  ]);
  assert.deepEqual(await parse('id,title\n1,"two\nlines"\n'), [{ id: "1", title: "two\nlines" }]);
  assert.deepEqual(await parse("id,title\r\n1,ok\r\n"), [{ id: "1", title: "ok" }]);
  assert.deepEqual(await parse("﻿id,title\n1,ok\n"), [{ id: "1", title: "ok" }]);
  assert.deepEqual(await parse("id,title\n1,ok"), [{ id: "1", title: "ok" }]);
  assert.deepEqual(await parse("id,title\n1,\n"), [{ id: "1", title: "" }]);
});

test("input inside an unterminated quote is reported, not emitted as a row", async () => {
  let skipped = 0;
  const rows = await parse('id,title\n1,ok\n2,"never closed\n3,ok\n', 4096, {
    onSkip: () => skipped++,
  });
  assert.deepEqual(rows, [{ id: "1", title: "ok" }]);
  assert.equal(skipped, 1);
});

test("a delimiter that is not one character is refused, not truncated", () => {
  assert.throws(() => csvRows(chunked("a\n", 64), { delimiter: "||" }), /one character/);
});

test("a BOM is stripped even when the first chunk is empty", async () => {
  const bytes = new TextEncoder().encode("﻿id,title\n1,ok\n");
  let sent = false;
  const stream = new ReadableStream<Uint8Array>({
    pull(c) {
      if (!sent) {
        sent = true;
        return c.enqueue(new Uint8Array(0)); // legal, and a hand-rolled check ate it
      }
      c.enqueue(bytes);
      c.close();
    },
  });
  assert.deepEqual(await collect(csvRows(stream)), [{ id: "1", title: "ok" }]);
});

test("a stray quote cannot buffer the rest of the file", async () => {
  // Without the cap, every byte after the quote is held in one string.
  let skipped = 0;
  const junk = "x".repeat(200_000);
  const rows = await parse(`id,title\n1,ok\n2,"${junk}\n3,ok\n4,ok\n`, 64 * 1024, {
    onSkip: () => skipped++,
    maxRowChars: 50_000,
  });

  assert.equal(skipped, 1);
  assert.deepEqual(rows, [
    { id: "1", title: "ok" },
    { id: "3", title: "ok" },
    { id: "4", title: "ok" },
  ]);
});

test("the result is identical whatever the chunk boundaries are", async () => {
  const text = await new Response(feed({ rows: 40 })).text();
  const whole = await parse(text, 1 << 20);
  assert.equal(whole.length, 40);
  for (const size of [1, 2, 3, 7, 64, 997]) {
    assert.deepEqual(await parse(text, size), whole, `chunk size ${size}`);
  }
});

test("encoding: a latin-1 feed decodes, and the default would have corrupted it", async () => {
  const bytes = latin1("id,title\n1,café\n2,Æbleskiver\n");
  const rows = await collect(csvRows(chunkedBytes(bytes, 3), { encoding: "iso-8859-1" }));
  assert.deepEqual(rows.map((r) => r.title), ["café", "Æbleskiver"]);

  const wrong = await collect(csvRows(chunkedBytes(bytes, 3)));
  assert.deepEqual(wrong.map((r) => r.title), ["caf�", "�bleskiver"]);
});

test("encoding: windows-1252 is not latin-1 where the two disagree", async () => {
  const bytes = latin1("id,price\n1,\x809\n");
  const rows = await collect(csvRows(chunkedBytes(bytes, 4), { encoding: "windows-1252" }));
  assert.equal(rows[0]!.price, "€9");
});

test("encoding: utf-16 survives a chunk boundary inside a code unit", async () => {
  const bytes = new Uint8Array(Buffer.from("id,title\n1,café\n", "utf16le"));
  const rows = await collect(csvRows(chunkedBytes(bytes, 1), { encoding: "utf-16le" }));
  assert.deepEqual(rows, [{ id: "1", title: "café" }]);
});

test("encoding: an unknown label is refused, not silently utf-8", () => {
  assert.throws(() => csvRows(chunked("id\n1\n", 8), { encoding: "utf-9" }), RangeError);
});

test("input that ends mid-character keeps the damage visible", async () => {
  const bytes = new Uint8Array([...new TextEncoder().encode("id\n1"), 0xe2, 0x82]);
  const rows = await collect(csvRows(chunkedBytes(bytes, 8)));
  assert.deepEqual(rows, [{ id: "1�" }]);
});

test("a maxRowChars that would disable the bound is refused, not honoured", () => {
  for (const maxRowChars of [NaN, 0, -1]) {
    assert.throws(
      () => csvRows(chunked("id\n1\n", 64), { maxRowChars }),
      /maxRowChars must be at least 1/,
      `maxRowChars: ${maxRowChars}`,
    );
  }
});
