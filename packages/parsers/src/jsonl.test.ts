import { test } from "node:test";
import assert from "node:assert/strict";
import { feed, parseFields, PRESETS } from "@gristmill/fixtures";
import { jsonlRows, type JsonlOptions } from "./jsonl.ts";
import { chunked, chunkedBytes, collect, latin1 } from "./testing.ts";

const parse = (text: string, size = 4096, opts?: JsonlOptions) =>
  collect(jsonlRows(chunked(text, size), opts));

test("parses a line per row, nesting and repeated fields intact", async () => {
  const rows = await collect(jsonlRows(feed({ rows: 200, format: "jsonl" })));
  assert.equal(rows.length, 200);
  assert.equal(rows[0]!.id, "p-0");
  assert.equal(rows[199]!.id, "p-199");

  const gmc = await collect(
    jsonlRows(feed({ rows: 3, format: "jsonl", schema: parseFields(PRESETS.gmc) })),
  );
  const shipping = gmc[0]!.shipping as Record<string, unknown>;
  assert.equal(typeof shipping.country, "string");
  assert.ok(Array.isArray(gmc[0]!.additional_image_link));
});

test("a raw newline cannot occur in a string, and an escaped one does not split a row", async () => {
  // RFC 8259 forbids unescaped control characters inside strings.
  assert.throws(() => JSON.parse('{"title":"two\nlines"}'), SyntaxError);
  assert.equal(JSON.stringify({ title: "two\nlines" }), '{"title":"two\\nlines"}');

  const doc = '{"title":"two\\nlines"}\n{"id":"b"}\n';
  assert.deepEqual(await parse(doc, 1), [{ title: "two\nlines" }, { id: "b" }]);
});

test("blank lines are whitespace, not empty rows", async () => {
  assert.deepEqual(await parse('\n\n{"id":"a"}\n   \n\n{"id":"b"}\n\n', 3), [
    { id: "a" },
    { id: "b" },
  ]);
});

test("a file that does not end in a newline still ends in a row", async () => {
  assert.deepEqual(await parse('{"id":"a"}\n{"id":"b"}', 4), [{ id: "a" }, { id: "b" }]);
  assert.deepEqual(await parse('{"id":"a"}', 1), [{ id: "a" }]);
  assert.deepEqual(await parse("", 4), []);
});

test("a CRLF feed loses its carriage return rather than every row", async () => {
  assert.deepEqual(await parse('{"id":"a"}\r\n{"id":"b"}\r\n', 3), [{ id: "a" }, { id: "b" }]);
});

test("an unparseable line is reported and the rest of the catalogue survives", async () => {
  let skipped = 0;
  const rows = await collect(
    jsonlRows(feed({ rows: 500, format: "jsonl", broken: 0.02 }), { onSkip: () => skipped++ }),
  );
  assert.ok(skipped > 0, "a broken feed skipped nothing");
  assert.equal(rows.length + skipped, 500);
});

test("a scalar, a null and an array line are not rows", async () => {
  let skipped = 0;
  const rows = await parse('1\nnull\n"x"\n{"id":"a"}\n[2]\n', 4, { onSkip: () => skipped++ });
  assert.deepEqual(rows, [{ id: "a" }]);
  assert.equal(skipped, 4);
});

test("a truncated download skips its last line, and cannot be told from a short feed", async () => {
  // A cut mid-line reports itself; a cut on the newline is a valid document. Neither fails the run.
  let skipped: string[] = [];
  assert.deepEqual(await parse('{"id":"a"}\n{"id":"b"', 4, { onSkip: (r) => skipped.push(r!) }), [
    { id: "a" },
  ]);
  assert.deepEqual(skipped, ['{"id":"b"']);

  skipped = [];
  assert.deepEqual(await parse('{"id":"a"}\n', 4, { onSkip: (r) => skipped.push(r!) }), [
    { id: "a" },
  ]);
  assert.deepEqual(skipped, []);
});

test("a line with no boundary is abandoned, and the next one still parses", async () => {
  let skipped = 0;
  const doc = `{"a":"${"x".repeat(5000)}"}\n{"id":"a"}\n`;
  // Unlike `jsonRows`, which has nothing to resync to and fails the run.
  const rows = await parse(doc, 512, { maxRowChars: 1000, onSkip: () => skipped++ });
  assert.deepEqual(rows, [{ id: "a" }]);
  assert.equal(skipped, 1);

  // The abandoned line is dropped whole, even when the run ends inside it.
  assert.deepEqual(await parse(`{"a":"${"x".repeat(5000)}"}`, 512, { maxRowChars: 1000 }), []);
});

test("__proto__ in a feed does not reach the prototype", async () => {
  const rows = await parse('{"__proto__":{"pwned":1},"id":"a"}\n', 4);
  assert.equal(Object.getPrototypeOf(rows[0]!), Object.prototype);
  assert.equal((({}) as Record<string, unknown>).pwned, undefined);
});

test("the result is identical whatever the chunk boundaries are", async () => {
  const text = await new Response(feed({ rows: 40, format: "jsonl" })).text();
  const whole = await parse(text, 1 << 20);
  assert.equal(whole.length, 40);
  for (const size of [1, 2, 3, 7, 13, 64, 997]) {
    assert.deepEqual(await parse(text, size), whole, `chunk size ${size}`);
  }
});

test("encoding: a latin-1 feed decodes, and the default would have corrupted it", async () => {
  const bytes = latin1('{"title":"café"}\n');
  const rows = await collect(jsonlRows(chunkedBytes(bytes, 3), { encoding: "iso-8859-1" }));
  assert.deepEqual(rows, [{ title: "café" }]);

  const wrong = await collect(jsonlRows(chunkedBytes(bytes, 3)));
  assert.deepEqual(wrong, [{ title: "caf�" }]);
});

test("encoding: an unknown label is refused, not silently utf-8", () => {
  assert.throws(() => jsonlRows(chunked("{}\n", 8), { encoding: "utf-9" }), RangeError);
});

test("a maxRowChars that would disable the bound is refused, not honoured", () => {
  for (const maxRowChars of [NaN, 0, -1]) {
    assert.throws(
      () => jsonlRows(chunked('{"id":"1"}\n', 64), { maxRowChars }),
      /maxRowChars must be at least 1/,
      `maxRowChars: ${maxRowChars}`,
    );
  }
});
