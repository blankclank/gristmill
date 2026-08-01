// One test per tier, asserting the contract that tier promises. What a parser
// actually does with them belongs to the parser suites; this file only proves
// the generator emits what it claims to.

import { test } from "node:test";
import assert from "node:assert/strict";
import { feed } from "./stream.ts";
import { feedText } from "./testing.ts";
import { handle } from "./server.ts";
import { parseFields } from "./schema.ts";
import { FORMATS, type FormatName } from "./formats.ts";

const ROWS = 400;
const SCHEMA = parseFields("id,title,price:priceIso,img:additionalImage[2],shipping.country:countryCode");

const at = (format: FormatName, opts = {}) =>
  feedText({
    rows: ROWS,
    format,
    schema: SCHEMA,
    ...(format === "dsv" ? { delimiter: ";" } : {}),
    ...opts,
  });

function rowsOf(format: FormatName, text: string): unknown[] {
  if (format === "json") return JSON.parse(text).items;
  if (format === "jsonl") return text.trimEnd().split("\n").map((l) => JSON.parse(l));
  // Not by line: a messy item is allowed to span several of them.
  if (format === "xml") return text.match(/<\/item>/g) ?? [];
  return text.trimEnd().split(/\r?\n/).slice(1); // drop the header
}

const unparseableLine = (text: string) =>
  text.trimEnd().split("\n").some((l) => {
    try {
      JSON.parse(l);
      return false;
    } catch {
      return true;
    }
  });

test("every format serves a clean document, and the same one twice", async () => {
  for (const format of FORMATS) {
    assert.equal(rowsOf(format, await at(format)).length, ROWS, format);
    assert.equal(await at(format), await at(format), format);
  }
});

test("bad: the values are junk, the document is not", async () => {
  for (const format of FORMATS) {
    const text = await at(format, { bad: 0.3 });
    assert.equal(rowsOf(format, text).length, ROWS, format);
    assert.notEqual(text, await at(format), format);
    assert.equal(text, await at(format, { bad: 0.3 }), `${format} is not deterministic`);
  }
});

// JSON.parse is the reference implementation, so json and jsonl round-trip
// here. CSV and XML do it against their own parsers, in packages/parsers.
test("messy: legal encodings the reader must see through", async () => {
  for (const format of FORMATS) {
    const text = await at(format, { messy: 0.5 });
    assert.notEqual(text, await at(format), format);
    assert.equal(text, await at(format, { messy: 0.5 }), `${format} is not deterministic`);

    if (format === "json" || format === "jsonl") {
      assert.deepEqual(rowsOf(format, text), rowsOf(format, await at(format)), format);
    } else {
      assert.equal(rowsOf(format, text).length, ROWS, format);
    }
  }
});

test("malformed: the element is damaged, the document survives", async () => {
  for (const format of FORMATS) {
    if (format === "xml") continue; // no skip path to exercise — see below
    const text = await at(format, { malformed: 0.2 });
    assert.notEqual(text, await at(format), format);
    assert.equal(text, await at(format, { malformed: 0.2 }), `${format} is not deterministic`);

    if (format === "json") {
      // The array still closes, which is what keeps the scanner positioned.
      assert.ok(text.endsWith("]}"));
      assert.throws(() => JSON.parse(text));
    } else if (format === "jsonl") {
      assert.ok(unparseableLine(text));
    }
  }
});

test("malformed is refused for XML, which has no skip path", () => {
  assert.throws(() => feed({ rows: 10, format: "xml", malformed: 0.1 }), /no malformed rows/);
  assert.equal(handle(new Request("http://x/feed?format=xml&malformed=0.1")).status, 400);
});

test("broken: the document itself stops being one", async () => {
  const json = await at("json", { broken: 0.02 });
  assert.throws(() => JSON.parse(json));
  assert.ok(unparseableLine(await at("jsonl", { broken: 0.02 })));

  for (const format of FORMATS) {
    assert.equal(
      await at(format, { broken: 0.02 }),
      await at(format, { broken: 0.02 }),
      `${format} is not deterministic`,
    );
  }
});

test("the tiers pick different rows, and never stack on one", async () => {
  const one = (opts: object) => at("jsonl", { rows: 300, ...opts });
  const four = await Promise.all(
    [{ bad: 0.5 }, { messy: 0.5 }, { malformed: 0.5 }, { broken: 0.5 }].map(one),
  );
  assert.equal(new Set(four).size, 4);

  // Broken beats malformed beats messy: a row picked by all three renders once.
  assert.equal((await one({ messy: 1, malformed: 1, broken: 1 })).trimEnd().split("\n").length, 300);
});

// Otherwise `from=` and HTTP Range stop working the moment a feed has defects.
test("a defective feed is still addressable by row", async () => {
  const opts = { format: "jsonl" as const, schema: SCHEMA, bad: 0.2, messy: 0.2, malformed: 0.1, broken: 0.01 };
  const whole = await feedText({ rows: 200, ...opts });
  const tail = await feedText({ rows: 100, from: 100, ...opts });
  assert.ok(whole.endsWith(tail), "rows 100..200 do not match a from=100 request");
});
