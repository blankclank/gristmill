import { test } from "node:test";
import assert from "node:assert/strict";
import { coerceDate, coerceInt, coerceMoney, coerceStock } from "@gristmill/coerce";
import { makeRow, parseFields, PRESETS } from "./schema.ts";
import { rowCtx } from "./fields.ts";
import { feedText } from "./testing.ts";
import { handle } from "./server.ts";

test("entry syntax: bare kind, aliased kind", () => {
  const s = parseFields("id,net:priceDot,title");
  assert.deepEqual(s.map((f) => [f.name, f.kind]), [
    ["id", "id"],
    ["net", "priceDot"],
    ["title", "title"],
  ]);
});

test("unknown kinds and bad names are rejected, not guessed", () => {
  assert.throws(() => parseFields("id,notAKind"), /unknown field kind: notAKind/);
  assert.throws(() => parseFields("id,id"), /duplicate field name/);
  assert.throws(() => parseFields(""), /empty/);
  assert.throws(() => parseFields("bad name:id"), /invalid field name/);
  assert.throws(() => parseFields("a:b:id"), /expected \[name:\]kind/);
});

test("a field name cannot reach an object's prototype", () => {
  // `nest` indexes a plain object, and at["__proto__"] is the prototype rather
  // than a key: this wrote onto Object.prototype and corrupted every later row.
  assert.throws(() => parseFields("__proto__.polluted:id"), /reserved field name/);
  assert.throws(() => parseFields("a.constructor.b:id"), /reserved field name/);
  assert.doesNotThrow(() => parseFields("bad:id"));
  assert.equal("polluted" in {}, false);
});

test("duplicates are caught on the columns, not just the field names", () => {
  assert.throws(() => parseFields("img:additionalImage[3],img_0:id"), /duplicate field name: img_0/);
});

test("a field cannot be both a value and a group", async () => {
  // Distinct columns, so the duplicate check passes them — and then nest would
  // have to make `shipping` a string and an object at once, dropping one while
  // CSV kept both.
  assert.throws(
    () => parseFields("id,shipping:id,shipping.price:priceIso"),
    /shipping is also a group/,
  );
  assert.throws(
    () => parseFields("id,shipping.price:priceIso,shipping:id"),
    /shipping is also a group/,
  );
  assert.throws(() => parseFields("a.b.c:id,a.b:title"), /a\.b is also a group/);
  assert.doesNotThrow(() => parseFields("ship:id,shipping.price:priceIso"));

  const xml = await feedText({
    rows: 1,
    format: "xml",
    schema: parseFields("id,shipping.country:countryCode,shipping.price:priceIso"),
  });
  assert.ok(xml.includes("<shipping><country>"));
});

test("brand, sku, title and description describe one product", () => {
  const schema = parseFields("brand,sku,title,description,mpn");
  for (let i = 0; i < 50; i++) {
    const r = makeRow(schema, i, 1);
    assert.ok(r.title!.startsWith(r.brand!), `${r.title} / ${r.brand}`);
    assert.ok(r.description!.includes(`by ${r.brand}`));
    assert.ok(r.sku!.startsWith(r.brand!.slice(0, 3).toUpperCase()), `${r.sku} / ${r.brand}`);
    assert.ok(r.mpn!.includes(r.brand!.slice(0, 2).toUpperCase()));
  }
});

test("a field's value does not depend on the other fields present", () => {
  const wide = makeRow(parseFields("id,title,brand,price:priceDot,stock"), 5, 1);
  const narrow = makeRow(parseFields("price:priceDot"), 5, 1);
  assert.equal(narrow.price, wide.price!);

  const renamed = makeRow(parseFields("cost:priceDot"), 5, 1);
  assert.notEqual(renamed.cost, wide.price!);
});

test("country, currency and price agree within a row", () => {
  const schema = parseFields("countryCode,currency,locale,price:priceIso,sym:priceSymbolPost");
  const byCurrency: Record<string, string> = {
    PL: "PLN", DE: "EUR", FR: "EUR", US: "USD", GB: "GBP", JP: "JPY",
  };

  for (let i = 0; i < 200; i++) {
    const r = makeRow(schema, i, 1);
    assert.equal(r.currency, byCurrency[r.countryCode!]!);
    assert.ok(r.locale!.includes(r.countryCode!));
    assert.ok(r.price!.endsWith(` ${r.currency}`), `${r.price} / ${r.currency}`);
  }
});

test("JPY renders without decimals", () => {
  const schema = parseFields("countryCode,iso:priceIso,post:priceSymbolPost,cents:priceCents");
  const jp = Array.from({ length: 300 }, (_, i) => makeRow(schema, i, 1)).filter(
    (r) => r.countryCode === "JP",
  );
  assert.ok(jp.length > 0, "no JP rows drawn");
  for (const r of jp) {
    assert.match(r.iso!, /^\d+ JPY$/); // no fractional part at all
    assert.ok(r.post!.endsWith(" ¥"), r.post);
    assert.match(r.cents!, /^\d+$/);
  }
});

test("price kinds render the same row in different shapes", () => {
  const r = makeRow(parseFields(PRESETS.prices), 3, 1);
  assert.match(r.dot!, /^\d+([.]\d{2})?$/);
  assert.match(r.comma!, /^\d+([,]\d{2})?$/);
  assert.ok(r.iso!.endsWith(` ${r.currency}`), `${r.iso} / ${r.currency}`);
  assert.match(r.cents!, /^\d+$/);
  // priceSpaced is a fixed shape, independent of the row's locale.
  assert.match(r.spaced!, /^\d{1,3}( \d{3})*(,\d{2})?$/);
});

test("row context is stable regardless of schema", () => {
  assert.equal(rowCtx(7, 1).country, rowCtx(7, 1).country);
  assert.equal(makeRow(parseFields("countryCode"), 7, 1).countryCode, rowCtx(7, 1).country);
});

// A property rather than a literal, because the value is drawn from a menu.
test("defective rows draw a varied bad value per kind, none of them readable", () => {
  const schema = parseFields("id,price:priceLocale,stock,updatedAt,availability");
  const drawn = { price: new Set<string>(), stock: new Set<string>() };

  for (let i = 0; i < 200; i++) {
    const r = makeRow(schema, i, 1, true);
    drawn.price.add(r.price!);
    drawn.stock.add(r.stock!);
    assert.equal(coerceMoney(r.price!, { currency: "EUR" }), null, r.price);
    assert.equal(coerceInt(r.stock!), undefined, r.stock);
    assert.equal(coerceDate(r.updatedAt!), undefined, r.updatedAt);
    assert.equal(coerceStock(r.availability!), "unknown", r.availability);
    assert.equal(r.id, ""); // the one kind with a single bad value
  }

  assert.ok(drawn.price.size > 3, `only ${drawn.price.size} bad prices drawn`);
  assert.ok(drawn.stock.size > 3, `only ${drawn.stock.size} bad quantities drawn`);
});

test("feed renders whatever schema it is given", async () => {
  const csv = await feedText({ rows: 3, schema: parseFields("id,net:priceDot,gross:priceComma") });
  const lines = csv.trimEnd().split("\n");
  assert.equal(lines[0], "id,net,gross");
  assert.equal(lines.length, 4);

  const xml = await feedText({ rows: 2, format: "xml", schema: parseFields("id,title") });
  assert.ok(xml.includes("<item><id>p-0</id><title>"));
  assert.ok(!xml.includes("<price>"));
});

test("a repeat is n columns in CSV and n tags in XML", async () => {
  const schema = parseFields("id,img:additionalImage[3]");
  const row = makeRow(schema, 0, 1);
  assert.deepEqual(Object.keys(row), ["id", "img_0", "img_1", "img_2"]);
  assert.equal(new Set([row.img_0, row.img_1, row.img_2]).size, 3);

  const csv = await feedText({ rows: 1, schema });
  assert.equal(csv.split("\n")[0], "id,img_0,img_1,img_2");

  const xml = await feedText({ rows: 1, format: "xml", schema });
  assert.ok(
    xml.includes(`<img>${row.img_0}</img><img>${row.img_1}</img><img>${row.img_2}</img>`),
  );

  assert.throws(() => parseFields("img:additionalImage[0]"), /count must be 1\.\.100/);
  assert.throws(() => parseFields("img:additionalImage[101]"), /count must be 1\.\.100/);
});

test("a dotted name nests in JSON and XML, stays literal in CSV", async () => {
  const schema = parseFields("id,shipping.country:countryCode,shipping.price:priceIso");

  const csv = await feedText({ rows: 1, schema });
  assert.equal(csv.split("\n")[0], "id,shipping.country,shipping.price");

  const xml = await feedText({ rows: 1, format: "xml", schema });
  assert.ok(xml.includes("<shipping><country>"));
  assert.equal(xml.match(/<shipping>/g)!.length, 1);

  const jsonl = await feedText({ rows: 1, format: "jsonl", schema });
  const row = JSON.parse(jsonl) as { id: string; shipping: { country: string; price: string } };
  assert.equal(row.id, "p-0");
  assert.match(row.shipping.country, /^[A-Z]{2}$/);
  assert.match(row.shipping.price, /^\d+(\.\d{2})? [A-Z]{3}$/);
});

test("ns prefixes every tag, undeclared, the way Merchant Center does", async () => {
  const xml = await feedText({ rows: 1, format: "xml", ns: "g", schema: parseFields("id,title") });
  assert.ok(xml.includes("<g:item><g:id>p-0</g:id><g:title>"));
  assert.ok(!xml.includes("xmlns")); // real feeds don't declare it either
});

test("a field's value is unchanged by nesting or by a sibling's count", async () => {
  const plain = makeRow(parseFields("price:priceIso"), 5, 1);
  const nested = makeRow(parseFields("img:additionalImage[2],price:priceIso"), 5, 1);
  assert.equal(nested.price, plain.price!);
});

test("server: fields and preset params, 400 on nonsense", async () => {
  const res = handle(new Request("http://x/feed?rows=2&fields=id,c:countryCode,p:priceIso"));
  const [header] = (await res.text()).split("\n");
  assert.equal(header, "id,c,p");

  const gmc = handle(new Request("http://x/feed?rows=2&preset=gmc"));
  assert.ok((await gmc.text()).split("\n")[0]!.includes("image_link"));

  assert.equal(handle(new Request("http://x/feed?fields=id,wat")).status, 400);
  assert.equal(handle(new Request("http://x/feed?preset=nope")).status, 400);
  assert.equal(handle(new Request("http://x/feed?format=bogus")).status, 400);
  // ns becomes part of every tag, so nonsense is a 400, not a 200 serving
  // `<<bad:item>`.
  assert.equal(handle(new Request("http://x/feed?format=xml&ns=%3Cbad")).status, 400);
  assert.equal(handle(new Request("http://x/feed?format=xml&ns=g")).status, 200);
});
