import { expect, test } from "bun:test";
import { makeRow, parseFields, PRESETS } from "./schema.ts";
import { rowCtx } from "./fields.ts";
import { feedText } from "./testing.ts";
import { handle } from "./server.ts";

test("entry syntax: bare kind, aliased kind", () => {
  const s = parseFields("id,net:priceDot,title");
  expect(s.map((f) => [f.name, f.kind])).toEqual([
    ["id", "id"],
    ["net", "priceDot"],
    ["title", "title"],
  ]);
});

test("unknown kinds and bad names are rejected, not guessed", () => {
  expect(() => parseFields("id,notAKind")).toThrow(/unknown field kind: notAKind/);
  expect(() => parseFields("id,id")).toThrow(/duplicate field name/);
  expect(() => parseFields("")).toThrow(/empty/);
  expect(() => parseFields("bad name:id")).toThrow(/invalid field name/);
  expect(() => parseFields("a:b:id")).toThrow(/expected \[name:\]kind/);
});

test("a field name cannot reach an object's prototype", () => {
  // `nest` walks a dotted name by indexing a plain object, and at["__proto__"]
  // is the prototype rather than a key: this wrote onto Object.prototype and
  // silently corrupted every row the server generated afterwards.
  expect(() => parseFields("__proto__.polluted:id")).toThrow(/reserved field name/);
  expect(() => parseFields("a.constructor.b:id")).toThrow(/reserved field name/);
  expect(() => parseFields("bad:id")).not.toThrow();
  expect("polluted" in {}).toBe(false);
});

test("duplicates are caught on the columns, not just the field names", () => {
  // Distinct names, colliding columns: four headers on a three-value row.
  expect(() => parseFields("img:additionalImage[3],img_0:id")).toThrow(/duplicate field name: img_0/);
});

test("a field cannot be both a value and a group", async () => {
  // Distinct columns, so the duplicate check passes them — and then nest has to
  // make `shipping` a string and an object at once. It silently dropped
  // whichever came first, while CSV kept both, so the same feed rendered two
  // different row shapes depending on the format.
  expect(() => parseFields("id,shipping:id,shipping.price:priceIso")).toThrow(
    /shipping is also a group/,
  );
  expect(() => parseFields("id,shipping.price:priceIso,shipping:id")).toThrow(
    /shipping is also a group/,
  );
  // Two levels down, and a prefix that is merely a substring, both still fine.
  expect(() => parseFields("a.b.c:id,a.b:title")).toThrow(/a\.b is also a group/);
  expect(() => parseFields("ship:id,shipping.price:priceIso")).not.toThrow();

  const xml = await feedText({
    rows: 1,
    format: "xml",
    schema: parseFields("id,shipping.country:countryCode,shipping.price:priceIso"),
  });
  expect(xml).toContain("<shipping><country>");
});

test("brand, sku, title and description describe one product", () => {
  const schema = parseFields("brand,sku,title,description,mpn");
  for (let i = 0; i < 50; i++) {
    const r = makeRow(schema, i, 1);
    expect(r.title).toStartWith(r.brand!);
    expect(r.description).toContain(`by ${r.brand}`);
    expect(r.sku).toStartWith(r.brand!.slice(0, 3).toUpperCase());
    expect(r.mpn).toContain(r.brand!.slice(0, 2).toUpperCase());
  }
});

test("a field's value does not depend on the other fields present", () => {
  // The whole point of per-field salts: this is what keeps byte ranges stable
  // and lets you add a column without rewriting every other value.
  const wide = makeRow(parseFields("id,title,brand,price:priceDot,stock"), 5, 1);
  const narrow = makeRow(parseFields("price:priceDot"), 5, 1);
  expect(narrow.price).toBe(wide.price!);

  // ...and the name is what salts it, so a rename is a different value.
  const renamed = makeRow(parseFields("cost:priceDot"), 5, 1);
  expect(renamed.cost).not.toBe(wide.price!);
});

test("country, currency and price agree within a row", () => {
  const schema = parseFields("countryCode,currency,locale,price:priceIso,sym:priceSymbolPost");
  const byCurrency: Record<string, string> = {
    PL: "PLN", DE: "EUR", FR: "EUR", US: "USD", GB: "GBP", JP: "JPY",
  };

  for (let i = 0; i < 200; i++) {
    const r = makeRow(schema, i, 1);
    expect(r.currency).toBe(byCurrency[r.countryCode!]!);
    expect(r.locale).toContain(r.countryCode!);
    expect(r.price).toEndWith(` ${r.currency}`);
  }
});

test("JPY renders without decimals", () => {
  const schema = parseFields("countryCode,iso:priceIso,post:priceSymbolPost,cents:priceCents");
  const jp = Array.from({ length: 300 }, (_, i) => makeRow(schema, i, 1)).filter(
    (r) => r.countryCode === "JP",
  );
  expect(jp.length).toBeGreaterThan(0);
  for (const r of jp) {
    expect(r.iso).toMatch(/^\d+ JPY$/); // no fractional part at all
    expect(r.post).toEndWith(" ¥");
    expect(r.cents).toMatch(/^\d+$/);
  }
});

test("price kinds render the same row in different shapes", () => {
  const r = makeRow(parseFields(PRESETS.prices), 3, 1);
  expect(r.dot).toMatch(/^\d+([.]\d{2})?$/);
  expect(r.comma).toMatch(/^\d+([,]\d{2})?$/);
  expect(r.iso).toEndWith(` ${r.currency}`);
  expect(r.cents).toMatch(/^\d+$/);
  // priceSpaced is a fixed shape, independent of the row's locale.
  expect(r.spaced).toMatch(/^\d{1,3}( \d{3})*(,\d{2})?$/);
});

test("row context is stable regardless of schema", () => {
  expect(rowCtx(7, 1).country).toBe(rowCtx(7, 1).country);
  expect(makeRow(parseFields("countryCode"), 7, 1).countryCode).toBe(rowCtx(7, 1).country);
});

test("defective rows use each kind's own bad value", () => {
  const r = makeRow(parseFields("id,price:priceLocale,stock,updatedAt,availability"), 1, 1, true);
  expect(r.price).toBe("n/a");
  expect(r.stock).toBe("TWO");
  expect(r.updatedAt).toBe("not-a-date");
  expect(r.availability).toBe("maybe");
});

test("feed renders whatever schema it is given", async () => {
  const csv = await feedText({ rows: 3, schema: parseFields("id,net:priceDot,gross:priceComma") });
  const lines = csv.trimEnd().split("\n");
  expect(lines[0]).toBe("id,net,gross");
  expect(lines.length).toBe(4);

  const xml = await feedText({ rows: 2, format: "xml", schema: parseFields("id,title") });
  expect(xml).toContain("<item><id>p-0</id><title>");
  expect(xml).not.toContain("<price>");
});

test("a repeat is n columns in CSV and n tags in XML", async () => {
  const schema = parseFields("id,img:additionalImage[3]");
  const row = makeRow(schema, 0, 1);
  expect(Object.keys(row)).toEqual(["id", "img_0", "img_1", "img_2"]);
  // Each repeat is salted by its own column name, so they differ.
  expect(new Set([row.img_0, row.img_1, row.img_2]).size).toBe(3);

  const csv = await feedText({ rows: 1, schema });
  expect(csv.split("\n")[0]).toBe("id,img_0,img_1,img_2");

  const xml = await feedText({ rows: 1, format: "xml", schema });
  expect(xml).toContain(`<img>${row.img_0}</img><img>${row.img_1}</img><img>${row.img_2}</img>`);

  expect(() => parseFields("img:additionalImage[0]")).toThrow(/count must be 1\.\.100/);
  expect(() => parseFields("img:additionalImage[101]")).toThrow(/count must be 1\.\.100/);
});

test("a dotted name nests in JSON and XML, stays literal in CSV", async () => {
  const schema = parseFields("id,shipping.country:countryCode,shipping.price:priceIso");

  const csv = await feedText({ rows: 1, schema });
  expect(csv.split("\n")[0]).toBe("id,shipping.country,shipping.price");

  const xml = await feedText({ rows: 1, format: "xml", schema });
  // Both fields land in one <shipping>, not two.
  expect(xml).toContain("<shipping><country>");
  expect(xml.match(/<shipping>/g)!.length).toBe(1);

  const jsonl = await feedText({ rows: 1, format: "jsonl", schema });
  const row = JSON.parse(jsonl) as { id: string; shipping: { country: string; price: string } };
  expect(row.id).toBe("p-0");
  expect(row.shipping.country).toMatch(/^[A-Z]{2}$/);
  expect(row.shipping.price).toMatch(/^\d+(\.\d{2})? [A-Z]{3}$/);
});

test("ns prefixes every tag, undeclared, the way Merchant Center does", async () => {
  const xml = await feedText({ rows: 1, format: "xml", ns: "g", schema: parseFields("id,title") });
  expect(xml).toContain("<g:item><g:id>p-0</g:id><g:title>");
  expect(xml).not.toContain("xmlns"); // real feeds don't declare it either
});

test("a field's value is unchanged by nesting or by a sibling's count", async () => {
  // Same property the flat schema has: salted by the column's own name.
  const plain = makeRow(parseFields("price:priceIso"), 5, 1);
  const nested = makeRow(parseFields("img:additionalImage[2],price:priceIso"), 5, 1);
  expect(nested.price).toBe(plain.price!);
});

test("server: fields and preset params, 400 on nonsense", async () => {
  const res = await handle(new Request("http://x/feed?rows=2&fields=id,c:countryCode,p:priceIso"));
  const [header] = (await res.text()).split("\n");
  expect(header).toBe("id,c,p");

  const gmc = await handle(new Request("http://x/feed?rows=2&preset=gmc"));
  expect((await gmc.text()).split("\n")[0]).toContain("image_link");

  expect(handle(new Request("http://x/feed?fields=id,wat")).status).toBe(400);
  expect(handle(new Request("http://x/feed?preset=nope")).status).toBe(400);
  // ns becomes part of every tag, so nonsense is a 400 like every other
  // nonsense parameter — not a 200 serving `<<bad:item>`.
  expect(handle(new Request("http://x/feed?format=xml&ns=%3Cbad")).status).toBe(400);
  expect(handle(new Request("http://x/feed?format=xml&ns=g")).status).toBe(200);
});
