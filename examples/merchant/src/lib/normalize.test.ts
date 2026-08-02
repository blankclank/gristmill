import { test } from "node:test";
import assert from "node:assert/strict";
import { noopLogger, type Ctx } from "@gristmill/core";
import type { XmlNode } from "@gristmill/parsers";
import { googleMerchantProduct } from "./normalize.ts";
import { productSchema } from "./product.ts";

const product = googleMerchantProduct({ feedId: "feed-1", isAdult: false, countryCode: "DK" });

const silent: Ctx = { count: () => {}, time: () => () => {}, log: noopLogger };
const read = (row: XmlNode) => product(row, silent);

/** The same read, with what it reported about itself. */
const counting = (row: XmlNode) => {
  const counts: Record<string, number> = {};
  product(row, { ...silent, count: (name, n = 1) => void (counts[name] = (counts[name] ?? 0) + n) });
  return counts;
};

const item = (over: Record<string, unknown> = {}) => ({
  "g:title": "Kasserolle",
  "g:link": "https://example.test/p/1",
  "g:image_link": "https://cdn.example.test/1.jpg",
  "g:price": "449.95 DKK",
  "g:availability": "in_stock",
  ...over,
});

test("a price reads the same whichever way the merchant groups it", () => {
  const amount = (price: string) => read(item({ "g:price": price })).priceAmount;

  assert.equal(amount("449.95 DKK"), 449.95);
  assert.equal(amount("1,234.56 USD"), 1234.56);
  assert.equal(amount("1.234,56 EUR"), 1234.56);
  assert.equal(amount("1 299,00 SEK"), 1299);
  // JPY has no minor unit, so the major amount is the number as written.
  assert.equal(amount("12345 JPY"), 12345);
});

test("a price with no currency is not a price", () => {
  const row = read(item({ "g:price": "nonsense" }));
  assert.equal(row.priceAmount, undefined);
  assert.equal(row.priceCurrency, undefined);
});

test("a sale price in effect is the price, an expired one is not", () => {
  const withSale = (window: string) =>
    read(
      item({
        "g:sale_price": "199.95 DKK",
        "g:sale_price_effective_date": window,
      }),
    );

  const live = withSale("2020-01-01T00:00Z/2999-01-01T00:00Z");
  assert.equal(live.priceAmount, 199.95);
  assert.equal(live.salePriceAmount, 199.95);

  const expired = withSale("2020-01-01T00:00Z/2020-02-01T00:00Z");
  assert.equal(expired.priceAmount, 449.95);
  assert.equal(expired.salePriceAmount, null);

  // Merchant Center's own spelling: an offset zone, and spaces around the separator.
  assert.equal(withSale("2020-01-01T00:00+0100 / 2999-01-01T00:00+0100").salePriceAmount, 199.95);
  // No zone is UTC, never the host's — the run's answer must not depend on TZ.
  assert.equal(withSale("2020-01-01T00:00 / 2020-01-02T00:00").salePriceAmount, null);
  // A window that is not a window at all leaves the sale price in effect.
  assert.equal(withSale("soon / later").salePriceAmount, 199.95);
});

test("shipping is read out of the container element, not past it", () => {
  const one = read(item({ "g:shipping": { "g:country": "DK", "g:price": "49.00 DKK" } }));
  assert.equal(one.shippingPriceAmount, 49);

  assert.equal(read(item()).shippingPriceAmount, null);
});

test("one shipping block per country picks the feed's own country", () => {
  const row = read(
    item({
      "g:shipping": [
        { "g:country": "SE", "g:price": "79.00 SEK" },
        { "g:country": "DK", "g:price": "49.00 DKK" },
      ],
    }),
  );
  assert.equal(row.shippingPriceAmount, 49);
});

test("stock takes Google's wording, a merchant's, and a bare quantity", () => {
  const stock = (v: unknown) => read(item({ "g:availability": v })).stockStatus;

  assert.equal(stock("in_stock"), "in_stock");
  assert.equal(stock("På lager"), "in_stock");
  assert.equal(stock("Ikke på lager"), "out_of_stock");
  assert.equal(stock("42"), "in_stock");
  assert.equal(stock("0"), "out_of_stock");
  assert.equal(stock(undefined), "unknown");
});

test("an entity decodes, and one that only exists on Object.prototype does not", () => {
  assert.equal(read(item({ "g:title": "Salt &amp; Pepper" })).title, "Salt & Pepper");
  assert.equal(read(item({ "g:title": "Caf&eacute; 30&deg;" })).title, "Café 30°");
  assert.equal(read(item({ "g:title": "Sofa &constructor; Ltd" })).title, "Sofa &constructor; Ltd");
});

test("a character reference nobody can encode stays written, rather than killing the run", () => {
  // fromCodePoint throws on these, and a throw out of normalize takes the whole feed down.
  assert.equal(read(item({ "g:title": "Pot &#99999999;" })).title, "Pot &#99999999;");
  assert.equal(read(item({ "g:title": "Pot &#x110000;" })).title, "Pot &#x110000;");
  assert.equal(read(item({ "g:title": "Pot &#xD800;" })).title, "Pot &#xD800;");
  // The legal ones still decode, in both bases.
  assert.equal(read(item({ "g:title": "Caf&#233; &#x2014; 3L" })).title, "Café — 3L");
});

test("markup is flattened and a long value truncated rather than rejected", () => {
  const row = read(
    item({
      "g:title": "<b>Kasserolle</b><script>steal()</script> 3L",
      "g:description": "x".repeat(6000),
    }),
  );
  assert.equal(row.title, "Kasserolle 3L");
  assert.equal(row.description?.length, 5000);
});

test("a link written as an Atom attribute is still a link", () => {
  assert.equal(
    read(item({ "g:link": undefined, link: { "@href": "https://example.test/p/2" } })).originalUrl,
    "https://example.test/p/2",
  );
});

test("a damaged first image does not take the rest of the repeat down", () => {
  const row = read(
    item({
      "g:image_link": "",
      "g:additional_image_link": ["", "https://cdn.example.test/2.jpg", "https://cdn.example.test/3.jpg"],
    }),
  );
  assert.deepEqual(row.imageUrls, [
    "https://cdn.example.test/2.jpg",
    "https://cdn.example.test/3.jpg",
  ]);
});

test("what a read loses is counted, because no rejection will name it", () => {
  // A rejection says `priceAmount`; only the counter says the feed sent a price this could not read.
  assert.deepEqual(counting(item({ "g:price": "nonsense" })), { "g:price unreadable": 1 });
  // The rest are nullable or accepted downstream, so they vanish with no rejection at all.
  assert.deepEqual(counting(item({ "g:sale_price": "gratis" })), { "g:sale_price unreadable": 1 });
  assert.deepEqual(counting(item({ "g:availability": "flimflam" })), {
    "g:availability unrecognised": 1,
  });
  assert.deepEqual(counting(item({ "g:gender": "robot" })), { "g:gender dropped": 1 });
  assert.deepEqual(counting(item({ "g:title": "x".repeat(600) })), { "title truncated": 1 });

  // Absent is not unreadable: a feed that never sends the element has lost nothing.
  assert.deepEqual(counting(item()), {});
});

test("what normalize returns for a whole row satisfies the schema", () => {
  const row = read(
    item({
      "g:description": "A pot.",
      "g:brand": "Acme",
      "g:condition": "New",
      "g:age_group": "Adult",
      "g:gtin": "4000000000006",
      "g:gender": "Dame",
      "g:shipping": { "g:country": "DK", "g:price": "49.00 DKK" },
    }),
  );

  const result = productSchema["~standard"].validate(row);
  assert.ok(!("then" in result), "the schema validates synchronously");
  assert.equal(result.issues, undefined, JSON.stringify(result.issues));
  assert.equal(result.value?.feedId, "feed-1");
  assert.equal(result.value?.identifiers.gtin, "4000000000006");
  assert.deepEqual(
    result.value?.attributes.find((a) => a.type === "gender"),
    { type: "gender", value: "female" },
  );
});
