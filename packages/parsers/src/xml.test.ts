import { expect, test } from "bun:test";
import { feed, parseFields } from "@gristmill/fixtures";
import { xmlRows } from "./xml.ts";
import { chunked, collect } from "./testing.ts";

const parse = (text: string, opts?: Parameters<typeof xmlRows>[1], size = 4096) =>
  collect(xmlRows(chunked(text, size), opts));

test("rows come out of the fixture feed", async () => {
  const rows = await collect(xmlRows(feed({ rows: 200, format: "xml" })));
  expect(rows.length).toBe(200);
  expect(rows[0]!.id).toBe("p-0");
  expect(rows[0]!.currency).toBeString();
});

test("the generator's nesting, repeats and namespace read back", async () => {
  // The round trip is the point: the fixture emits the three shapes a flat feed
  // can't express, and the parser has to hand them back intact.
  const schema = parseFields("id,shipping.country:countryCode,img:additionalImage[2]");
  const rows = await collect(xmlRows(feed({ rows: 5, format: "xml", ns: "g", schema })));

  expect(rows.length).toBe(5);
  expect(rows[0]!.id).toBe("p-0"); // g: stripped
  expect(rows[0]!.shipping).toEqual({ country: expect.stringMatching(/^[A-Z]{2}$/) });
  const img = rows[0]!.img as string[];
  expect(img).toBeArrayOfSize(2);
  expect(img[0]).not.toBe(img[1]);
});

test("attributes are @name and mixed content keeps #text", async () => {
  const rows = await parse(
    `<feed><item id="5"><price currency="PLN">12,99</price><plain>x</plain></item></feed>`,
  );
  expect(rows).toEqual([
    {
      "@id": "5",
      // Both the value and the attribute survive. Flattening here would throw
      // one of them away, and only the caller knows which one they meant.
      price: { "@currency": "PLN", "#text": "12,99" },
      plain: "x",
    },
  ]);
});

test("an empty row is emitted, not dropped", async () => {
  // The schema decides a row is unusable. A row that never reaches it is
  // missing from the reject count as well as from the store.
  const rows = await parse(`<f><item/><item><b>y</b></item><item></item></f>`);
  expect(rows).toEqual([{}, { b: "y" }, {}]);
});

test("a tag repeated inside its parent becomes an array", async () => {
  const rows = await parse(
    `<feed><item><tag>a</tag><tag>b</tag><tag>c</tag></item></feed>`,
  );
  expect(rows[0]!.tag).toEqual(["a", "b", "c"]);
});

test("nested groups nest", async () => {
  const rows = await parse(
    `<feed><item><shipping><country>PL</country><price>9.99</price></shipping></item></feed>`,
  );
  expect(rows[0]!.shipping).toEqual({ country: "PL", price: "9.99" });
});

test("the row element defaults to the first child of the root", async () => {
  // No configuration, and the row tag is not called "item".
  const rows = await parse(`<catalog><product><id>1</id></product><product><id>2</id></product></catalog>`);
  expect(rows.map((r) => r.id)).toEqual(["1", "2"]);
});

test("an <rss> root is a row deeper, because RSS 2.0 says so", async () => {
  // Merchant Center feeds are this shape. Without the exception the default
  // returns a single row holding the entire channel.
  const rows = await parse(
    `<rss version="2.0"><channel><title>shop</title>` +
      `<item><g:id>1</g:id></item><item><g:id>2</g:id></item>` +
      `</channel></rss>`,
  );
  expect(rows).toEqual([{ id: "1" }, { id: "2" }]);
});

test("a row element can be named, and outer elements are ignored", async () => {
  const rows = await parse(
    `<rss><channel><title>ignored</title><item><id>1</id></item></channel></rss>`,
    { item: "item" },
  );
  expect(rows).toEqual([{ id: "1" }]);
});

test("namespace prefixes are dropped unless asked for", async () => {
  const gmc = `<feed><item><g:id>1</g:id><g:price>10.00 USD</g:price></item></feed>`;
  // Note the prefix is never declared. A namespace-aware parser errors here;
  // real feeds do this constantly.
  expect(await parse(gmc)).toEqual([{ id: "1", price: "10.00 USD" }]);
  expect(await parse(gmc, { stripPrefix: false })).toEqual([
    { "g:id": "1", "g:price": "10.00 USD" },
  ]);
});

test("an element named __proto__ is a field, not the prototype", async () => {
  // Legal XML, and on a normal object the assignment reaches the inherited
  // setter: the field vanished from the row and the row's prototype became
  // [Object.prototype, {polluted}] — so it answered to `instanceof Array` and
  // had a `length` of 2.
  const rows = await parse(
    `<feed><item><id>1</id><__proto__><polluted>yes</polluted></__proto__></item></feed>`,
  );
  const row = rows[0]!;
  expect(Object.keys(row)).toEqual(["id", "__proto__"]);
  expect(row["__proto__"]).toEqual({ polluted: "yes" });
  expect(Object.getPrototypeOf(row)).toBeNull();
  expect(row).not.toBeInstanceOf(Array);
  // Nothing global was touched either, before or after the fix.
  expect("polluted" in {}).toBe(false);
});

test("CDATA and escaped entities come back as text", async () => {
  const rows = await parse(
    `<feed><item><a><![CDATA[Steel & Oak]]></a><b>Steel &amp; Oak</b></item></feed>`,
  );
  expect(rows[0]!.a).toBe("Steel & Oak");
  expect(rows[0]!.b).toBe("Steel & Oak");
});

test("comments, processing instructions and a DOCTYPE are skipped", async () => {
  const rows = await parse(
    `<?xml version="1.0"?><!DOCTYPE feed SYSTEM "f.dtd" [<!ENTITY x "no">]>` +
      `<feed><!-- a > inside a comment --><item><a>1</a><?php die() ?><b>2</b></item></feed>`,
  );
  expect(rows).toEqual([{ a: "1", b: "2" }]);
});

test("numeric character references decode, decimal and hex", async () => {
  const rows = await parse(
    `<f><item><a>caf&#233;</a><b>caf&#xE9;</b><c>&#128512;</c></item></f>`,
  );
  expect(rows[0]).toEqual({ a: "café", b: "café", c: "😀" });
});

test("an entity nobody declared stays exactly as written", async () => {
  // Bare `&` is malformed XML and every feed ships it. Failing a whole
  // catalogue over one character is the wrong trade, and inventing a value for
  // `&nbsp;` in a price field is a worse one.
  const rows = await parse(
    `<f><item><a>Tom &amp; Jerry</a><b>M&S</b><c>a&nbsp;b</c>` +
      // The lookup is a Map for this reason: on an object literal these two
      // resolve to a function and a prototype.
      `<d>&constructor;&__proto__;</d></item></f>`,
  );
  expect(rows[0]).toEqual({ a: "Tom & Jerry", b: "M&S", c: "a&nbsp;b", d: "&constructor;&__proto__;" });
});

test("attributes take either quote, and a > inside one is not the tag end", async () => {
  const rows = await parse(`<f><item a='one' b="x>y" c="&amp;" d = "spaced"/></f>`);
  expect(rows).toEqual([{ "@a": "one", "@b": "x>y", "@c": "&", "@d": "spaced" }]);
});

test("mixed content keeps the spacing between its children", async () => {
  const rows = await parse(`<f><item><a>one <b/> two</a></item></f>`);
  expect((rows[0]!.a as Record<string, string>)["#text"]).toBe("one  two");
});

test.each([
  ["a close tag that closes nothing", `<f><item><a>1</b></item></f>`],
  ["a close tag for an element that never opened", `<f><item></a></item></f>`],
  ["a close tag past the root", `<f><item/></f></f>`],
  ["a bare < in text", `<f><item><a>2 < 3</a></item></f>`],
  ["an attribute with no value", `<f><item a><b>1</b></item></f>`],
  ["an unquoted attribute value", `<f><item a=1><b>1</b></item></f>`],
  ["an attribute with no name", `<f><item ="1"><b>1</b></item></f>`],
  ["an element with no name", `<f><item>< a>1</a></item></f>`],
  ["an unterminated comment", `<f><item><!-- forever</f>`],
  ["an unterminated CDATA section", `<f><item><![CDATA[forever</f>`],
  ["input that ends inside a tag", `<f><item><a`],
  ["input that ends with elements open", `<f><item><a>1</a>`],
  ["nesting with no bottom", `<f>${"<a>".repeat(300)}`],
])("fatal: %s", async (_, doc) => {
  await expect(parse(doc)).rejects.toThrow();
});

test("a token that never ends is dropped rather than buffered forever", async () => {
  // The two bounded-memory guards, and the only paths where this parser gives
  // up on input that is still arriving. Both are the XML spelling of the CSV
  // parser's maxRowChars: without them one unclosed construct turns the rest of
  // a 40 GB feed into a single token, or a single stack.
  const forever = (head: string, piece: string) => {
    let n = 0;
    return new ReadableStream<Uint8Array>({
      pull(c) {
        // Well past the 4 MB token cap, and never a boundary in sight.
        if (n++ > 200) return c.error(new Error("parser kept reading"));
        c.enqueue(new TextEncoder().encode(n === 1 ? head : piece.repeat(65536)));
      },
    });
  };
  await expect(collect(xmlRows(forever(`<f><item><a><![CDATA[`, "x")))).rejects.toThrow(
    /no token boundary/,
  );
  await expect(collect(xmlRows(forever(`<f><item>`, "<a>")))).rejects.toThrow(/nested deeper/);
});

test("malformed XML fails the run rather than truncating it", async () => {
  // An unclosed <item> swallows every element after it, so there is no honest
  // row count to return — unlike CSV, where the next line stands on its own.
  await expect(collect(xmlRows(feed({ rows: 200, format: "xml", broken: 0.02 })))).rejects.toThrow();
});

test("the result is identical whatever the chunk boundaries are", async () => {
  const text = await new Response(feed({ rows: 30, format: "xml" })).text();
  const whole = await parse(text, undefined, 1 << 20);
  expect(whole.length).toBe(30);
  for (const size of [1, 2, 7, 64, 997]) {
    expect(await parse(text, undefined, size), `chunk size ${size}`).toEqual(whole);
  }
});

test("every token survives being cut in half, at every offset", async () => {
  // The fixture feed is elements, text and attributes only. This one is the
  // rest of the grammar, and a token held for the next chunk is the one thing
  // in the parser that can silently run twice — so every construct is split at
  // every character rather than at a few sampled sizes.
  const doc =
    `<?xml version="1.0"?><!DOCTYPE f [<!ENTITY e "x">]><f><!--c--><item id="1">` +
    `<a>caf&#233; &amp; bar</a><b><![CDATA[<raw> & co]]></b><c x='>'/><d><e>1</e><e>2</e></d>` +
    `</item></f>`;
  const whole = await parse(doc, undefined, 1 << 20);
  expect(whole).toEqual([
    {
      "@id": "1",
      a: "café & bar",
      b: "<raw> & co",
      c: { "@x": ">" },
      d: { e: ["1", "2"] },
    },
  ]);
  for (let size = 1; size <= doc.length; size++) {
    expect(await parse(doc, undefined, size), `chunk size ${size}`).toEqual(whole);
  }
});
