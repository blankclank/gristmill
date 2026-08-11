import assert from "node:assert/strict";
import { test } from "vitest";
import { feed, parseFields } from "../fixtures/index.ts";
import { chunked, chunkedBytes, collect, latin1 } from "./testing.ts";
import { xmlRows } from "./xml.ts";

const parse = (
	text: string,
	opts?: Parameters<typeof xmlRows>[1],
	size = 4096,
) => collect(xmlRows(chunked(text, size), opts));

/** Parser nodes are null-prototype (see xml.ts); deepStrictEqual compares prototypes. */
const plain = (v: unknown): unknown =>
	Array.isArray(v)
		? v.map(plain)
		: v !== null && typeof v === "object"
			? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, plain(x)]))
			: v;

const sameShape = (actual: unknown, expected: unknown, message?: string) =>
	assert.deepEqual(plain(actual), plain(expected), message);

test("rows come out of the fixture feed", async () => {
	const rows = await collect(xmlRows(feed({ rows: 200, format: "xml" })));
	assert.equal(rows.length, 200);
	assert.equal(rows[0]!.id, "p-0");
	assert.equal(typeof rows[0]!.currency, "string");
});

test("the generator's nesting, repeats and namespace read back", async () => {
	const schema = parseFields(
		"id,shipping.country:countryCode,img:additionalImage[2]",
	);
	const rows = await collect(
		xmlRows(feed({ rows: 5, format: "xml", ns: "g", schema })),
	);

	assert.equal(rows.length, 5);
	assert.equal(rows[0]!.id, "p-0"); // g: stripped
	const shipping = rows[0]!.shipping as Record<string, string>;
	assert.deepEqual(Object.keys(shipping), ["country"]);
	assert.match(shipping.country!, /^[A-Z]{2}$/);
	const img = rows[0]!.img as string[];
	assert.ok(
		Array.isArray(img) && img.length === 2,
		`expected two images, got ${img}`,
	);
	assert.notEqual(img[0], img[1]);
});

test("attributes are @name and mixed content keeps #text", async () => {
	const rows = await parse(
		`<feed><item id="5"><price currency="PLN">12,99</price><plain>x</plain></item></feed>`,
	);
	sameShape(rows, [
		{
			"@id": "5",
			price: { "@currency": "PLN", "#text": "12,99" },
			plain: "x",
		},
	]);
});

test("an empty row is emitted, not dropped", async () => {
	const rows = await parse(`<f><item/><item><b>y</b></item><item></item></f>`);
	sameShape(rows, [{}, { b: "y" }, {}]);
});

test("a tag repeated inside its parent becomes an array", async () => {
	const rows = await parse(
		`<feed><item><tag>a</tag><tag>b</tag><tag>c</tag></item></feed>`,
	);
	assert.deepEqual(rows[0]!.tag, ["a", "b", "c"]);
});

test("nested groups nest", async () => {
	const rows = await parse(
		`<feed><item><shipping><country>PL</country><price>9.99</price></shipping></item></feed>`,
	);
	sameShape(rows[0]!.shipping, { country: "PL", price: "9.99" });
});

test("the row element defaults to the first child of the root", async () => {
	const rows = await parse(
		`<catalog><product><id>1</id></product><product><id>2</id></product></catalog>`,
	);
	assert.deepEqual(
		rows.map((r) => r.id),
		["1", "2"],
	);
});

test("an <rss> root is a row deeper, because RSS 2.0 says so", async () => {
	const rows = await parse(
		`<rss version="2.0"><channel><title>shop</title>` +
			`<item><g:id>1</g:id></item><item><g:id>2</g:id></item>` +
			`</channel></rss>`,
	);
	sameShape(rows, [{ id: "1" }, { id: "2" }]);
});

test("a row element can be named, and outer elements are ignored", async () => {
	const rows = await parse(
		`<rss><channel><title>ignored</title><item><id>1</id></item></channel></rss>`,
		{ item: "item" },
	);
	sameShape(rows, [{ id: "1" }]);
});

test("namespace prefixes are dropped unless asked for", async () => {
	const gmc = `<feed><item><g:id>1</g:id><g:price>10.00 USD</g:price></item></feed>`;
	sameShape(await parse(gmc), [{ id: "1", price: "10.00 USD" }]);
	sameShape(await parse(gmc, { stripPrefix: false }), [
		{ "g:id": "1", "g:price": "10.00 USD" },
	]);
});

test("an element named __proto__ is a field, not the prototype", async () => {
	// Legal XML: on a normal object the assignment reaches the inherited setter.
	const rows = await parse(
		`<feed><item><id>1</id><__proto__><polluted>yes</polluted></__proto__></item></feed>`,
	);
	const row = rows[0]!;
	assert.deepEqual(Object.keys(row), ["id", "__proto__"]);
	// biome-ignore lint/suspicious/noProto: reading it is the assertion — it must be an own key
	sameShape(row.__proto__, { polluted: "yes" });
	assert.equal(Object.getPrototypeOf(row), null);
	assert.ok(!Array.isArray(row));
	assert.equal("polluted" in {}, false);
});

test("CDATA and escaped entities come back as text", async () => {
	const rows = await parse(
		`<feed><item><a><![CDATA[Steel & Oak]]></a><b>Steel &amp; Oak</b></item></feed>`,
	);
	assert.equal(rows[0]!.a, "Steel & Oak");
	assert.equal(rows[0]!.b, "Steel & Oak");
});

test("comments, processing instructions and a DOCTYPE are skipped", async () => {
	const rows = await parse(
		`<?xml version="1.0"?><!DOCTYPE feed SYSTEM "f.dtd" [<!ENTITY x "no">]>` +
			`<feed><!-- a > inside a comment --><item><a>1</a><?php die() ?><b>2</b></item></feed>`,
	);
	sameShape(rows, [{ a: "1", b: "2" }]);
});

test("numeric character references decode, decimal and hex", async () => {
	const rows = await parse(
		`<f><item><a>caf&#233;</a><b>caf&#xE9;</b><c>&#128512;</c></item></f>`,
	);
	sameShape(rows[0], { a: "café", b: "café", c: "😀" });
});

test("an entity nobody declared stays exactly as written", async () => {
	// Bare `&` is malformed XML and every feed ships it.
	const rows = await parse(
		`<f><item><a>Tom &amp; Jerry</a><b>M&S</b><c>a&nbsp;b</c>` +
			// Why the lookup is a Map: on an object literal these resolve to a function and a prototype.
			`<d>&constructor;&__proto__;</d></item></f>`,
	);
	sameShape(rows[0], {
		a: "Tom & Jerry",
		b: "M&S",
		c: "a&nbsp;b",
		d: "&constructor;&__proto__;",
	});
});

test("attributes take either quote, and a > inside one is not the tag end", async () => {
	const rows = await parse(
		`<f><item a='one' b="x>y" c="&amp;" d = "spaced"/></f>`,
	);
	sameShape(rows, [{ "@a": "one", "@b": "x>y", "@c": "&", "@d": "spaced" }]);
});

test("mixed content keeps the spacing between its children", async () => {
	const rows = await parse(`<f><item><a>one <b/> two</a></item></f>`);
	assert.equal((rows[0]!.a as Record<string, string>)["#text"], "one  two");
});

for (const [name, doc] of [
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
] as const) {
	test(`fatal: ${name}`, async () => {
		await assert.rejects(parse(doc));
	});
}

test("a token that never ends is dropped rather than buffered forever", async () => {
	// Without the caps, one unclosed construct turns the rest of the feed into a single token.
	const forever = (head: string, piece: string) => {
		let n = 0;
		return new ReadableStream<Uint8Array>({
			pull(c) {
				// Well past the 4 MB token cap, and never a boundary in sight.
				if (n++ > 200) return c.error(new Error("parser kept reading"));
				c.enqueue(
					new TextEncoder().encode(n === 1 ? head : piece.repeat(65536)),
				);
			},
		});
	};
	await assert.rejects(
		collect(xmlRows(forever(`<f><item><a><![CDATA[`, "x"))),
		/no token boundary/,
	);
	await assert.rejects(
		collect(xmlRows(forever(`<f><item>`, "<a>"))),
		/nested deeper/,
	);
});

test("maxTokenChars moves the boundary a text node is allowed to reach", async () => {
	const doc = (chars: number) =>
		`<f><item><a>${"x".repeat(chars)}</a></item></f>`;
	await assert.rejects(parse(doc(5_000_000)), /no token boundary in 4000000/);
	sameShape(await parse(doc(5_000_000), { maxTokenChars: 8_000_000 }), [
		{ a: "x".repeat(5_000_000) },
	]);
	await assert.rejects(
		parse(doc(20_000), { maxTokenChars: 10_000 }),
		/no token boundary in 10000/,
	);
});

test("a maxTokenChars that would disable the bound is refused, not honoured", async () => {
	// `buf.length > NaN` is false forever: the feed would grow until the heap dies.
	for (const maxTokenChars of [NaN, 0, -1]) {
		assert.throws(
			() =>
				xmlRows(chunked("<f><item><a>1</a></item></f>", 64), { maxTokenChars }),
			/maxTokenChars must be at least 1/,
			`maxTokenChars: ${maxTokenChars}`,
		);
	}
});

test("malformed XML fails the run rather than truncating it", async () => {
	// One row per feed: the parser dies on the first corruption, so `from` picks which one.
	for (let from = 0; from <= 14; from++) {
		await assert.rejects(
			collect(xmlRows(feed({ rows: 1, from, format: "xml", broken: 1 }))),
		);
	}
});

test("a messy encoding reads the same as a plain one", async () => {
	const schema = parseFields(
		"id,title,description,price:priceIso,img:additionalImage[2],shipping.country:countryCode",
	);
	const of = (opts: object) =>
		collect(xmlRows(feed({ rows: 300, format: "xml", schema, ...opts })));
	sameShape(await of({ messy: 0.6 }), await of({}));
	sameShape(await of({ messy: 0.6, ns: "g" }), await of({ ns: "g" }));
});

test("the result is identical whatever the chunk boundaries are", async () => {
	const text = await new Response(feed({ rows: 30, format: "xml" })).text();
	const whole = await parse(text, undefined, 1 << 20);
	assert.equal(whole.length, 30);
	for (const size of [1, 2, 7, 64, 997]) {
		sameShape(await parse(text, undefined, size), whole, `chunk size ${size}`);
	}
});

test("every token survives being cut in half, at every offset", async () => {
	// A held token is the one thing that can silently run twice, so split at every character.
	const doc =
		`<?xml version="1.0"?><!DOCTYPE f [<!ENTITY e "x">]><f><!--c--><item id="1">` +
		`<a>caf&#233; &amp; bar</a><b><![CDATA[<raw> & co]]></b><c x='>'/><d><e>1</e><e>2</e></d>` +
		`</item></f>`;
	const whole = await parse(doc, undefined, 1 << 20);
	sameShape(whole, [
		{
			"@id": "1",
			a: "café & bar",
			b: "<raw> & co",
			c: { "@x": ">" },
			d: { e: ["1", "2"] },
		},
	]);
	for (let size = 1; size <= doc.length; size++) {
		sameShape(await parse(doc, undefined, size), whole, `chunk size ${size}`);
	}
});

test("encoding: the stated label beats the declaration, which is the thing that lies", async () => {
	const text =
		`<?xml version="1.0" encoding="utf-8"?><rss><channel>` +
		`<item><id>1</id><title>caf\u00e9</title></item>` +
		`<item><id>2</id><title>\u00c6bleskiver</title></item></channel></rss>`;
	const bytes = latin1(text);
	const rows = await collect(
		xmlRows(chunkedBytes(bytes, 5), { encoding: "iso-8859-1" }),
	);
	assert.deepEqual(
		rows.map((r) => r.title),
		["caf\u00e9", "\u00c6bleskiver"],
	);

	const wrong = await collect(xmlRows(chunkedBytes(bytes, 5)));
	assert.deepEqual(
		wrong.map((r) => r.title),
		["caf\ufffd", "\ufffdbleskiver"],
	);
});

test("encoding: an unknown label is refused, not silently utf-8", () => {
	assert.throws(
		() => xmlRows(chunked("<a><b/></a>", 8), { encoding: "utf-9" }),
		RangeError,
	);
});
