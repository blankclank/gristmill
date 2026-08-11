import assert from "node:assert/strict";
import { test } from "vitest";
import { feed, PRESETS, parseFields } from "../fixtures/index.ts";
import { type JsonOptions, jsonRows } from "./json.ts";
import { chunked, chunkedBytes, collect, latin1 } from "./testing.ts";

const parse = (text: string, size = 4096, opts?: JsonOptions) =>
	collect(jsonRows(chunked(text, size), opts));

/** The fixture generator wraps its rows in `{"items":[…]}`. */
const items: JsonOptions = { path: "items" };

test("parses a wrapped array, nesting and repeated fields intact", async () => {
	const rows = await collect(
		jsonRows(feed({ rows: 200, format: "json" }), items),
	);
	assert.equal(rows.length, 200);
	assert.equal(rows[0]!.id, "p-0");
	assert.equal(rows[199]!.id, "p-199");

	const gmc = await collect(
		jsonRows(
			feed({ rows: 3, format: "json", schema: parseFields(PRESETS.gmc) }),
			items,
		),
	);
	const shipping = gmc[0]!.shipping as Record<string, unknown>;
	assert.equal(typeof shipping.country, "string");
	assert.ok(Array.isArray(gmc[0]!.additional_image_link));
});

test("a bare top-level array needs no path", async () => {
	assert.deepEqual(await parse('[{"id":"a"},{"id":"b"}]', 4), [
		{ id: "a" },
		{ id: "b" },
	]);
});

test("an object document without a path fails loudly, never zero rows", async () => {
	// The guess this refuses to make: `errors` is the first array, and it imports nothing silently.
	await assert.rejects(
		() => parse('{"errors":[],"products":[{"id":"a"}]}', 4),
		/name the array of rows/,
	);
	assert.deepEqual(
		await parse('{"errors":[],"products":[{"id":"a"}]}', 4, {
			path: "products",
		}),
		[{ id: "a" }],
	);
});

test("path matches a root key, not a decoy inside a string or one nested deeper", async () => {
	const decoy = '{"errors":[{"id":"nope"}],"products":[{"id":"a"}]}';
	assert.deepEqual(await parse(decoy, 5, { path: "products" }), [{ id: "a" }]);

	const quoted =
		'{"note":"beware \\"products\\":[{\\"id\\":\\"fake\\"}]","products":[{"id":"real"}]}';
	assert.deepEqual(await parse(quoted, 3, { path: "products" }), [
		{ id: "real" },
	]);

	const nested = '{"data":{"products":[{"id":"deep"}]}}';
	await assert.rejects(
		() => parse(nested, 6, { path: "products" }),
		/no array at `products`/,
	);
	await assert.rejects(
		() => parse(nested, 6, { path: "data" }),
		/no array at `data`/,
	);
});

test("escaped braces, brackets, quotes and backslashes stay inside their string", async () => {
	const doc = '[{"a":"}]\\"","b":"trailing\\\\"},{"c":"[{,"}]';
	assert.deepEqual(await parse(doc, 1), [
		{ a: '}]"', b: "trailing\\" },
		{ c: "[{," },
	]);
});

test("an unparseable element is reported and the rest of the catalogue survives", async () => {
	let skipped = 0;
	const rows = await collect(
		jsonRows(feed({ rows: 500, format: "json", malformed: 0.05 }), {
			...items,
			onSkip: () => skipped++,
		}),
	);
	assert.ok(skipped > 0, "a malformed feed skipped nothing");
	assert.equal(rows.length + skipped, 500);
});

// The other half of the rule: nesting that never closes has nothing to resync to.
test("a structurally broken element fails the run instead of skipping", async () => {
	await assert.rejects(
		() =>
			collect(
				jsonRows(feed({ rows: 500, format: "json", broken: 0.02 }), items),
			),
		/unexpected end of input|no element boundary/,
	);
});

// Whitespace inside a pretty-printed element must not look like a boundary.
test("a messy encoding reads the same as a plain one", async () => {
	let skipped = 0;
	const opts = { ...items, onSkip: () => skipped++ };
	const messy = await collect(
		jsonRows(feed({ rows: 500, format: "json", messy: 0.5 }), opts),
	);
	const plain = await collect(
		jsonRows(feed({ rows: 500, format: "json" }), opts),
	);
	assert.equal(skipped, 0);
	assert.deepEqual(messy, plain);
});

test("a scalar, a null and a nested array are not rows", async () => {
	let skipped = 0;
	const rows = await parse('[1,null,"x",{"id":"a"},[2]]', 4, {
		onSkip: () => skipped++,
	});
	assert.deepEqual(rows, [{ id: "a" }]);
	assert.equal(skipped, 4);
});

test("a truncated download fails the run, it does not end it quietly", async () => {
	await assert.rejects(
		() => parse('[{"id":"a"},{"id":"b"', 4),
		/unexpected end of input/,
	);
	await assert.rejects(
		() => parse('{"items":[{"id":"a"},', 4, items),
		/unexpected end of input/,
	);
	await assert.rejects(() => parse("", 4, items), /no array at `items`/);
});

test("an element with no boundary cannot buffer the rest of the file", async () => {
	await assert.rejects(
		() => parse(`[{"a":"${"x".repeat(5000)}"}]`, 512, { maxRowChars: 1000 }),
		/no element boundary/,
	);
});

test("empty arrays, generous whitespace and junk after the array", async () => {
	assert.deepEqual(await parse('{"items":[]}', 3, items), []);
	assert.deepEqual(await parse('{ "items" : [ { "id" : "a" } ] }', 2, items), [
		{ id: "a" },
	]);
	assert.deepEqual(await parse('{"items":[{"id":"a"}],"total":1}', 6, items), [
		{ id: "a" },
	]);
});

test("__proto__ in a feed does not reach the prototype", async () => {
	const rows = await parse('[{"__proto__":{"pwned":1},"id":"a"}]', 4);
	assert.equal(Object.getPrototypeOf(rows[0]!), Object.prototype);
	assert.equal(({} as Record<string, unknown>).pwned, undefined);
});

test("the result is identical whatever the chunk boundaries are", async () => {
	const text = await new Response(feed({ rows: 40, format: "json" })).text();
	const whole = await parse(text, 1 << 20, items);
	assert.equal(whole.length, 40);
	for (const size of [1, 2, 3, 7, 13, 64, 997]) {
		assert.deepEqual(
			await parse(text, size, items),
			whole,
			`chunk size ${size}`,
		);
	}
});

test("encoding: a latin-1 feed decodes, and the default would have corrupted it", async () => {
	const bytes = latin1('[{"title":"café"}]');
	const rows = await collect(
		jsonRows(chunkedBytes(bytes, 3), { encoding: "iso-8859-1" }),
	);
	assert.deepEqual(rows, [{ title: "café" }]);

	const wrong = await collect(jsonRows(chunkedBytes(bytes, 3)));
	assert.deepEqual(wrong, [{ title: "caf�" }]);
});

test("encoding: an unknown label is refused, not silently utf-8", () => {
	assert.throws(
		() => jsonRows(chunked("[]", 8), { encoding: "utf-9" }),
		RangeError,
	);
});

test("metadata larger than maxRowChars no longer fails a well-formed document", async () => {
	const doc = `{"schema":"${"x".repeat(2_000_000)}","items":[{"id":"1"},{"id":"2"}]}`;
	assert.deepEqual(await parse(doc, 65536, items), [{ id: "1" }, { id: "2" }]);
	assert.deepEqual(await parse(doc, 65536, { ...items, maxRowChars: 4096 }), [
		{ id: "1" },
		{ id: "2" },
	]);
});

test("a dropped string ends where its escapes say, at every chunk boundary", async () => {
	// A quote closes on an even run of backslashes, and the run can be cut in half.
	const tails = [
		'a\\"b',
		"a\\\\",
		"a\\\\\\\\",
		'\\\\\\"',
		"\\u0022x",
		"\\\\",
		"\\\\\\\\\\\\",
	];
	for (const tail of tails) {
		const meta = "x".repeat(40) + tail;
		const doc = `{"m":"${meta}","items":[{"id":"1"},{"id":"2"}]}`;
		assert.equal(
			(JSON.parse(doc) as { items: unknown[] }).items.length,
			2,
			`fixture ${tail}`,
		);
		for (const size of [1, 2, 3, 5, 8, 13, 4096]) {
			assert.deepEqual(
				await parse(doc, size, items),
				[{ id: "1" }, { id: "2" }],
				`tail ${JSON.stringify(tail)} at chunk ${size}`,
			);
		}
	}
});

test("a key is still matched when the string that precedes it was dropped", async () => {
	const doc = `{"junk":"${"y".repeat(50_000)}","items":[{"id":"1"}]}`;
	assert.deepEqual(await parse(doc, 512, { ...items, maxRowChars: 1024 }), [
		{ id: "1" },
	]);
	// The sought key straddling a chunk edge is held, not dropped.
	assert.deepEqual(await parse(`{"items":[{"id":"1"}]}`, 4, items), [
		{ id: "1" },
	]);
});

test("a document that ends inside dropped metadata still fails", async () => {
	await assert.rejects(
		() => parse(`{"m":"${"x".repeat(5000)}`, 256, items),
		/no array at `items`/,
	);
});

test("a maxRowChars that would disable the bound is refused, not honoured", () => {
	for (const maxRowChars of [NaN, 0, -1]) {
		assert.throws(
			() => jsonRows(chunked('[{"id":"1"}]', 64), { maxRowChars }),
			/maxRowChars must be at least 1/,
			`maxRowChars: ${maxRowChars}`,
		);
	}
});
