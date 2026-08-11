// Every kind is pure over (row context, per-field rng).

import { exponentOf, symbolOf } from "../coerce/index.ts";

export type Row = Record<string, string>;

/** Derived once per row, so `currency` agrees with `countryCode`. Internal to the generator. */
type RowCtx = {
	index: number;
	/** Product identity, shared so brand, sku, title and description agree. */
	brand: string;
	adjective: string;
	noun: string;
	country: string;
	country3: string;
	countryName: string;
	currency: string;
	symbol: string;
	symbolAfter: boolean;
	decimalSep: string;
	groupSep: string;
	/** JPY is 0. That is where "just divide by 100" coercion dies. */
	decimals: number;
	locale: string;
	language: string;
	vatRate: number;
};

type Locale = Omit<
	RowCtx,
	"index" | "brand" | "adjective" | "noun" | "symbol" | "decimals"
>;

/** `symbol` and `decimals` come from the coerce surface, so the two can't drift. */
const LOCALES: Locale[] = [
	{
		country: "PL",
		country3: "POL",
		countryName: "Poland",
		currency: "PLN",
		symbolAfter: true,
		decimalSep: ",",
		groupSep: " ",
		locale: "pl-PL",
		language: "pl",
		vatRate: 0.23,
	},
	{
		country: "DE",
		country3: "DEU",
		countryName: "Germany",
		currency: "EUR",
		symbolAfter: true,
		decimalSep: ",",
		groupSep: ".",
		locale: "de-DE",
		language: "de",
		vatRate: 0.19,
	},
	{
		country: "FR",
		country3: "FRA",
		countryName: "France",
		currency: "EUR",
		symbolAfter: true,
		decimalSep: ",",
		groupSep: " ",
		locale: "fr-FR",
		language: "fr",
		vatRate: 0.2,
	},
	{
		country: "US",
		country3: "USA",
		countryName: "United States",
		currency: "USD",
		symbolAfter: false,
		decimalSep: ".",
		groupSep: ",",
		locale: "en-US",
		language: "en",
		vatRate: 0,
	},
	{
		country: "GB",
		country3: "GBR",
		countryName: "United Kingdom",
		currency: "GBP",
		symbolAfter: false,
		decimalSep: ".",
		groupSep: ",",
		locale: "en-GB",
		language: "en",
		vatRate: 0.2,
	},
	{
		country: "JP",
		country3: "JPN",
		countryName: "Japan",
		currency: "JPY",
		symbolAfter: false,
		decimalSep: ".",
		groupSep: ",",
		locale: "ja-JP",
		language: "ja",
		vatRate: 0.1,
	},
];

const BRANDS = [
	"Acme",
	"Globex",
	"Initech",
	"Umbrella",
	"Soylent",
	"Hooli",
	"Vehement",
	"Massive Dynamic",
];
const CATEGORIES = [
	"tools/hand",
	"tools/power",
	"garden",
	"kitchen",
	"outdoor/camping",
	"auto/parts",
	"office",
];
const NOUNS = [
	"Hammer",
	"Drill",
	"Wrench",
	"Kettle",
	"Tent",
	"Ladder",
	"Chair",
	"Lamp",
	"Sander",
	"Trowel",
];
const ADJECTIVES = [
	"Heavy-Duty",
	'Pro "Series"',
	"Compact, Foldable",
	"Titanium",
	"Cordless",
	"Steel & Oak",
];
const COLORS = ["Black", "Racing Green", "Off-White", "Steel", "Oxblood"];
const SIZES = ["XS", "S", "M", "L", "XL", "One Size"];
const MATERIALS = [
	"Cotton",
	"Stainless Steel",
	"Oak",
	"Recycled PET",
	"Leather",
];
const PATTERNS = ["Solid", "Striped", "Herringbone", "Camo", "Polka Dot"];
const SIZE_SYSTEMS = ["EU", "UK", "US", "DE", "JP"];
const SIZE_TYPES = ["regular", "petite", "maternity", "big", "tall", "plus"];
const AVAILABILITY = ["in_stock", "out_of_stock", "preorder", "backorder"];
const AVAILABILITY_WORDS = [
	"In Stock",
	"out of stock",
	"AVAILABLE",
	"sold out",
	"Pre-Order",
	"back-order",
	"Ikke på lager",
	"på lager",
	"auf Lager",
	"ausverkauft",
	"dostępny",
	"en stock",
];
const AVAILABILITY_YES_NO = [
	"yes",
	"no",
	"ja",
	"nej",
	"true",
	"false",
	"1",
	"0",
];
/** None of these survive `coerceStock`'s noise strip into a known word. */
const UNKNOWN_STOCK = ["maybe", "", "???", "ask us", "n/a"];
const CONDITIONS = ["new", "refurbished", "used"];
const GENDERS = ["male", "female", "unisex"];
const AGE_GROUPS = ["newborn", "infant", "toddler", "kids", "adult"];

// mulberry32 — 32-bit, fast, good enough for fixtures.
export function rng(seed: number): () => number {
	let a = seed >>> 0;
	return () => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

export function saltOf(name: string): number {
	let h = 0x811c9dc5;
	for (let i = 0; i < name.length; i++) {
		h ^= name.charCodeAt(i);
		h = Math.imul(h, 0x01000193);
	}
	return h >>> 0;
}

export const pick = <T>(r: () => number, xs: readonly T[]): T =>
	xs[Math.floor(r() * xs.length)]!;

export function rowCtx(index: number, seed: number): RowCtx {
	const r = rng(Math.imul(seed, 0x9e3779b1) ^ index);
	const locale = pick(r, LOCALES);
	return {
		index,
		brand: pick(r, BRANDS),
		adjective: pick(r, ADJECTIVES),
		noun: pick(r, NOUNS),
		...locale,
		symbol: symbolOf(locale.currency) ?? locale.currency,
		decimals: exponentOf(locale.currency),
	};
}

type Gen = (a: { ctx: RowCtx; rand: () => number }) => string;
type KindDef = { gen: Gen; bad: Gen };

const amount = (rand: () => number) => Math.floor(rand() * 500_000) + 1;

/** An empty separator leaves the digits alone. */
const group = (digits: string, sep: string) =>
	sep ? digits.replace(/\B(?=(\d{3})+(?!\d))/g, sep) : digits;

/** Separators are the caller's choice, not the row's. JPY drops the fractional part entirely. */
function render(
	ctx: RowCtx,
	minor: number,
	groupSep: string,
	decimalSep: string,
): string {
	const div = 10 ** ctx.decimals;
	const grouped = group(String(Math.floor(minor / div)), groupSep);
	return ctx.decimals === 0
		? grouped
		: `${grouped}${decimalSep}${String(minor % div).padStart(ctx.decimals, "0")}`;
}

const asLocale = (ctx: RowCtx, minor: number) =>
	render(ctx, minor, ctx.groupSep, ctx.decimalSep);

/** Outside KINDS so `priceMessy` can pick among them without a self-reference. */
const PRICE = {
	dot: ({ ctx, rand }) => render(ctx, amount(rand), "", "."),
	comma: ({ ctx, rand }) => render(ctx, amount(rand), "", ","),
	spaced: ({ ctx, rand }) => render(ctx, amount(rand), " ", ","),
	iso: ({ ctx, rand }) =>
		`${render(ctx, amount(rand), "", ".")} ${ctx.currency}`,
	symbolPre: ({ ctx, rand }) => `${ctx.symbol}${asLocale(ctx, amount(rand))}`,
	symbolPost: ({ ctx, rand }) => `${asLocale(ctx, amount(rand))} ${ctx.symbol}`,
	locale: ({ ctx, rand }) => {
		const v = asLocale(ctx, amount(rand));
		return ctx.symbolAfter ? `${v} ${ctx.symbol}` : `${ctx.symbol}${v}`;
	},
	cents: ({ rand }) => String(amount(rand)),
} satisfies Record<string, Gen>;

const PRICE_VARIANTS: Gen[] = Object.values(PRICE);

const oneOf =
	(xs: readonly string[]): Gen =>
	({ rand }) =>
		pick(rand, xs);

/** A defective value must coerce to nothing: `text` keeps only "" because "N/A" passes a length check. */
const text = (gen: Gen): KindDef => ({ gen, bad: () => "" });
const num = (gen: Gen): KindDef => ({
	gen,
	bad: oneOf(["TWO", "", "12,5,6", "1e999", "--3", "3px", "1.5"]),
});
const price = (gen: Gen): KindDef => ({
	gen,
	bad: oneOf(["n/a", "", "free", "-", "$", "POA", "on request"]),
});
const url = (gen: Gen): KindDef => ({
	gen,
	bad: oneOf(["not a url", "://broken", "http://", "/relative/only", ""]),
});
const date = (gen: Gen): KindDef => ({
	gen,
	bad: oneOf([
		"not-a-date",
		"",
		"0000-00-00",
		"31/02/2025",
		"2025-13-45",
		"soon",
	]),
});

/**
 * A GS1-13 with the check digit it is supposed to carry. Sequential without one, an importer
 * that validates the checksum — which is the point of carrying one — rejects nine rows in ten.
 */
function gtin13(index: number): string {
	const body = String(400_000_000_000 + index).slice(0, 12);
	const sum = [...body].reduce(
		(total, d, i) => total + Number(d) * (i % 2 === 0 ? 1 : 3),
		0,
	);
	return body + ((10 - (sum % 10)) % 10);
}

export const KINDS = {
	id: text(({ ctx }) => `p-${ctx.index}`),
	sku: text(
		({ ctx }) =>
			`${ctx.brand.slice(0, 3).toUpperCase()}-${String(ctx.index).padStart(9, "0")}`,
	),
	ean: {
		gen: ({ ctx }) => gtin13(ctx.index),
		bad: oneOf(["not-an-ean", "", "4000000000000X", "40000000000"]),
	},
	gtin: {
		gen: ({ ctx }) => gtin13(ctx.index),
		// A wrong check digit belongs here, not in `gen`: it is exactly the defect a GTIN
		// validator exists to catch, and a `gen` that emitted one would fail every clean row.
		bad: oneOf(["123", "", "not-a-gtin", "4000000000000X", "4000000000001"]),
	},
	mpn: text(
		({ ctx }) => `MPN${ctx.brand.slice(0, 2).toUpperCase()}${ctx.index}`,
	),
	itemGroupId: text(({ ctx }) => `grp-${Math.floor(ctx.index / 4)}`),

	title: text(({ ctx }) => `${ctx.brand} ${ctx.adjective} ${ctx.noun}`),
	description: text(
		({ ctx }) =>
			`${ctx.adjective} ${ctx.noun} by ${ctx.brand}. Fits <most> jobs & lasts. Ref #${ctx.index}.`,
	),
	brand: text(({ ctx }) => ctx.brand),
	category: text(({ rand }) => pick(rand, CATEGORIES)),
	color: text(({ rand }) => pick(rand, COLORS)),
	size: text(({ rand }) => pick(rand, SIZES)),
	material: text(({ rand }) => pick(rand, MATERIALS)),
	pattern: text(({ rand }) => pick(rand, PATTERNS)),
	sizeSystem: text(({ rand }) => pick(rand, SIZE_SYSTEMS)),
	sizeType: text(({ rand }) => pick(rand, SIZE_TYPES)),

	link: url(({ ctx }) => `https://example.test/p/${ctx.index}`),
	imageLink: url(({ ctx }) => `https://cdn.example.test/i/${ctx.index}.jpg`),
	additionalImage: url(
		({ ctx, rand }) =>
			`https://cdn.example.test/i/${ctx.index}-${Math.floor(rand() * 9)}.jpg`,
	),

	countryCode: text(({ ctx }) => ctx.country),
	countryCode3: text(({ ctx }) => ctx.country3),
	countryName: text(({ ctx }) => ctx.countryName),
	currency: {
		gen: ({ ctx }) => ctx.currency,
		bad: oneOf(["ZZZ", "", "EURO", "zl", "$"]),
	},
	locale: text(({ ctx }) => ctx.locale),
	language: text(({ ctx }) => ctx.language),

	priceDot: price(PRICE.dot),
	priceComma: price(PRICE.comma),
	priceSpaced: price(PRICE.spaced),
	priceIso: price(PRICE.iso),
	priceSymbolPre: price(PRICE.symbolPre),
	priceSymbolPost: price(PRICE.symbolPost),
	priceLocale: price(PRICE.locale),
	priceCents: price(PRICE.cents),
	/** A different format every row. The torture case for coerce.ts. */
	priceMessy: price((a) => pick(a.rand, PRICE_VARIANTS)(a)),

	availability: {
		gen: ({ rand }) => pick(rand, AVAILABILITY),
		bad: oneOf(UNKNOWN_STOCK),
	},
	availabilityYesNo: {
		gen: ({ rand }) => pick(rand, AVAILABILITY_YES_NO),
		bad: oneOf(UNKNOWN_STOCK),
	},
	/** A different spelling, language and casing every row, plus bare quantities. */
	availabilityMessy: {
		gen: ({ rand }) => {
			const r = rand();
			if (r >= 0.2) return pick(rand, AVAILABILITY_WORDS);
			const qty = String(Math.floor(rand() * 5000));
			return group(qty, r < 0.1 ? "" : " ");
		},
		bad: oneOf(UNKNOWN_STOCK),
	},
	condition: {
		gen: ({ rand }) => pick(rand, CONDITIONS),
		bad: oneOf(["mint", "", "brand-new-ish", "???"]),
	},
	gender: {
		gen: ({ rand }) => pick(rand, GENDERS),
		bad: oneOf(["yes", "", "n/a", "???"]),
	},
	ageGroup: {
		gen: ({ rand }) => pick(rand, AGE_GROUPS),
		bad: oneOf(["old", "", "grown-up", "???"]),
	},

	stock: num(({ rand }) => String(Math.floor(rand() * 5000))),
	weightKg: num(({ ctx, rand }) =>
		(Math.floor(rand() * 5000) / 100).toFixed(2).replace(".", ctx.decimalSep),
	),
	vatRate: num(({ ctx }) => ctx.vatRate.toFixed(2)),

	// Fixed epoch base, never Date.now(): output must stay reproducible.
	updatedAt: date(({ ctx }) =>
		new Date(1_750_000_000_000 + ctx.index * 1000).toISOString(),
	),
	updatedAtEpoch: {
		gen: ({ ctx }) => String(1_750_000_000 + ctx.index),
		bad: oneOf(["yesterday", "", "0", "17500000000000000"]),
	},
	availabilityDate: date(({ ctx }) =>
		new Date(1_750_000_000_000 + ctx.index * 86_400_000).toISOString(),
	),
	/** Merchant Center window: "2025-06-15T15:06+0100 / ...", no seconds. */
	availabilityDateRange: {
		gen: ({ ctx }) => {
			const at = (d: number) =>
				`${new Date(1_750_000_000_000 + d).toISOString().slice(0, 16)}+0100`;
			return `${at(ctx.index * 86_400_000)} / ${at((ctx.index + 7) * 86_400_000)}`;
		},
		bad: oneOf(["soon / later", "", "always", "0000-00-00 / 0000-00-00"]),
	},
} satisfies Record<string, KindDef>;

export type Kind = Extract<keyof typeof KINDS, string>;
export const KIND_NAMES = Object.keys(KINDS) as Kind[];
export const isKind = (s: string): s is Kind => Object.hasOwn(KINDS, s);
