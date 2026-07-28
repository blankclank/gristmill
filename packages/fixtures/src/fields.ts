// The field vocabulary. Every kind is pure over (row context, per-field rng),
// so a field's value never depends on which other fields were selected.

import { exponentOf, symbolOf } from "@gristmill/coerce";

export type Row = Record<string, string>;

/**
 * Derived once per row, before any field is generated. Correlated kinds read
 * from it, which is what makes `currency` agree with `countryCode` and every
 * price render with the right symbol and separators.
 */
export type RowCtx = {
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

type Locale = Omit<RowCtx, "index" | "brand" | "adjective" | "noun" | "symbol" | "decimals">;

/**
 * Country -> how that country writes money. `symbol` and `decimals` are not
 * here: those are facts about the currency, and they come from @gristmill/coerce
 * so the generator and the coercer can't drift apart.
 */
const LOCALES: Locale[] = [
  { country: "PL", country3: "POL", countryName: "Poland", currency: "PLN", symbolAfter: true, decimalSep: ",", groupSep: " ", locale: "pl-PL", language: "pl", vatRate: 0.23 },
  { country: "DE", country3: "DEU", countryName: "Germany", currency: "EUR", symbolAfter: true, decimalSep: ",", groupSep: ".", locale: "de-DE", language: "de", vatRate: 0.19 },
  { country: "FR", country3: "FRA", countryName: "France", currency: "EUR", symbolAfter: true, decimalSep: ",", groupSep: " ", locale: "fr-FR", language: "fr", vatRate: 0.2 },
  { country: "US", country3: "USA", countryName: "United States", currency: "USD", symbolAfter: false, decimalSep: ".", groupSep: ",", locale: "en-US", language: "en", vatRate: 0 },
  { country: "GB", country3: "GBR", countryName: "United Kingdom", currency: "GBP", symbolAfter: false, decimalSep: ".", groupSep: ",", locale: "en-GB", language: "en", vatRate: 0.2 },
  { country: "JP", country3: "JPN", countryName: "Japan", currency: "JPY", symbolAfter: false, decimalSep: ".", groupSep: ",", locale: "ja-JP", language: "ja", vatRate: 0.1 },
];

const BRANDS = ["Acme", "Globex", "Initech", "Umbrella", "Soylent", "Hooli", "Vehement", "Massive Dynamic"];
const CATEGORIES = ["tools/hand", "tools/power", "garden", "kitchen", "outdoor/camping", "auto/parts", "office"];
const NOUNS = ["Hammer", "Drill", "Wrench", "Kettle", "Tent", "Ladder", "Chair", "Lamp", "Sander", "Trowel"];
const ADJECTIVES = ["Heavy-Duty", 'Pro "Series"', "Compact, Foldable", "Titanium", "Cordless", "Steel & Oak"];
const COLORS = ["Black", "Racing Green", "Off-White", "Steel", "Oxblood"];
const SIZES = ["XS", "S", "M", "L", "XL", "One Size"];
const AVAILABILITY = ["in_stock", "out_of_stock", "preorder", "backorder"];
/** The same four states as an affiliate network actually sends them. */
const AVAILABILITY_WORDS = [
  "In Stock", "out of stock", "AVAILABLE", "sold out", "Pre-Order", "back-order",
  "Ikke på lager", "på lager", "auf Lager", "ausverkauft", "dostępny", "en stock",
];
const AVAILABILITY_YES_NO = ["yes", "no", "ja", "nej", "true", "false", "1", "0"];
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

const pick = <T>(r: () => number, xs: readonly T[]): T => xs[Math.floor(r() * xs.length)]!;

export function rowCtx(index: number, seed: number): RowCtx {
  // Seeded by the row alone — the field list must not move the country.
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
type KindDef = { gen: Gen; bad: () => string };

const amount = (rand: () => number) => Math.floor(rand() * 500_000) + 1;

/**
 * Minor units -> a formatted amount. Grouping and decimal separators are the
 * caller's choice, not the row's, because half these kinds exist precisely to
 * emit a shape the row's locale would never produce.
 *
 * `decimals: 0` currencies (JPY) drop the fractional part entirely.
 */
function render(ctx: RowCtx, minor: number, groupSep: string, decimalSep: string): string {
  const whole = Math.floor(minor / (ctx.decimals === 0 ? 1 : 100));
  const grouped = groupSep ? String(whole).replace(/\B(?=(\d{3})+(?!\d))/g, groupSep) : String(whole);
  return ctx.decimals === 0 ? grouped : `${grouped}${decimalSep}${String(minor % 100).padStart(2, "0")}`;
}

/** As this row's country would write it. */
const asLocale = (ctx: RowCtx, minor: number) => render(ctx, minor, ctx.groupSep, ctx.decimalSep);

/**
 * One amount, many renderings. Declared outside KINDS so `priceMessy` can pick
 * among them without KINDS referencing itself mid-definition.
 */
const PRICE = {
  dot: ({ ctx, rand }) => render(ctx, amount(rand), "", "."),
  comma: ({ ctx, rand }) => render(ctx, amount(rand), "", ","),
  /** Fixed continental shape, "1 299,00" — the name, not the row's locale. */
  spaced: ({ ctx, rand }) => render(ctx, amount(rand), " ", ","),
  /** Merchant Center format: value, period decimal, ISO 4217 code. */
  iso: ({ ctx, rand }) => `${render(ctx, amount(rand), "", ".")} ${ctx.currency}`,
  symbolPre: ({ ctx, rand }) => `${ctx.symbol}${asLocale(ctx, amount(rand))}`,
  symbolPost: ({ ctx, rand }) => `${asLocale(ctx, amount(rand))} ${ctx.symbol}`,
  locale: ({ ctx, rand }) => {
    const v = asLocale(ctx, amount(rand));
    return ctx.symbolAfter ? `${v} ${ctx.symbol}` : `${ctx.symbol}${v}`;
  },
  cents: ({ rand }) => String(amount(rand)),
} satisfies Record<string, Gen>;

const PRICE_VARIANTS: Gen[] = Object.values(PRICE);

const text = (gen: Gen): KindDef => ({ gen, bad: () => "" });
const num = (gen: Gen): KindDef => ({ gen, bad: () => "TWO" });
const price = (gen: Gen): KindDef => ({ gen, bad: () => "n/a" });

export const KINDS = {
  // identity
  id: text(({ ctx }) => `p-${ctx.index}`),
  sku: text(({ ctx }) => `${ctx.brand.slice(0, 3).toUpperCase()}-${String(ctx.index).padStart(9, "0")}`),
  ean: { gen: ({ ctx }) => String(4_000_000_000_000 + ctx.index), bad: () => "not-an-ean" },
  gtin: { gen: ({ ctx }) => String(4_000_000_000_000 + ctx.index), bad: () => "123" },
  mpn: text(({ ctx }) => `MPN${ctx.brand.slice(0, 2).toUpperCase()}${ctx.index}`),
  itemGroupId: text(({ ctx }) => `grp-${Math.floor(ctx.index / 4)}`),

  // text — all read the row's product identity, so they describe one product
  title: text(({ ctx }) => `${ctx.brand} ${ctx.adjective} ${ctx.noun}`),
  description: text(({ ctx }) =>
    `${ctx.adjective} ${ctx.noun} by ${ctx.brand}. Fits <most> jobs & lasts. Ref #${ctx.index}.`),
  brand: text(({ ctx }) => ctx.brand),
  category: text(({ rand }) => pick(rand, CATEGORIES)),
  color: text(({ rand }) => pick(rand, COLORS)),
  size: text(({ rand }) => pick(rand, SIZES)),

  // url
  link: { gen: ({ ctx }) => `https://example.test/p/${ctx.index}`, bad: () => "not a url" },
  imageLink: { gen: ({ ctx }) => `https://cdn.example.test/i/${ctx.index}.jpg`, bad: () => "://broken" },
  additionalImage: { gen: ({ ctx, rand }) => `https://cdn.example.test/i/${ctx.index}-${Math.floor(rand() * 9)}.jpg`, bad: () => "://broken" },

  // geo — all read the row context, so they agree with each other
  countryCode: text(({ ctx }) => ctx.country),
  countryCode3: text(({ ctx }) => ctx.country3),
  countryName: text(({ ctx }) => ctx.countryName),
  currency: { gen: ({ ctx }) => ctx.currency, bad: () => "ZZZ" },
  locale: text(({ ctx }) => ctx.locale),
  language: text(({ ctx }) => ctx.language),

  // price — one amount, many renderings of it
  priceDot: price(PRICE.dot),
  priceComma: price(PRICE.comma),
  priceSpaced: price(PRICE.spaced),
  priceIso: price(PRICE.iso),
  priceSymbolPre: price(PRICE.symbolPre),
  priceSymbolPost: price(PRICE.symbolPost),
  /** Symbol placed the way this row's locale places it. */
  priceLocale: price(PRICE.locale),
  priceCents: price(PRICE.cents),
  /** A different format every row. The torture case for coerce.ts. */
  priceMessy: price((a) => PRICE_VARIANTS[Math.floor(a.rand() * PRICE_VARIANTS.length)]!(a)),

  // enum
  availability: { gen: ({ rand }) => pick(rand, AVAILABILITY), bad: () => "maybe" },
  /** yes/no/ja/nej/1/0 — how half the networks express the same field. */
  availabilityYesNo: { gen: ({ rand }) => pick(rand, AVAILABILITY_YES_NO), bad: () => "maybe" },
  /**
   * A different spelling, language and casing every row, plus bare quantities.
   * The torture case for coerceStock, the way priceMessy is for coerceMoney.
   */
  availabilityMessy: {
    gen: ({ rand }) => {
      const r = rand();
      if (r >= 0.2) return pick(rand, AVAILABILITY_WORDS);
      // A quantity, grouped half the time: a merchant with 1 234 units in stock
      // is the case a coercer reading bare digits only gets wrong.
      const qty = String(Math.floor(rand() * 5000));
      return r < 0.1 ? qty : qty.replace(/\B(?=(\d{3})+(?!\d))/g, " ");
    },
    bad: () => "maybe",
  },
  condition: { gen: ({ rand }) => pick(rand, CONDITIONS), bad: () => "mint" },
  gender: { gen: ({ rand }) => pick(rand, GENDERS), bad: () => "yes" },
  ageGroup: { gen: ({ rand }) => pick(rand, AGE_GROUPS), bad: () => "old" },

  // numeric
  stock: num(({ rand }) => String(Math.floor(rand() * 5000))),
  weightKg: num(({ ctx, rand }) => (Math.floor(rand() * 5000) / 100).toFixed(2).replace(".", ctx.decimalSep)),
  vatRate: num(({ ctx }) => ctx.vatRate.toFixed(2)),

  // time — fixed epoch base, never Date.now(): output must stay reproducible
  updatedAt: { gen: ({ ctx }) => new Date(1_750_000_000_000 + ctx.index * 1000).toISOString(), bad: () => "not-a-date" },
  updatedAtEpoch: { gen: ({ ctx }) => String(1_750_000_000 + ctx.index), bad: () => "yesterday" },
  availabilityDate: { gen: ({ ctx }) => new Date(1_750_000_000_000 + ctx.index * 86_400_000).toISOString(), bad: () => "soon" },
  /** Merchant Center window: "start / end", offset zones, no seconds. */
  availabilityDateRange: {
    gen: ({ ctx }) => {
      // "2025-06-15T15:06" — minutes, no seconds, then a compact offset.
      const at = (d: number) => `${new Date(1_750_000_000_000 + d).toISOString().slice(0, 16)}+0100`;
      return `${at(ctx.index * 86_400_000)} / ${at((ctx.index + 7) * 86_400_000)}`;
    },
    bad: () => "soon / later",
  },
} satisfies Record<string, KindDef>;

export type Kind = Extract<keyof typeof KINDS, string>;
export const KIND_NAMES = Object.keys(KINDS) as Kind[];
export const isKind = (s: string): s is Kind => Object.hasOwn(KINDS, s);
