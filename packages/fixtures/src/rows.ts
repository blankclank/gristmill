// Deterministic product rows. Same (index, seed) -> same record, always.
// Determinism is what makes byte-range / resume tests meaningful.

export type Product = {
  id: string;
  sku: string;
  title: string;
  description: string;
  brand: string;
  category: string;
  price: string; // deliberately messy: "12,99 zł", "1 299.00", "$12.99"
  currency: string;
  stock: string;
  ean: string;
  url: string;
  image: string;
  updatedAt: string;
};

export const COLUMNS = [
  "id", "sku", "title", "description", "brand", "category",
  "price", "currency", "stock", "ean", "url", "image", "updatedAt",
] as const satisfies readonly (keyof Product)[];

const BRANDS = ["Acme", "Globex", "Initech", "Umbrella", "Soylent", "Hooli", "Vehement", "Massive Dynamic"];
const CATEGORIES = ["tools/hand", "tools/power", "garden", "kitchen", "outdoor/camping", "auto/parts", "office"];
const NOUNS = ["Hammer", "Drill", "Wrench", "Kettle", "Tent", "Ladder", "Chair", "Lamp", "Sander", "Trowel"];
const ADJECTIVES = ["Heavy-Duty", 'Pro "Series"', "Compact, Foldable", "Titanium", "Cordless", "Steel & Oak"];
const CURRENCIES = ["PLN", "EUR", "USD", "GBP"];

// mulberry32 — 32-bit, fast, good enough for fixtures.
function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const pick = <T>(r: () => number, xs: readonly T[]): T => xs[Math.floor(r() * xs.length)]!;

export function product(index: number, seed = 1): Product {
  const r = rng(seed * 0x9e3779b1 + index);
  const brand = pick(r, BRANDS);
  const noun = pick(r, NOUNS);
  const adj = pick(r, ADJECTIVES);
  const currency = pick(r, CURRENCIES);
  const cents = Math.floor(r() * 500_000);
  const major = Math.floor(cents / 100);
  const minor = String(cents % 100).padStart(2, "0");

  // Price formatting varies by currency — the whole point of coerce.ts.
  const price =
    currency === "PLN" ? `${major.toLocaleString("pl-PL")},${minor} zł`
    : currency === "EUR" ? `${major},${minor} €`
    : currency === "GBP" ? `£${major}.${minor}`
    : `$${major}.${minor}`;

  return {
    id: `p-${index}`,
    sku: `${brand.slice(0, 3).toUpperCase()}-${String(index).padStart(9, "0")}`,
    title: `${brand} ${adj} ${noun}`,
    description: `${adj} ${noun} by ${brand}. Fits <most> jobs & lasts. Ref #${index}.`,
    brand,
    category: pick(r, CATEGORIES),
    price,
    currency,
    stock: String(Math.floor(r() * 5000)),
    ean: String(4000000000000 + index),
    url: `https://example.test/p/${index}`,
    image: `https://cdn.example.test/i/${index}.jpg`,
    // Fixed epoch base — no Date.now(), output must stay reproducible.
    updatedAt: new Date(1750000000000 + index * 1000).toISOString(),
  };
}

export function* products(count: number, seed = 1, from = 0): Generator<Product> {
  for (let i = from; i < from + count; i++) yield product(i, seed);
}
