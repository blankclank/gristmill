import { expect, test } from "bun:test";
import { openStore } from "./store.ts";

const product = (id: string, over: Record<string, unknown> = {}) => ({
  id,
  title: "Kasserolle",
  priceMinor: 44995,
  currency: "DKK",
  stock: 3,
  availability: "in_stock" as const,
  updatedAt: 1_700_000_000_000,
  images: ["https://example.test/a.jpg"],
  ...over,
});

test("upsert inserts once, then writes only what changed", () => {
  const store = openStore(":memory:");

  expect(store.upsert([product("a"), product("b")])).toBe(2);
  expect(store.count()).toBe(2);

  // The claim the whole hash column exists for.
  expect(store.upsert([product("a"), product("b")])).toBe(0);

  expect(store.upsert([product("a", { stock: 4 }), product("b")])).toBe(1);
  expect(store.count()).toBe(2);

  // An array is one column, so a changed image has to move the hash too —
  // JSON.stringify is what makes that true, and a `.join()` would not.
  expect(store.upsert([product("a", { stock: 4, images: ["https://example.test/z.jpg"] })])).toBe(1);

  store.close();
});
