import { test } from "node:test";
import assert from "node:assert/strict";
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

  assert.equal(store.upsert([product("a"), product("b")]), 2);
  assert.equal(store.count(), 2);

  // The claim the whole hash column exists for.
  assert.equal(store.upsert([product("a"), product("b")]), 0);

  assert.equal(store.upsert([product("a", { stock: 4 }), product("b")]), 1);
  assert.equal(store.count(), 2);

  // An array is one column, so a changed image has to move the hash too —
  // JSON.stringify is what makes that true, and a `.join()` would not.
  assert.equal(store.upsert([product("a", { stock: 4, images: ["https://example.test/z.jpg"] })]), 1);

  store.close();
});
