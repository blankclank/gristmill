import { DatabaseSync } from "node:sqlite";
import type { z } from "zod";
import type { productSchema } from "./product.ts";

type Product = z.output<typeof productSchema>;

/**
 * The SQLite sink. No port and no package: `sink(batch, ctx)` is already the
 * seam. `node:sqlite` ships with the runtime, so there is nothing to abstract.
 */
export type Store = Disposable & {
  /** One transaction. Returns rows that were inserted or actually changed. */
  upsert(batch: Product[]): number;
  count(): number;
  close(): void;
};

/**
 * Change detection, not integrity: a collision costs one missed update, not a
 * corrupt row, and a digest per row of 40 GB costs more than this does. 53 bits
 * of cyrb53.
 *
 * ponytail: if a missed update is ever unacceptable, this becomes
 * `createHash("sha256")` and the import gets slower — the knob is right here.
 */
function rowHash(s: string): string {
  let h1 = 0xdeadbeef;
  let h2 = 0x41c6ce57;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    h1 = Math.imul(h1 ^ c, 2654435761);
    h2 = Math.imul(h2 ^ c, 1597334677);
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909);
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909);
  return String(4294967296 * (2097151 & h2) + (h1 >>> 0));
}

export function openStore(path: string): Store {
  const db = new DatabaseSync(path);

  // The standard bulk-load pair. FULL buys durability against power loss, which
  // a re-runnable import does not need.
  db.exec("PRAGMA journal_mode = WAL");
  db.exec("PRAGMA synchronous = NORMAL");

  db.exec(`
    CREATE TABLE IF NOT EXISTS products (
      id           TEXT PRIMARY KEY,
      title        TEXT    NOT NULL,
      price_minor  INTEGER NOT NULL,
      currency     TEXT    NOT NULL,
      stock        INTEGER NOT NULL,
      availability TEXT    NOT NULL,
      updated_at   INTEGER NOT NULL,
      images       TEXT    NOT NULL,
      hash         TEXT    NOT NULL
    )
  `);

  /**
   * Idempotency is the WHERE clause: an unchanged row fails the predicate, so
   * SQLite writes nothing and `changes` skips it. In application code this would
   * be a SELECT per row.
   */
  const upsertOne = db.prepare(`
    INSERT INTO products (id, title, price_minor, currency, stock, availability, updated_at, images, hash)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
      title = excluded.title, price_minor = excluded.price_minor, currency = excluded.currency,
      stock = excluded.stock, availability = excluded.availability, updated_at = excluded.updated_at,
      images = excluded.images, hash = excluded.hash
    WHERE products.hash <> excluded.hash
  `);

  const counter = db.prepare("SELECT count(*) AS n FROM products");

  // Prepared once. `node:sqlite` has no `transaction()` helper, and re-parsing
  // BEGIN/COMMIT once per batch is the cost this avoids.
  const begin = db.prepare("BEGIN");
  const commit = db.prepare("COMMIT");
  const rollback = db.prepare("ROLLBACK");

  const upsert = (batch: Product[]): number => {
    begin.run();
    try {
      let changed = 0;
      for (const p of batch) {
        const images = JSON.stringify(p.images);
        // Exactly the written columns, in write order, so "hash matches" and "row
        // unchanged" cannot drift. NUL-separated: a space can appear inside a title
        // and shift the field boundaries into a different row's hash.
        const hash = rowHash(
          `${p.title}\0${p.priceMinor}\0${p.currency}\0${p.stock}\0` +
            `${p.availability}\0${p.updatedAt}\0${images}`,
        );
        changed += Number(
          upsertOne.run(
            p.id, p.title, p.priceMinor, p.currency, p.stock, p.availability, p.updatedAt, images, hash,
          ).changes,
        );
      }
      commit.run();
      return changed;
    } catch (e) {
      // SQLite rolls back on its own for some failures, and then ROLLBACK throws
      // over the top of the real error.
      try {
        rollback.run();
      } catch {}
      throw e;
    }
  };

  const close = () => db.close();
  return {
    upsert,
    count: () => Number((counter.get() as { n: number }).n),
    close,
    // So `using store = openStore(path)` closes it when an import throws.
    [Symbol.dispose]: close,
  };
}
