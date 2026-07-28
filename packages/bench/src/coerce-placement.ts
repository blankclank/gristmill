#!/usr/bin/env bun
// Where does coercion belong — a `normalize` stage, or the schema?
//
// A 2x2, because coercing in a transform also drags the domain rules in with it,
// and comparing inline `if`s against z.int() measures the validator instead:
//
//                        Zod rules           hand-written rules
//   coerce in a stage    A                   D
//   coerce in the schema C  (.pipe)          B  (rules inline)
//
// Same rows in, same Product out, same accept count. Findings in DESIGN.md.
//
//   bun run bench:coerce

import * as z from "zod";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import { coerceInt, coerceMoney } from "@gristmill/coerce";
import { makeRow, parseFields, type Row } from "@gristmill/fixtures";

const ROWS = 200_000;
const REPEATS = 5;

const fieldSchema = parseFields("id,title,price:priceLocale,currency,stock");
const raw: Row[] = [];
for (let i = 0; i < ROWS; i++) {
  // Same 1-in-1000 invalid ratio as the example. A transform that never takes
  // its failure branch is not being measured on the branch that matters.
  raw.push(makeRow(fieldSchema, i, 1, i % 1000 === 0));
}

// ------------------------------------------------- A: normalize, then assert

/** What examples/basic ships. Unparseable -> undefined, the schema rejects it. */
const normalize = (row: Row) => ({
  id: row.id,
  title: row.title,
  priceMinor: coerceMoney(row.price, { currency: row.currency })?.minor,
  currency: row.currency,
  stock: coerceInt(row.stock),
});

const assertOnly = z.object({
  id: z.string().min(1),
  title: z.string().min(1),
  priceMinor: z.int().positive(),
  currency: z.string().length(3, "not an ISO 4217 code"),
  stock: z.int().nonnegative(),
});

// ------------------------------------------------- B: schema does both, rules inlined

/**
 * Price needs the row's currency for its exponent, so it can't be a field-level
 * transform — cross-field coercion forces a top-level one, and the rules come
 * with it.
 */
const transforming = z
  .object({
    id: z.string().min(1),
    title: z.string().min(1),
    price: z.string(),
    currency: z.string().length(3, "not an ISO 4217 code"),
    stock: z.string(),
  })
  .transform((row, ctx) => {
    const priceMinor = coerceMoney(row.price, { currency: row.currency })?.minor;
    if (priceMinor === undefined || !Number.isInteger(priceMinor) || priceMinor <= 0) {
      ctx.addIssue({ code: "custom", path: ["priceMinor"], message: "unparseable price" });
      return z.NEVER;
    }
    const stock = coerceInt(row.stock);
    if (stock === undefined || stock < 0) {
      ctx.addIssue({ code: "custom", path: ["stock"], message: "not an integer" });
      return z.NEVER;
    }
    return { id: row.id, title: row.title, priceMinor, currency: row.currency, stock };
  });

// ------------------------------------------------- C: schema does both, one rulebook

/** B without the duplication: `.pipe` into A's schema, so only placement moved. */
const piped = z
  .object({
    id: z.string(),
    title: z.string(),
    price: z.string(),
    currency: z.string(),
    stock: z.string(),
  })
  .transform(normalize)
  .pipe(assertOnly);

// ------------------------------------------------- D: stage placement, hand-written rules

/** A's placement with B's validator, stated once rather than per feed. */
type Product = { id: string; title: string; priceMinor: number; currency: string; stock: number };
const handWritten: StandardSchemaV1<unknown, Product> = {
  "~standard": {
    version: 1,
    vendor: "gristmill",
    validate(value) {
      const row = value as Partial<Product>;
      const issues: { message: string; path: [string] }[] = [];
      if (!row.id) issues.push({ message: "required", path: ["id"] });
      if (!row.title) issues.push({ message: "required", path: ["title"] });
      if (typeof row.priceMinor !== "number" || !Number.isInteger(row.priceMinor)) {
        issues.push({ message: "unparseable price", path: ["priceMinor"] });
      } else if (row.priceMinor <= 0) {
        issues.push({ message: "must be positive", path: ["priceMinor"] });
      }
      if (!row.currency || row.currency.length !== 3) {
        issues.push({ message: "not an ISO 4217 code", path: ["currency"] });
      }
      if (!Number.isInteger(row.stock)) issues.push({ message: "not an integer", path: ["stock"] });
      else if ((row.stock as number) < 0) issues.push({ message: "negative", path: ["stock"] });
      return issues.length ? { issues } : { value: row as Product };
    },
  },
};

// ---------------------------------------------------------------- run

/** Batched, because that is how the pipeline calls it — one map, then a loop. */
const runNormalizeThen = (schema: StandardSchemaV1<unknown, unknown>) => {
  const props = schema["~standard"];
  const validate = props.validate.bind(props);
  return () => {
    let ok = 0;
    for (let i = 0; i < raw.length; i += 1000) {
      const batch = raw.slice(i, i + 1000).map(normalize);
      for (const input of batch) {
        if (!(validate(input) as StandardSchemaV1.Result<unknown>).issues) ok++;
      }
    }
    return ok;
  };
};

/** The schema-only shape: no map, the parser's rows go straight in. */
const runSchemaOnly = (schema: { safeParse: (v: unknown) => { success: boolean } }) => () => {
  let ok = 0;
  for (let i = 0; i < raw.length; i += 1000) {
    const batch = raw.slice(i, i + 1000);
    for (const input of batch) if (schema.safeParse(input).success) ok++;
  }
  return ok;
};

type Candidate = { name: string; run: () => number };

const candidates: Candidate[] = [
  { name: "A stage  + Zod", run: runNormalizeThen(assertOnly) },
  { name: "B schema + inline", run: runSchemaOnly(transforming) },
  { name: "C schema + Zod", run: runSchemaOnly(piped) },
  { name: "D stage  + hand-written", run: runNormalizeThen(handWritten) },
];

console.log(
  `${ROWS.toLocaleString()} rows, ${REPEATS} runs, best of. Bun ${Bun.version} (JavaScriptCore)\n`,
);

const results: { name: string; ms: number; rowsPerSec: number; ok: number }[] = [];
for (const c of candidates) {
  c.run(); // warm the JIT
  let best = Infinity;
  let ok = 0;
  for (let i = 0; i < REPEATS; i++) {
    const t = Bun.nanoseconds();
    ok = c.run();
    const ms = (Bun.nanoseconds() - t) / 1e6;
    if (ms < best) best = ms;
  }
  results.push({ name: c.name, ms: best, rowsPerSec: Math.round(ROWS / (best / 1000)), ok });
}

const fastest = Math.max(...results.map((r) => r.rowsPerSec));
console.log("coerce in / rules by      rows/sec      ms    vs fastest   accepted");
for (const r of results.sort((a, b) => b.rowsPerSec - a.rowsPerSec)) {
  console.log(
    `${r.name.padEnd(25)} ${r.rowsPerSec.toLocaleString().padStart(9)} ${r.ms.toFixed(0).padStart(7)}` +
      `   ${(fastest / r.rowsPerSec).toFixed(2)}x`.padStart(12) +
      `   ${r.ok.toLocaleString().padStart(8)}`,
  );
}

// Same input, same output, or the comparison means nothing.
const accepted = new Set(results.map((r) => r.ok));
if (accepted.size !== 1) {
  console.log(`\nWARNING: candidates disagree on what is valid: ${[...accepted].join(", ")}`);
}

// The ranking is the misreading this benchmark exists to stop: read the pairs.
console.log(
  "\nSame rules, placement moved:  A beats C, and D beats B. The stage wins both.\n" +
    "Same placement, rules moved:  D beats A, and B beats C. Bigger lever, and\n" +
    "one DESIGN.md already spent on ergonomics — the example ships Zod knowing it.\n" +
    "B over A is the diagonal: two variables moved at once, so it says nothing.",
);
