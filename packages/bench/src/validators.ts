#!/usr/bin/env node
// Which validator for the per-row loop?
//
// DESIGN.md picks Standard Schema as the port and leaves the implementation
// open, because the published numbers (TypeBox+Ajv and ArkType ~20x over
// interpreted Zod) never reproduced here — these validators get their speed from
// runtime codegen, and how much that buys depends on the engine running it.
//
// The figures in DESIGN.md were taken on JavaScriptCore, under Bun. On V8 the
// gaps widen but the order does not change: Zod v4 stays ~2.2x behind
// TypeBox+Ajv rather than the published ~20x, and ArkType stays ahead of both.
//
//   pnpm bench:validators

import type { StandardSchemaV1 } from "@standard-schema/spec";
import { Type, type Static } from "@sinclair/typebox";
// Named, not default: ajv is CJS, and under nodenext its default import is the
// module namespace rather than the constructor.
import { Ajv } from "ajv";
import { type } from "arktype";
import * as z from "zod";
import { coerceMoney } from "@gristmill/coerce";
import { makeRow, parseFields } from "@gristmill/fixtures";

const ROWS = 200_000;
const REPEATS = 5;

// The shape from examples/basic — the one a real feed row becomes.
type Product = {
  id: string;
  title: string;
  priceMinor: number;
  currency: string;
  stock: number;
};

// ---------------------------------------------------------------- inputs

const schema = parseFields("id,title,price:priceLocale,currency,stock");
const inputs: unknown[] = [];
for (let i = 0; i < ROWS; i++) {
  // 1 in 1000 invalid, same ratio the example runs. A validator that only ever
  // sees valid input is not being measured on the branch that matters.
  const row = makeRow(schema, i, 1, i % 1000 === 0);
  inputs.push({
    id: row.id,
    title: row.title,
    priceMinor: coerceMoney(row.price, { currency: row.currency })?.minor,
    currency: row.currency,
    stock: Number(row.stock),
  });
}

// ---------------------------------------------------------------- validators

/** What examples/basic ships today. */
const handWritten: StandardSchemaV1<unknown, Product> = {
  "~standard": {
    version: 1,
    vendor: "gristmill",
    validate(value) {
      const row = value as Partial<Product>;
      const issues: { message: string; path: [string] }[] = [];
      if (!row.id) issues.push({ message: "required", path: ["id"] });
      if (!row.title) issues.push({ message: "required", path: ["title"] });
      if (typeof row.priceMinor !== "number") {
        issues.push({ message: "unparseable price", path: ["priceMinor"] });
      } else if (row.priceMinor <= 0) {
        issues.push({ message: "must be positive", path: ["priceMinor"] });
      }
      if (!row.currency || row.currency.length !== 3) {
        issues.push({ message: "not an ISO 4217 code", path: ["currency"] });
      }
      if (!Number.isInteger(row.stock)) issues.push({ message: "not an integer", path: ["stock"] });
      return issues.length ? { issues } : { value: row as Product };
    },
  },
};

const TypeBoxProduct = Type.Object({
  id: Type.String({ minLength: 1 }),
  title: Type.String({ minLength: 1 }),
  priceMinor: Type.Integer({ exclusiveMinimum: 0 }),
  currency: Type.String({ minLength: 3, maxLength: 3 }),
  stock: Type.Integer(),
});

/** TypeBox describes, Ajv compiles. TypeBox has no `~standard`, so wrap it. */
const ajv = new Ajv({ allErrors: true });
const ajvCheck = ajv.compile(TypeBoxProduct);
const typebox: StandardSchemaV1<unknown, Static<typeof TypeBoxProduct>> = {
  "~standard": {
    version: 1,
    vendor: "typebox+ajv",
    validate(value) {
      if (ajvCheck(value)) return { value: value as Static<typeof TypeBoxProduct> };
      return {
        issues: (ajvCheck.errors ?? []).map((e) => ({
          message: e.message ?? "invalid",
          path: e.instancePath.slice(1).split("/").filter(Boolean),
        })),
      };
    },
  },
};

const arktype = type({
  id: "string > 0",
  title: "string > 0",
  priceMinor: "number.integer > 0",
  currency: "string == 3",
  stock: "number.integer",
});

const zod = z.object({
  id: z.string().min(1),
  title: z.string().min(1),
  priceMinor: z.number().int().positive(),
  currency: z.string().length(3),
  stock: z.number().int(),
});

// ---------------------------------------------------------------- run

type Candidate = { name: string; schema: StandardSchemaV1<unknown, unknown> };

const candidates: Candidate[] = [
  { name: "hand-written", schema: handWritten },
  { name: "TypeBox + Ajv", schema: typebox },
  { name: "ArkType", schema: arktype as unknown as StandardSchemaV1<unknown, unknown> },
  { name: "Zod v4", schema: zod as unknown as StandardSchemaV1<unknown, unknown> },
];

function measure({ schema }: Candidate): { ms: number; ok: number } {
  const props = schema["~standard"];
  const validate = props.validate.bind(props);
  let ok = 0;
  const t = performance.now();
  for (let i = 0; i < inputs.length; i++) {
    const r = validate(inputs[i]) as StandardSchemaV1.Result<unknown>;
    if (!r.issues) ok++;
  }
  return { ms: (performance.now() - t), ok };
}

console.log(`${ROWS.toLocaleString()} rows, ${REPEATS} runs, best of. Node ${process.version} (V8)\n`);

const results: { name: string; ms: number; opsPerSec: number; ok: number }[] = [];
for (const c of candidates) {
  measure(c); // warm the JIT
  let best = Infinity;
  let ok = 0;
  for (let i = 0; i < REPEATS; i++) {
    const r = measure(c);
    ok = r.ok;
    if (r.ms < best) best = r.ms;
  }
  results.push({ name: c.name, ms: best, opsPerSec: Math.round(ROWS / (best / 1000)), ok });
}

const fastest = Math.max(...results.map((r) => r.opsPerSec));
console.log("validator        rows/sec      ms    vs fastest   accepted");
for (const r of results.sort((a, b) => b.opsPerSec - a.opsPerSec)) {
  console.log(
    `${r.name.padEnd(16)} ${r.opsPerSec.toLocaleString().padStart(9)} ${r.ms.toFixed(0).padStart(7)}` +
      `   ${(fastest / r.opsPerSec).toFixed(2)}x`.padStart(12) +
      `   ${r.ok.toLocaleString().padStart(8)}`,
  );
}

// Every candidate must reject the same rows, or the comparison is meaningless.
const accepted = new Set(results.map((r) => r.ok));
if (accepted.size !== 1) {
  console.log(`\nWARNING: candidates disagree on what is valid: ${[...accepted].join(", ")}`);
}
