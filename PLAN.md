# Plan — schema-driven fixtures, typed rows, validation stage

Three threads, in dependency order. Thread 1 is the next build; 2 and 3 are decided here so
thread 1 doesn't paint them into a corner.

---

## 1. Fixture structure comes from the URL, not from a constant

Today `COLUMNS` in `rows.ts` is a hardcoded list of 13 fields and `formats.ts` renders exactly
those. Every feed the fixture can produce has the same shape, which is fine for testing a CSV
reader and useless for testing a schema.

### What the research says the shape has to cover

The [Google Merchant Center product spec](https://support.google.com/merchants/answer/7052112)
is the closest thing to a canonical product feed, and it uses four structural forms our
generator currently can't express:

| Form | Example | Notes |
|---|---|---|
| Flat scalar | `<g:id>A2B4</g:id>` | what we do today |
| Repeated | `additional_image_link` ×10, `product_highlight` ×2–100 | same tag, many times |
| Nested group | `installment{months, amount}`, `shipping{country, region, service, price}` | sub-elements |
| Namespaced | `g:` prefix on every attribute | XML only |

Price format there is `"15.00 USD"` — value plus ISO 4217 code, period decimal separator.
Real European feeds break every one of those rules, which is the point: a fixture that only
emits well-behaved prices can't prove `coerce.ts` works.

[Mockaroo](https://www.mockaroo.com/docs) is the prior art for the DSL side — a flat list of
`{name, type, options}` with 150+ named types and linked fields. We want the same idea
compressed into a query string.

### The DSL

```
fields := entry ("," entry)*
entry  := [ name ":" ] kind [ "[" count "]" ]
name   := output column / tag name (default: the kind name), dotted for nesting
```

Worked examples:

```
?fields=id,title,priceIso,countryCode,currency,stock
?fields=sku:id,name:title,net:priceDot,gross:priceComma
?fields=id,title,shipping.country,shipping.price,additionalImage[3]
?preset=gmc&rows=100000
```

`kind` is a closed vocabulary — validated at parse time, 400 on an unknown one, same as the
existing `format=dsv` check. Starting set:

- **identity** `id` `sku` `ean` `gtin` `mpn` `itemGroupId`
- **text** `title` `description` `brand` `category` `color` `size`
- **url** `link` `imageLink` `additionalImage`
- **geo** `countryCode` `countryCode3` `countryName` `currency` `locale` `language`
- **price** `priceDot` `priceComma` `priceSpaced` `priceIso` `priceSymbolPre`
  `priceSymbolPost` `priceCents` `priceMessy`
- **enum** `availability` `condition` `gender` `ageGroup`
- **numeric** `stock` `weightKg` `vatRate`
- **time** `updatedAt` `updatedAtEpoch` `availabilityDate`

Price kinds, concretely — this is the thing `coerce.ts` will be measured against:

| kind | output |
|---|---|
| `priceDot` | `1299.00` |
| `priceComma` | `1299,00` |
| `priceSpaced` | `1 299,00` |
| `priceIso` | `1299.00 PLN` |
| `priceSymbolPre` | `$1,299.00` |
| `priceSymbolPost` | `1 299,00 zł` |
| `priceCents` | `129900` |
| `priceMessy` | one of the above, chosen per row |

### Correlated fields — the interesting half

`currency` must agree with `countryCode`, and `priceSymbolPost` must use that country's symbol,
separators and decimal count. So each row first derives a **row context**, and correlated kinds
read from it rather than rolling independently:

```ts
type RowCtx = {
  country: "PL" | "DE" | "US" | "GB" | "FR" | "JP";
  currency: string;      // PLN, EUR, USD, GBP, JPY
  symbol: string;        // zł, €, $, £
  symbolAfter: boolean;
  decimalSep: "," | ".";
  groupSep: " " | "," | ".";
  decimals: 0 | 2;       // JPY is 0 — the edge case that breaks naive parsers
  locale: string;
  vatRate: number;
};
```

Include JP deliberately: a zero-decimal currency is where "divide by 100" coercion dies.

### Per-field determinism

Today `product(index, seed)` walks one RNG and draws fields in order, so adding a field to the
list changes every value after it. That breaks the property the Range tests depend on.

Fix: each field gets a salt hashed from its name at schema-parse time, and its value comes from
`rng(salt ^ index)`. Then `?fields=id,price` and `?fields=id,title,price` produce the *same*
price for row 5, and byte ranges stay reproducible.

### Defects become kind-aware

`bad` currently hardcodes "put `n/a` in the price column and `TWO` in stock". With a field
registry, each kind supplies its own `bad()`: prices → `n/a`, dates → `not-a-date`, enums →
`maybe`, numerics → `TWO`. Same knob, no hardcoded column names, works for any schema.

### Per-format rendering

- **CSV/DSV** — flat only. Dotted names become literal column names (`shipping.price`);
  repeated fields become `additionalImage_0..n`. Both are what real CSV exports do.
- **JSON/JSONL** — dotted names nest, `[n]` becomes an array.
- **XML** — dotted names nest as sub-elements, `[n]` repeats the tag, optional `g:` namespace
  via `?ns=g`.

### Presets

`?preset=legacy` (today's 13 columns, keeps existing tests green and stays the default),
`?preset=gmc` (the Merchant Center set including `shipping` and `additionalImage`),
`?preset=minimal` (id, title, price).

### Phasing

1. Field registry + row context + flat `fields=` + kind-aware defects. The default preset keeps
   the same column names; values necessarily change, since per-field salting is the whole point.
2. Dotted nesting, `[n]` repetition, XML namespace. Lands with the XML parser, since that's
   what needs it.

---

## 2. The validator is its own stage, not part of the sink

**Not in the sink.** Four reasons, in order of how much they'd hurt:

1. **Typed chunks are a hard constraint.** The sink must receive `Product[]`. If validation
   lives inside the sink, the sink's parameter is `unknown[]` by definition and the constraint
   is unenforceable.
2. **Every sink would reimplement it.** SQLite, S3, stdout, the test counter — one validation
   stage or four copies.
3. **Validation is CPU-pure; sinks are I/O.** DESIGN.md wants validation movable into a worker.
   That's only possible while it's a separate, pure stage.
4. **Reject counts are independent of write success.** A row can be valid and fail to write, or
   invalid and never reach the store. Merging them loses that distinction in the report.

Shape — two inference points, one per seam:

```ts
run<Raw, Out = Raw>({
  source, ref,
  parse:      (bytes, ctx) => ReadableStream<Raw>,  // Raw comes from the parser
  normalize?: (raw: Raw) => unknown,                // "12,99 zł" -> 1299, hand-written
  schema?:    StandardSchemaV1<unknown, Out>,       // Out comes from the schema
  sink:       (batch: Out[], ctx: Ctx) => void | Promise<void>,
})
```

With no schema, `Out` is `Raw` and today's behaviour is unchanged. With one, the sink's
parameter is `Out[]` by construction — hard constraint #3 enforced by the compiler instead of
by review.

`normalize` is a stage of its own rather than something folded into `parse` so it gets its own
timed phase; "% time in fetch vs parse vs coerce vs validate vs write" is on DESIGN.md's list of
things to measure, and a stage nobody times is a stage nobody can profile.

It is also separate from `schema`, which could do the same job — Standard Schema takes `unknown`,
so a transforming schema is free to eat the parser's row directly. The reason not to is that the
two describe different things: one `Product` schema for the sink, one `normalize` per feed that
maps onto it. A transform that coerces ends up re-stating the domain's rules per feed, and if it
avoids that with `.pipe` into the shared schema it parses the object twice — 1.12x slower for the
same rules (`pnpm bench:coerce`, DESIGN.md has the 2x2).

Placement note: `coerce.ts` and `currency.ts` are their own package, not a `schema/` folder
inside core. That folder was for a canonical `product.ts` core would own, and this document
moved schemas to the caller — so nothing schema-shaped lives in core at all. What these two
files hold is money parsing and ISO 4217 data, which is value coercion, not schema machinery.

Rules carried over from DESIGN.md, all of which need enforcing here rather than in the schema:

- Validate at the **batch boundary**, never inside the parser callback.
- **Never throw per bad row** — exception construction with a stack trace is orders of
  magnitude slower than returning a result.
- **Bound the issue buffer**: first ~500 issues plus per-code counts, so a feed where every row
  fails can't OOM the process reporting on it.
- Coerce by hand in `coerce.ts`, not via schema transforms.
- Reject counts go through the existing `ctx.count`, so they land in the `Report`.

Port is `StandardSchemaV1` (already decided in DESIGN.md): TypeBox+Ajv on the hot path, Zod v4
for job envelopes. Benchmark on Bun before committing — those validators get their speed from
`new Function`, and the published numbers are all V8.

---

## 3. The parser decides the row type; the sink inherits it

Already half true — `run<Row>` infers `Row` from `parse`. Making it deliberate.

Each parser exports its own raw row type, and that type is what flows to `validate` and then to
`sink`:

| parser | raw row |
|---|---|
| `csvRows` | `Record<string, string>` — flat, every value a string |
| `jsonlRows` | `unknown` — one parsed value per line |
| `xmlRows` | `XmlNode` — nested, attributes included |

CSV is easy because it's genuinely flat. XML isn't, and pretending otherwise is what makes XML
ingestion miserable. `<price currency="PLN">12,99</price>` carries a value *and* an attribute,
and `<item>` can hold repeated children. Proposed mapping, the conventional one:

```ts
type XmlNode = { [key: string]: string | XmlNode | Array<string | XmlNode> };
// <item id="5"><price currency="PLN">12,99</price><tag>a</tag><tag>b</tag></item>
// -> { "@id": "5", price: { "@currency": "PLN", "#text": "12,99" }, tag: ["a", "b"] }
```

`@` for attributes, `#text` for element text, repeated tags collapse to arrays. Ugly on
purpose — it's lossless, and `normalize` is where it gets turned into a flat `Product`.

This is the seam that makes per-tenant feed contracts work: same pipeline, same sink, one
`normalize` per (format, tenant) mapping their raw shape onto ours — and one `Product` schema
underneath all of them. Putting the mapping in the schema instead would mean a schema per
tenant, which makes the sink's element type a property of whoever sent the feed.

---

## Order of work

1. ~~Field registry + row context + flat `fields=` (thread 1, phase 1).~~ Done. `fields.ts` holds
   `KINDS` and `rowCtx`, `schema.ts` parses `fields=` and the presets, and every field is salted
   by name so adding one never shifts the others.
2. ~~`coerce.ts` against the price kinds — the fixture now generates the exact inputs it must
   handle.~~ Done, and split by concern rather than left in one file: `money.ts`, `number.ts`,
   `date.ts`, `stock.ts`, with `currency.ts` holding the ISO 4217 data. `priceMessy` and
   `availabilityMessy` are what the tests run against.
3. ~~Validation stage + TypeBox schema, benchmarked on Bun (thread 2).~~ Done — and the
   benchmark said not to bother choosing: validation is 1% of a run, and every compiled
   validator lands within 2x on JavaScriptCore. See DESIGN.md. The example ships Zod v4 on
   ergonomics, which cost 1% -> 10% of the run and reads better for it.
4. ~~XML parser + nesting/repetition in fixtures (thread 1 phase 2 + thread 3) together.~~ Done.
   `xmlRows` returns `XmlNode`; the fixture emits dotted nesting, `[n]` repeats and `?ns=g`, so
   the round trip is tested against generated input rather than hand-written strings. CSV is
   hand-written now — `csv-parse` measured 7.9x slower on JavaScriptCore, see DESIGN.md.
   `examples/basic` runs the same schema and sink over both formats, differing only in
   `normalize`, which is the claim thread 3 makes.

## After that

The longer arc, in rough dependency order. Each is a phase, not a sprint.

5. ~~SQLite sink + row-hash idempotency.~~ Done. `examples/basic/src/store.ts` —
   `node:sqlite`, one transaction per batch, upsert guarded by
   `WHERE products.hash <> excluded.hash`, so re-importing an unchanged feed writes nothing and
   reports zero. No sink port and no package: `sink(batch, ctx)` was already the seam.

   The measurement it was meant to produce failed, which was the useful half: 288 / 412 / 1058 MB
   across a 6x feed against 182 / 205 / 187 MB with a counting sink. Bun buffered an HTTP response
   regardless of demand, so any sink slower than the wire grew the process. That is what moved the
   repo to Node, where the same example measures 275 / 272 / 262 MB — flat. Two Bun-side
   workarounds were built and removed; Bun 1.4 canary fixes it too. DESIGN.md.

6. ~~`bench:memory` needs a blocking-sink column.~~ Done, and narrower: the sink was never what
   grew, so the table measures one `SourceReader` against a consumer held below wire speed.

   ```
   READ-AHEAD — consumer held to 20 MB/s, source unthrottled

         feed   fetch on Bun   node:http on Bun   node:http on Node
        50 MB       144.2 MB           227.4 MB            119.2 MB
       100 MB       204.2 MB           394.9 MB            136.5 MB
       200 MB       304.9 MB           703.6 MB            115.3 MB
   ```

   The middle cell is where the premise could have been wrong: the bound comes from the runtime,
   not the reader. Only the last column stayed flat, and that is what decided the migration.

   On Node the table is one column, because `fetch` alone stays flat — 144 / 157 / 146 MB across
   200 / 400 / 800 MB of feed. That is what retired `adapter-node`; see item 12. No test catches
   any of this; the suite passed throughout, which is how the fault survived four phases.

7. `SourceReader` S3 adapter. Ranged reads + checkpoint/resume. The port already takes a range;
   nothing persists a cursor yet.
8. `JobIngress` port + one queue adapter. Heartbeat, retry, DLQ.
9. JSONL parser, behind the same interface as CSV and XML.
10. Kafka adapter. Pause/resume, offset commit on completion.
11. `node:http` + SSE + minimal frontend, as an `EventPublisher` subscriber — not wired into
    the pipeline, just another subscriber. `packages/fixtures/src/serve.ts` is the bridge to
    reuse.
12. ~~Node adapter set.~~ Done — the whole repo runs on Node 24 and pnpm, and there is no Bun
    left in it. The sink is `node:sqlite`, the fixture server is `node:http` behind
    `packages/fixtures/src/serve.ts`, and the tests are `node:test` with no test framework.
    `adapter-bun` became `@gristmill/adapter-fetch` — it never contained a Bun API, only the
    name was wrong.

    `@gristmill/adapter-node` was **deleted**, which was the surprise. It existed to pause a
    `node:http` socket on `desiredSize <= 0`, and that mechanism only ever mattered because Bun
    would not slow down. Measured on Node, plain `fetch` is flat to 800 MB (144 / 157 / 146 MB)
    and 128.9 MB on a 542 MB gzipped feed; the paused socket was 25 MB tighter plain, 40 MB
    gzipped. A constant offset is not the guarantee this project makes, and 185 lines of
    hand-rolled redirects, timeouts and zlib is a lot to carry for it. One `SourceReader` now.

    Lost with it: reading undecoded bytes, which `fetch` cannot do. Bring it back from `git log`
    if a stored-gzip passthrough or a checksum over the encoded form ever needs it.

    The benches were run once on V8 to confirm they still work, and the JSC-era decisions held
    rather than inverted — which was the open risk:

    ```
    CSV   ours 672k rows/s   csv-parse 9.55x slower   (was 7.9x on JSC)
    XML   ours 227k rows/s   sax-wasm 2.46x slower than saxes, which ours is within 1.18x of
    ```

    So the hand-written CSV reader survives its V8 re-test, and `sax-wasm` still loses against
    a published 1.6x win. Validators on V8: hand-written, then ArkType 5.6x, TypeBox+Ajv 9.9x,
    Zod v4 21.6x from fastest — ArkType still ahead of TypeBox+Ajv, and Zod still ~2.2x behind
    it rather than the ~20x the published V8 numbers claim.

    **Still owed:** these are single runs taken to verify the port, not a careful re-benchmark
    with repeats, and DESIGN.md's prose still reads as though every number came from JSC. Redo
    them properly and rewrite those sections.

13. Workers, if and only if profiling says the main thread is saturated.
