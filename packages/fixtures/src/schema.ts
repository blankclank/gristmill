import { isKind, KINDS, rng, rowCtx, saltOf, type Kind, type Row } from "./fields.ts";

export type Field = {
  /** Column header / tag name. Defaults to the kind name. Dotted names nest. */
  name: string;
  kind: Kind;
  /** Set by `kind[n]`: the field emits n values instead of one. */
  count?: number;
  /**
   * One entry per emitted value: its flat column name and its rng salt. Salted
   * by name so a field's rng never depends on its position in the list, and a
   * repeat never depends on how many repeats were asked for.
   */
  columns: { name: string; salt: number }[];
};

export type Schema = Field[];

/** Names must survive being a CSV header and an XML tag. */
const NAME_RE = /^[A-Za-z_][A-Za-z0-9_.-]*$/;
export const isName = (s: string): boolean => NAME_RE.test(s);

/**
 * Path segments that are not safe as object keys. `nest` walks a dotted name by
 * indexing into a plain object, and `at["__proto__"]` is the prototype rather
 * than a key — so `?fields=__proto__.x:id` would write onto Object.prototype
 * and quietly corrupt every row generated afterwards.
 */
const RESERVED = new Set(["__proto__", "constructor", "prototype"]);

/** `additionalImage[3]`. Bounded because the count arrives in a URL. */
const COUNT_RE = /^(.*)\[(\d+)\]$/;
const MAX_COUNT = 100;

/**
 * `fields=id,title,net:priceDot,img:additionalImage[3]` -> a schema.
 *
 * Entry syntax: `[name ":"] kind [ "[" count "]" ]`. Unknown kinds are an
 * error, not a guess. A dotted name nests in JSON and XML and stays literal in
 * CSV, which is what real exports of the same feed look like.
 */
export function parseFields(spec: string): Schema {
  const fields = spec
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
    .map((entry): Field => {
      const parts = entry.split(":");
      if (parts.length > 2) throw new Error(`expected [name:]kind, got: ${entry}`);
      const [a, b] = parts;
      let kind = (b ?? a)!.trim();

      let count: number | undefined;
      const counted = COUNT_RE.exec(kind);
      if (counted) {
        kind = counted[1]!;
        count = Number(counted[2]);
        if (count < 1 || count > MAX_COUNT) {
          throw new Error(`count must be 1..${MAX_COUNT}, got: ${counted[2]}`);
        }
      }
      const name = (b ? a! : kind).trim();

      if (!isKind(kind)) throw new Error(`unknown field kind: ${kind}`);
      if (!NAME_RE.test(name)) throw new Error(`invalid field name: ${name}`);
      for (const segment of name.split(".")) {
        if (RESERVED.has(segment)) throw new Error(`reserved field name: ${segment}`);
      }

      const columns =
        count === undefined
          ? [{ name, salt: saltOf(name) }]
          : Array.from({ length: count }, (_, i) => ({
              // CSV has no repetition, so a repeat becomes its own column.
              name: `${name}_${i}`,
              salt: saltOf(`${name}_${i}`),
            }));
      return { name, kind, ...(count === undefined ? {} : { count }), columns };
    });

  if (!fields.length) throw new Error("fields is empty");
  // Checked on the flat columns, not the field names: `img:additionalImage[3]`
  // and `img_0:id` have distinct names and both emit an `img_0` column, which
  // would put four headers on a three-value row.
  const names = columnsOf(fields);
  const dupes = names.filter((n, i, all) => all.indexOf(n) !== i);
  if (dupes.length) throw new Error(`duplicate field name: ${dupes[0]}`);

  // `shipping` and `shipping.price` are distinct columns, so the check above
  // lets them through — and then one of them silently disappears from every
  // nesting format, because `nest` cannot make `shipping` a string and an
  // object at once. Which one is lost depends on the order they were listed in,
  // and CSV keeps both, so the two renderings of the same feed disagree.
  const paths = new Set(fields.map((f) => f.name));
  for (const f of fields) {
    const path = f.name.split(".");
    for (let i = 1; i < path.length; i++) {
      const prefix = path.slice(0, i).join(".");
      if (paths.has(prefix)) {
        throw new Error(`field name ${prefix} is also a group in ${f.name}`);
      }
    }
  }
  return fields;
}

/** Flat column names, in order. A repeat becomes `name_0..n-1`. */
export const columnsOf = (schema: Schema): string[] =>
  schema.flatMap((f) => f.columns.map((c) => c.name));

export type Nested = { [key: string]: string | string[] | Nested };

/**
 * Flat row -> the shape a nesting format wants. `shipping.price` becomes a
 * `shipping` object, and a counted field becomes an array.
 *
 * Driven off the schema rather than off the row's keys, so a dot inside a value
 * can never be mistaken for structure.
 */
export function nest(schema: Schema, row: Row): Nested {
  const out: Nested = {};
  for (const f of schema) {
    const value =
      f.count === undefined ? (row[f.columns[0]!.name] ?? "") : f.columns.map((c) => row[c.name] ?? "");

    const path = f.name.split(".");
    const leaf = path.pop()!;
    let at = out;
    for (const step of path) {
      const next = at[step];
      // Sibling fields sharing a prefix land in the same object.
      at = typeof next === "object" && !Array.isArray(next) ? next : (at[step] = {});
    }
    at[leaf] = value;
  }
  return out;
}

export const PRESETS = {
  /** The original 13 columns. Still the default so existing feeds keep working. */
  legacy:
    "id,sku,title,description,brand,category,price:priceLocale,currency,stock,ean,url:link,image:imageLink,updatedAt",
  /**
   * Google Merchant Center's core set, including the two shapes a flat feed
   * can't express: a nested `shipping` group and a repeated image link.
   */
  gmc:
    "id,title,description,link,image_link:imageLink,additional_image_link:additionalImage[3]," +
    "availability,price:priceIso,brand,gtin,mpn,condition,item_group_id:itemGroupId," +
    "shipping.country:countryCode,shipping.price:priceIso",
  minimal: "id,title,price:priceDot",
  /** Every price rendering side by side — what coerce.ts gets measured on. */
  prices:
    "id,countryCode,currency,dot:priceDot,comma:priceComma,spaced:priceSpaced,iso:priceIso,pre:priceSymbolPre,post:priceSymbolPost,cents:priceCents,messy:priceMessy",
} as const;

export type PresetName = keyof typeof PRESETS;
export const isPreset = (s: string): s is PresetName => s in PRESETS;

export const defaultSchema = (): Schema => parseFields(PRESETS.legacy);

/**
 * One row. Pure over (schema, index, seed): each field draws from its own salted
 * stream, so adding or removing a field never shifts another field's value.
 */
export function makeRow(schema: Schema, index: number, seed: number, defective = false): Row {
  const ctx = rowCtx(index, seed);
  const row: Row = {};
  for (const f of schema) {
    const def = KINDS[f.kind];
    for (const col of f.columns) {
      row[col.name] = defective
        ? def.bad()
        : def.gen({ ctx, rand: rng(col.salt ^ Math.imul(index, 0x85ebca6b) ^ seed) });
    }
  }
  return row;
}
