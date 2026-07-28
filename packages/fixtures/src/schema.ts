import { isKind, KINDS, rng, rowCtx, saltOf, type Kind, type Row } from "./fields.ts";

export type Field = {
  /** Column header / tag name. Defaults to the kind name. */
  name: string;
  kind: Kind;
  /** Precomputed so a field's rng never depends on its position in the list. */
  salt: number;
};

export type Schema = Field[];

/** Names must survive being a CSV header and an XML tag. */
const NAME_RE = /^[A-Za-z_][A-Za-z0-9_.-]*$/;

/**
 * `fields=id,title,net:priceDot` -> a schema.
 * Entry syntax: `[name ":"] kind`. Unknown kinds are an error, not a guess.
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
      const kind = (b ?? a)!.trim();
      const name = (b ? a! : kind).trim();

      if (!isKind(kind)) throw new Error(`unknown field kind: ${kind}`);
      if (!NAME_RE.test(name)) throw new Error(`invalid field name: ${name}`);
      return { name, kind, salt: saltOf(name) };
    });

  if (!fields.length) throw new Error("fields is empty");
  const dupes = fields.map((f) => f.name).filter((n, i, all) => all.indexOf(n) !== i);
  if (dupes.length) throw new Error(`duplicate field name: ${dupes[0]}`);
  return fields;
}

export const PRESETS = {
  /** The original 13 columns. Still the default so existing feeds keep working. */
  legacy:
    "id,sku,title,description,brand,category,price:priceLocale,currency,stock,ean,url:link,image:imageLink,updatedAt",
  /** Google Merchant Center's core set, flat subset. */
  gmc:
    "id,title,description,link,image_link:imageLink,availability,price:priceIso,brand,gtin,mpn,condition,item_group_id:itemGroupId",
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
    row[f.name] = defective
      ? def.bad()
      : def.gen({ ctx, rand: rng(f.salt ^ Math.imul(index, 0x85ebca6b) ^ seed) });
  }
  return row;
}
