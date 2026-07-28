// "1 234" -> 1234. The point is what it *rejects*: `Number("")` is 0, and so is
// `Number(" ")` and `Number(null)`, so a missing stock column silently becomes
// "0 in stock" and passes any `Number.isInteger` check downstream. `Number` also
// accepts "0x10" (16) and "1e3" (1000), neither of which a feed ever means.
//
// Never throws. A value that isn't an integer returns undefined, which the
// schema rejects — the caller needs no error handling of its own.

/** Grouping that is never a decimal separator. `\s` covers NBSP and its narrow form. */
const GROUPING = /[\s']/g;

const NUMERIC = /^[+-]?\d+(?:[.,]\d+)*$/;

const ALL_ZEROS = /^0+$/;

export function coerceInt(input: string | number | null | undefined): number | undefined {
  if (input === null || input === undefined) return undefined;
  if (typeof input === "number") return Number.isInteger(input) ? input : undefined;

  const s = input.replace(GROUPING, "");
  if (!NUMERIC.test(s)) return undefined;

  const parts = s.split(/[.,]/);
  if (parts.length === 1) return Number(s);

  // Same ambiguity coerceMoney faces: a lone separator with three digits after
  // it is grouping ("1,234"), and a fractional part is only an integer when it
  // is zeros ("12.00"). "12.5" is not an integer and must not silently truncate.
  const last = parts[parts.length - 1]!;
  if (last.length === 3) return Number(parts.join(""));
  return ALL_ZEROS.test(last) ? Number(parts.slice(0, -1).join("")) : undefined;
}
