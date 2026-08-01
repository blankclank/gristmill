// "1 234" -> 1234. The point is what it *rejects*: `Number("")`, `Number(" ")` and
// `Number(null)` are all 0, so a missing stock column silently becomes "0 in
// stock". `Number` also accepts "0x10" and "1e3", which no feed ever means.
//
// Never throws — a non-integer returns undefined and the schema rejects the row.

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

  // Same ambiguity coerceMoney faces: a lone separator with a 3-digit tail is
  // grouping, and a fraction is an integer only when it is zeros. "12.5" must
  // not silently truncate.
  const last = parts[parts.length - 1]!;
  if (last.length === 3) return Number(parts.join(""));
  return ALL_ZEROS.test(last) ? Number(parts.slice(0, -1).join("")) : undefined;
}
