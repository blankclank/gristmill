// "1 234" -> 1234. The point is what it rejects: `Number("")` is 0, so a missing
// stock column would silently become "0 in stock". Never throws.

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

  // A lone separator with a 3-digit tail is grouping; a fraction is an integer only when it is zeros.
  const last = parts[parts.length - 1]!;
  if (last.length === 3) return Number(parts.join(""));
  return ALL_ZEROS.test(last) ? Number(parts.slice(0, -1).join("")) : undefined;
}
