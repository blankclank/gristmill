// "12,99 zł" -> 1299. Hand-written and allocation-light: this runs once per row
// per money field, which makes it the hottest thing in the pipeline after the
// parser. Schema transforms are the convenient way to do this and the slow one.
//
// Never throws. A bad value returns null and the caller counts it.

import { exponentOf, SYMBOLS } from "./currency.ts";

export type Money = {
  /** Minor units. 1299 is 12.99 EUR, and 1299 JPY, which has no minor unit. */
  minor: number;
  /** Only set when the input actually said so — an ISO code or a symbol. */
  currency?: string;
};

/** NaN off the end of the string fails this, which is the answer we want. */
const isUpper = (code: number) => code >= 65 && code <= 90;

function findCurrency(s: string): string | undefined {
  // ISO 4217: exactly three uppercase letters, not part of a longer run.
  for (let i = 0; i + 2 < s.length; i++) {
    if (
      isUpper(s.charCodeAt(i)) &&
      isUpper(s.charCodeAt(i + 1)) &&
      isUpper(s.charCodeAt(i + 2)) &&
      !isUpper(s.charCodeAt(i + 3)) &&
      !isUpper(s.charCodeAt(i - 1))
    ) {
      return s.slice(i, i + 3);
    }
  }
  for (const [symbol, code] of SYMBOLS) if (s.includes(symbol)) return code;
  return undefined;
}

/**
 * Parse a price of unknown formatting into minor units.
 *
 * The genuinely hard case is one separator with three digits after it: `1.299`
 * is 1299 in Germany and 1.299 nowhere sane, so three trailing digits reads as
 * grouping — unless the currency has three decimals, where it can't be.
 * `1.299,00` and `1,299.00` are unambiguous: the *last* separator is the
 * decimal one.
 *
 * @param opts.currency  fallback when the string doesn't name one
 * @param opts.minorUnits input is already minor units ("129900"), which is
 *   undetectable from the string alone — priceCents needs this flag
 */
export function coerceMoney(
  input: string | number | null | undefined,
  opts: { currency?: string; minorUnits?: boolean } = {},
): Money | null {
  if (input === null || input === undefined) return null;
  const s = typeof input === "number" ? String(input) : input;
  if (!s) return null;

  const currency = findCurrency(s) ?? opts.currency;
  const exp = exponentOf(currency);

  let digits = "";
  let negative = false;
  let dotCount = 0;
  let commaCount = 0;
  let lastSepAt = -1; // index into `digits` of the last separator seen

  for (let i = 0; i < s.length; i++) {
    const c = s[i]!;
    if (c >= "0" && c <= "9") {
      digits += c;
    } else if (c === "." || c === ",") {
      if (c === ".") dotCount++;
      else commaCount++;
      lastSepAt = digits.length;
    } else if (c === "-" && digits.length === 0) {
      negative = true;
    }
    // everything else — symbols, ISO codes, spaces — is noise here
  }

  if (!digits) return null;

  // How many of the trailing digits are a fraction rather than a group?
  let fracLen = 0;
  if (lastSepAt >= 0) {
    const tail = digits.length - lastSepAt;
    const bothSeen = dotCount > 0 && commaCount > 0;
    const repeated = dotCount > 1 || commaCount > 1;
    // Repeated same separator is grouping. Mixed separators: the last one wins.
    // Otherwise a 3-digit tail is a thousands group, except where 3 decimals exist.
    const isDecimal = bothSeen || (!repeated && (tail !== 3 || exp === 3));
    if (isDecimal) fracLen = tail;
  }

  const whole = digits.slice(0, digits.length - fracLen) || "0";
  const frac = digits.slice(digits.length - fracLen);

  let minor: number;
  if (opts.minorUnits) {
    if (fracLen) return null; // "already minor units" and a decimal point disagree
    minor = Number(whole);
  } else {
    const scaled = frac.length > exp ? frac.slice(0, exp) : frac.padEnd(exp, "0");
    // Round rather than truncate when the input is finer than the currency:
    // 12.9999 EUR is malformed, and dropping the tail is a worse answer than 13.00.
    const carry = frac.length > exp && frac[exp]! >= "5" ? 1 : 0;
    minor = Number(whole) * 10 ** exp + Number(scaled || "0") + carry;
  }

  if (!Number.isFinite(minor)) return null;
  return { minor: negative ? -minor : minor, ...(currency ? { currency } : {}) };
}
