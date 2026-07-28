// ISO 4217 facts. Referenced by coerce.ts and by the fixture generator, so the
// two can't disagree about what a currency is — a fixture that thinks JPY has
// two decimals and a coercer that thinks it has none makes every test a lie.

/** Currencies whose minor unit is not 1/100. Everything absent here is 2. */
const MINOR_UNITS: Record<string, number> = {
  // no minor unit at all
  BIF: 0, CLP: 0, DJF: 0, GNF: 0, ISK: 0, JPY: 0, KMF: 0, KRW: 0,
  PYG: 0, RWF: 0, UGX: 0, UYI: 0, VND: 0, VUV: 0, XAF: 0, XOF: 0, XPF: 0,
  // thousandths
  BHD: 3, IQD: 3, JOD: 3, KWD: 3, LYD: 3, OMR: 3, TND: 3,
  // units of account, four places
  CLF: 4, UYW: 4,
};

export function exponentOf(currency?: string): number {
  if (!currency) return 2;
  return MINOR_UNITS[currency] ?? 2;
}

/**
 * Symbol -> currency code, longest first so "zł" wins before a bare "z" ever
 * could. Ambiguous by nature: "$" is a dozen currencies and "¥" is two, so this
 * is the most common reading rather than a fact. An ISO code in the string
 * always beats it.
 */
export const SYMBOLS: readonly (readonly [string, string])[] = [
  ["zł", "PLN"], ["Kč", "CZK"], ["kr", "SEK"], ["Ft", "HUF"], ["лв", "BGN"],
  ["€", "EUR"], ["£", "GBP"], ["¥", "JPY"], ["₽", "RUB"], ["₴", "UAH"],
  ["₺", "TRY"], ["₹", "INR"], ["R$", "BRL"], ["$", "USD"],
] as const;

const BY_CODE = new Map(SYMBOLS.map(([symbol, code]) => [code, symbol]));

/** The symbol a feed would print for this currency, if there is a common one. */
export const symbolOf = (currency: string): string | undefined => BY_CODE.get(currency);
