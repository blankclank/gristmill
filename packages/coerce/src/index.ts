// Feed values -> canonical values. What a pipeline's `normalize` step calls.
// Not in core, which never calls it, and not in parsers, which stop at rows.

export { coerceMoney, type Money } from "./money.ts";
export { coerceInt } from "./number.ts";
export { coerceStock, type StockStatus } from "./stock.ts";
export { coerceDate } from "./date.ts";
export { exponentOf, symbolOf, SYMBOLS } from "./currency.ts";
