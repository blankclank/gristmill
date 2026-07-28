// Feed values -> canonical values. What a pipeline's `normalize` step calls.
// Deliberately not in core: core is the pipeline engine, and it never calls any
// of this. Deliberately not in parsers: those turn bytes into rows, this turns
// a row's strings into numbers.

export { coerceMoney, type Money } from "./money.ts";
export { coerceInt } from "./number.ts";
export { coerceStock, type StockStatus } from "./stock.ts";
export { coerceDate } from "./date.ts";
export { exponentOf, symbolOf, SYMBOLS } from "./currency.ts";
