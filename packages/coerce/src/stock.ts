// "Ikke på lager" -> "out_of_stock". Availability is the field feeds disagree
// about most: the same column arrives as a word, a yes/no, a boolean, or a
// quantity, in whatever language the merchant sells in.
//
// The result is a literal union rather than a boolean because "preorder" and
// "backorder" are neither in stock nor out of it, and because a feed that never
// sent the column is not the same as one that said no — that is "unknown", and
// only the caller's schema decides whether unknown is acceptable.

import { coerceInt } from "./number.ts";

export type StockStatus = "in_stock" | "out_of_stock" | "preorder" | "backorder" | "unknown";

/**
 * Keys are already normalised: lowercased with spaces, underscores, dashes and
 * periods removed, so "In Stock", "in-stock" and "IN_STOCK" all land on
 * "instock" and cost one lookup instead of one branch each.
 */
const WORDS = new Map<string, StockStatus>(Object.entries({
  // en
  instock: "in_stock", available: "in_stock", yes: "in_stock", y: "in_stock", true: "in_stock",
  outofstock: "out_of_stock", notinstock: "out_of_stock", unavailable: "out_of_stock",
  soldout: "out_of_stock", no: "out_of_stock", n: "out_of_stock", false: "out_of_stock",
  preorder: "preorder", backorder: "backorder", backordered: "backorder",
  // da / no / sv
  pålager: "in_stock", ilager: "in_stock", ja: "in_stock",
  ikkepålager: "out_of_stock", ikkeilager: "out_of_stock", nej: "out_of_stock",
  forhåndsbestilling: "preorder", restordre: "backorder",
  // de
  auflager: "in_stock", verfügbar: "in_stock",
  nichtauflager: "out_of_stock", nichtverfügbar: "out_of_stock", ausverkauft: "out_of_stock",
  vorbestellung: "preorder", nachbestellung: "backorder",
  // pl
  dostępny: "in_stock", tak: "in_stock",
  niedostępny: "out_of_stock", brak: "out_of_stock", nie: "out_of_stock",
  przedsprzedaż: "preorder",
  // fr
  enstock: "in_stock", disponible: "in_stock", oui: "in_stock",
  rupturedestock: "out_of_stock", indisponible: "out_of_stock", non: "out_of_stock",
  précommande: "preorder",
} satisfies Record<string, StockStatus>));

const NOISE = /[\s_.-]/g;

export function coerceStock(input: string | number | boolean | null | undefined): StockStatus {
  if (input === null || input === undefined) return "unknown";
  if (typeof input === "boolean") return input ? "in_stock" : "out_of_stock";
  if (typeof input === "number") {
    if (!Number.isFinite(input)) return "unknown";
    return input > 0 ? "in_stock" : "out_of_stock";
  }

  // A quantity column doubles as an availability column in half the affiliate
  // networks, so "0" is out of stock and "1 234" is in it. Read before the noise
  // is stripped: that strip removes the grouping and the sign along with it, so
  // "1 234" would otherwise look like the word "1234" and "-3" like 3.
  const trimmed = input.trim();
  const quantity = coerceInt(trimmed);
  if (quantity !== undefined) return quantity > 0 ? "in_stock" : "out_of_stock";

  const key = trimmed.replace(NOISE, "").toLowerCase();
  if (!key) return "unknown";
  // A Map, not an object: `WORDS["constructor"]` on a plain object hands back a
  // function, and feed values are untrusted keys.
  return WORDS.get(key) ?? "unknown";
}
