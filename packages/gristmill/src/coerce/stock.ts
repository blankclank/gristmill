// "Ikke på lager" -> "out_of_stock". The column arrives as a word, a yes/no, or a quantity.
//
// A union, not a boolean: "preorder" and "backorder" are neither, and an absent column is "unknown".

import { coerceInt } from "./number.ts";

export type StockStatus =
	| "in_stock"
	| "out_of_stock"
	| "preorder"
	| "backorder"
	| "unknown";

/** Keys pre-normalised, so "In Stock", "in-stock" and "IN_STOCK" cost one lookup. */
const WORDS = new Map<string, StockStatus>(
	Object.entries({
		// en
		instock: "in_stock",
		available: "in_stock",
		yes: "in_stock",
		y: "in_stock",
		true: "in_stock",
		outofstock: "out_of_stock",
		notinstock: "out_of_stock",
		unavailable: "out_of_stock",
		soldout: "out_of_stock",
		no: "out_of_stock",
		n: "out_of_stock",
		false: "out_of_stock",
		preorder: "preorder",
		backorder: "backorder",
		backordered: "backorder",
		// da / no / sv
		pålager: "in_stock",
		ilager: "in_stock",
		ja: "in_stock",
		ikkepålager: "out_of_stock",
		ikkeilager: "out_of_stock",
		nej: "out_of_stock",
		forhåndsbestilling: "preorder",
		restordre: "backorder",
		// de
		auflager: "in_stock",
		verfügbar: "in_stock",
		nichtauflager: "out_of_stock",
		nichtverfügbar: "out_of_stock",
		ausverkauft: "out_of_stock",
		vorbestellung: "preorder",
		nachbestellung: "backorder",
		// pl
		dostępny: "in_stock",
		tak: "in_stock",
		niedostępny: "out_of_stock",
		brak: "out_of_stock",
		nie: "out_of_stock",
		przedsprzedaż: "preorder",
		// fr
		enstock: "in_stock",
		disponible: "in_stock",
		oui: "in_stock",
		rupturedestock: "out_of_stock",
		indisponible: "out_of_stock",
		non: "out_of_stock",
		précommande: "preorder",
	} satisfies Record<string, StockStatus>),
);

const NOISE = /[\s_.-]/g;

export function coerceStock(
	input: string | number | boolean | null | undefined,
): StockStatus {
	if (input === null || input === undefined) return "unknown";
	if (typeof input === "boolean") return input ? "in_stock" : "out_of_stock";
	if (typeof input === "number") {
		if (!Number.isFinite(input)) return "unknown";
		return input > 0 ? "in_stock" : "out_of_stock";
	}

	// Read before the noise strip, which drops grouping and sign: "1 234" would read as "1234", "-3" as 3.
	const trimmed = input.trim();
	const quantity = coerceInt(trimmed);
	if (quantity !== undefined) return quantity > 0 ? "in_stock" : "out_of_stock";

	const key = trimmed.replace(NOISE, "").toLowerCase();
	if (!key) return "unknown";
	// A Map, not an object: `["constructor"]` on a plain object hands back a function.
	return WORDS.get(key) ?? "unknown";
}
