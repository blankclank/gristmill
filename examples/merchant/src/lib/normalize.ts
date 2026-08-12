// Feed row -> Product. Reading a value lives here, judging one lives in the schema.
//
// The importer this came from validated then mapped, so its rejections named the source
// element (`g:price`); here they name the field it failed to become (`priceAmount`).
// `ctx.count` gives the element back, and is the only way to see a read that lost
// something and validated anyway.

import type { Ctx } from "gristmill";
import {
	coerceDate,
	coerceMoney,
	coerceStock,
	exponentOf,
} from "gristmill/coerce";
import type { XmlNode } from "gristmill/parsers";
import type { ATTRIBUTES, ImportInformation } from "./product.ts";

/** An XML value is a string, a node with attributes and `#text`, or a repeat of either. */
const text = (v: unknown): string | undefined => {
	if (typeof v === "string") return v || undefined;
	if (Array.isArray(v)) return text(v[0]);
	if (v && typeof v === "object") return text((v as XmlNode)["#text"]);
	return undefined;
};

const list = (v: unknown): string[] =>
	(Array.isArray(v) ? v : [v]).map(text).filter((s) => s !== undefined);

/** The named entities a product feed carries, plus every numeric reference. */
const NAMED: Record<string, string> = {
	amp: "&",
	lt: "<",
	gt: ">",
	quot: '"',
	apos: "'",
	nbsp: " ",
	aring: "å",
	aelig: "æ",
	oslash: "ø",
	auml: "ä",
	ouml: "ö",
	uuml: "ü",
	eacute: "é",
	egrave: "è",
	ccedil: "ç",
	szlig: "ß",
	deg: "°",
	hellip: "…",
	ndash: "–",
	mdash: "—",
	trade: "™",
	reg: "®",
	copy: "©",
	euro: "€",
	pound: "£",
	yen: "¥",
	cent: "¢",
	times: "×",
	middot: "·",
};

const decode = (s: string): string =>
	!s.includes("&")
		? s
		: s.replace(
				/&(#x?[0-9a-fA-F]+|[a-zA-Z][a-zA-Z0-9]*);/g,
				(whole, body: string) => {
					// `hasOwn`: a bare lookup finds `&constructor;` on Object.prototype.
					if (body[0] !== "#")
						return Object.hasOwn(NAMED, body) ? NAMED[body]! : whole;
					const code =
						body[1] === "x" || body[1] === "X"
							? parseInt(body.slice(2), 16)
							: parseInt(body.slice(1), 10);
					// Lone surrogates and out-of-range code points throw out of fromCodePoint, and a throw
					// here leaves `normalize` — which aborts the run rather than rejecting the row.
					const legal =
						code >= 0 &&
						code <= 0x10ffff &&
						!(code >= 0xd800 && code <= 0xdfff);
					return legal ? String.fromCodePoint(code) : whole;
				},
			);

/** A merchant's own markup, flattened. Long values are truncated, never rejected for length. */
const clean = (v: unknown, max: number): string | null => {
	const raw = text(v);
	if (raw === undefined) return null;
	const decoded = decode(raw);
	const stripped = decoded.includes("<")
		? decoded
				.replace(/<(script|style)\b[^>]*>[\s\S]*?<\/\1>/gi, "")
				.replace(/<[^>]*>/g, " ")
		: decoded;
	// `\s` covers NBSP and its narrow form, so the collapse handles them too.
	const out = stripped.replace(/\s+/g, " ").trim();
	return out === "" ? null : out.slice(0, max);
};

/** `coerceMoney` answers in minor units; the importer carries major. */
const price = (v: unknown): { amount?: number; currency?: string } => {
	const money = coerceMoney(text(v));
	if (money === null) return {};
	return {
		amount: money.minor / 10 ** exponentOf(money.currency),
		currency: money.currency,
	};
};

/** Anything before this is a placeholder rather than a window. */
const YEAR_1900 = Date.UTC(1900, 0, 1);

/**
 * `2026-01-01T00:00Z/2026-02-01T00:00Z`. Absent or unparseable means in effect.
 *
 * Halves separately: `coerceDate` reads a whole "start / end" window as its start. And
 * `coerceDate` rather than `new Date`, which off ISO 8601 is implementation-defined and
 * reads a zoneless timestamp in the host's zone — see gristmill/coerce (date.ts).
 */
function isSalePriceDateInEffect(date: string | null): boolean {
	if (!date) return true;
	const [start, end] = date.split("/");
	const from = start === undefined ? undefined : coerceDate(start);
	const to = end === undefined ? undefined : coerceDate(end);
	if (from === undefined || to === undefined) return true;
	if (from < YEAR_1900 || to < YEAR_1900) return true;
	const now = Date.now();
	return !(now < from || now > to);
}

/** Synonyms the feeds actually send. An unrecognised gender is dropped, not a rejection. */
const GENDERS = new Map(
	Object.entries({
		male: "male",
		men: "male",
		mand: "male",
		man: "male",
		herre: "male",
		female: "female",
		women: "female",
		kvinde: "female",
		woman: "female",
		dame: "female",
		unisex: "unisex",
		kids: "kids",
		child: "kids",
		children: "kids",
		kid: "kids",
		børn: "kids",
		baby: "kids",
		babies: "kids",
		infant: "kids",
		infants: "kids",
		newborn: "kids",
		newborns: "kids",
		toddler: "kids",
		toddlers: "kids",
		girls: "girls",
		girl: "girls",
		pige: "girls",
		boys: "boys",
		boy: "boys",
		dreng: "boys",
	}),
);

const gender = (v: unknown): string | null => {
	const raw = clean(v, 255);
	return raw === null
		? null
		: (GENDERS.get(raw.toLowerCase().replace(/\\?"/g, "").trim()) ?? null);
};

type Attribute = { type: (typeof ATTRIBUTES)[number]; value: string };

const attribute = (
	type: Attribute["type"],
	value: string | null,
): Attribute[] => (value ? [{ type, value }] : []);

/** A tilde is how more than one feed writes a category separator. */
const attributeValue = (v: unknown): string | null =>
	clean(v, 255)?.replaceAll("~", " ").trim() || null;

const lower = (v: unknown): string | null =>
	text(v)?.toLowerCase().trim() ?? null;

/** Google allows one `<shipping>` per country, and the feed's own record says which is ours. */
const shipmentTo = (v: unknown, countryCode: string): XmlNode | undefined => {
	const all = (Array.isArray(v) ? v : [v]).filter(
		(s): s is XmlNode => !!s && typeof s === "object",
	);
	return (
		all.find((s) => text(s["g:country"] ?? s.country) === countryCode) ?? all[0]
	);
};

/** Keys keep their `g:` prefix; the unprefixed ones are the Atom and RSS 1.0 alternates. */
export const googleMerchantProduct =
	(info: ImportInformation) => (row: XmlNode, ctx: Ctx) => {
		const at = (name: string, ...alternates: string[]) =>
			[row[`g:${name}`], ...alternates.map((a) => row[a])].find(
				(v) => text(v) !== undefined,
			);

		// `at` skips a wrapper — it has no `#text` to find — so containers are read whole.
		const node = (name: string, ...alternates: string[]) =>
			[row[`g:${name}`], ...alternates.map((a) => row[a])].find(
				(v) => v !== undefined && v !== "",
			);

		/** Sent and unreadable. Absent is not the same thing, and `at` only answers when there is text. */
		const unread = (name: string, sent: unknown, read: unknown) => {
			if (sent !== undefined && (read === undefined || read === null))
				ctx.count(name);
		};

		const sent = {
			price: at("price"),
			salePrice: at("sale_price"),
			availability: at("availability"),
			gender: at("gender"),
		};

		const regular = price(sent.price);
		const onSale = price(sent.salePrice);
		// Not `lower`: ISO 8601 spells `T` and `Z` in upper case, and the gate is case-sensitive.
		const inEffect = isSalePriceDateInEffect(
			text(at("sale_price_effective_date")) ?? null,
		);
		// A sale price in effect *is* the price, which is what the importer publishes.
		const sale =
			onSale.amount !== undefined && onSale.currency !== undefined && inEffect;
		const paid = sale ? onSale : regular;

		unread("g:price unreadable", sent.price, regular.amount);
		// Nullable downstream, so this one disappears without a rejection to name it.
		unread("g:sale_price unreadable", sent.salePrice, onSale.amount);

		const ship = shipmentTo(node("shipping", "shipping"), info.countryCode);
		const shipping = price(ship?.["g:price"] ?? ship?.price);

		const link = node("link", "link");
		const adult = lower(at("adult"));

		const title = clean(at("title", "title"), 500);
		// At the limit rather than over it: `clean` has already cut, so the pre-cut length is gone.
		if (title?.length === 500) ctx.count("title truncated");

		// `unknown` is what a synonym nobody recognises reads as, and the schema accepts it.
		const stock = coerceStock(text(sent.availability));
		unread(
			"g:availability unrecognised",
			sent.availability,
			stock === "unknown" ? null : stock,
		);

		const sex = gender(sent.gender);
		unread("g:gender dropped", sent.gender, sex);

		return {
			title,
			originalUrl: text(link) ?? text((link as XmlNode | undefined)?.["@href"]),
			// Whole, not through `at`: a damaged first entry would take every later one down.
			imageUrls: [
				text(at("image_link")),
				...list(row["g:additional_image_link"] ?? row.additional_image_link),
			].filter((url) => url !== undefined),

			priceAmount: paid.amount,
			priceCurrency: paid.currency,
			salePriceAmount: sale ? onSale.amount : null,
			shippingPriceAmount: shipping.amount ?? null,

			stockStatus: stock,
			availabilityDate: text(at("availability_date")) ?? null,

			description: clean(at("description", "description", "summary"), 5000),
			brand: clean(at("brand"), 255),
			condition: lower(at("condition")),
			ageGroup: lower(at("age_group")),

			identifiers: {
				gtin: text(at("gtin"))?.trim().slice(0, 100) ?? null,
				mpn: clean(at("mpn"), 100),
				itemGroupId: clean(at("item_group_id"), 100),
			},

			attributes: [
				...attribute(
					"google_category",
					attributeValue(at("google_product_category")),
				),
				...attribute("category", attributeValue(at("product_type"))),
				...attribute("color", attributeValue(at("color"))),
				...attribute("gender", sex),
				...attribute("size", attributeValue(at("size"))),
				...attribute("size_system", attributeValue(at("size_system"))),
				...attribute("size_type", attributeValue(at("size_type"))),
				...attribute("material", attributeValue(at("material"))),
				...attribute("pattern", attributeValue(at("pattern"))),
				...attribute("age_group", attributeValue(at("age_group"))),
			],

			feedId: info.feedId,
			isAdult:
				adult === "yes" || adult === "true"
					? true
					: adult
						? false
						: info.isAdult,
		};
	};
