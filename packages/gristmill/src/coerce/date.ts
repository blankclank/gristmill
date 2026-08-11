// "2016-02-24T11:07+0100 / ..." -> epoch ms. Never throws.
//
// Input is gated to ISO shapes first: `Date.parse` is implementation-defined off
// ISO 8601, and reads a zoneless timestamp as local time.

/** ISO 8601 date, optionally with a time and optionally with a zone. */
const ISO =
	/^(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(Z|[+-]\d{2}:?\d{2})?)?$/;

const EPOCH_SECONDS = /^\d{10}$/;
const EPOCH_MILLIS = /^\d{13}$/;

export function coerceDate(
	input: string | number | null | undefined,
): number | undefined {
	if (input === null || input === undefined) return undefined;
	// A number takes the same path as its digits: a type-driven unit would put quoted and unquoted 55 years apart.
	const raw =
		typeof input === "number"
			? Number.isFinite(input)
				? String(input)
				: ""
			: input;

	// Merchant Center availability windows are "start / end"; the start is what the field means.
	const slash = raw.indexOf("/");
	const s = (slash === -1 ? raw : raw.slice(0, slash)).trim();
	if (!s) return undefined;

	if (EPOCH_MILLIS.test(s)) return Number(s);
	if (EPOCH_SECONDS.test(s)) return Number(s) * 1000;

	const m = ISO.exec(s);
	if (!m) return undefined;

	const [, day, time, zone] = m;
	// No time is midnight UTC, and no zone means UTC — never the host's zone.
	const ms = Date.parse(
		time ? `${day}T${time}${zone ?? "Z"}` : `${day}T00:00:00Z`,
	);
	return Number.isNaN(ms) ? undefined : ms;
}
