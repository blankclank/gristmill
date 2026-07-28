// "2016-02-24T11:07+0100 / 2016-02-29T23:07+0100" -> 1456308420000.
//
// Returns epoch milliseconds rather than a Date: one number per row instead of
// one object, and it sorts and compares without unwrapping. Never throws.
//
// `Date.parse` alone is not enough on two counts. It is implementation-defined
// for anything that isn't ISO 8601 — "March 5 2024" parses on JavaScriptCore and
// may not elsewhere — so the input is gated to ISO shapes first. And a timestamp
// with no zone ("2024-01-15T10:00:00") is read as *local* time, which makes the
// same feed import differently depending on where the importer runs.

/** ISO 8601 date, optionally with a time and optionally with a zone. */
const ISO =
  /^(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(Z|[+-]\d{2}:?\d{2})?)?$/;

const EPOCH_SECONDS = /^\d{10}$/;
const EPOCH_MILLIS = /^\d{13}$/;

export function coerceDate(input: string | number | null | undefined): number | undefined {
  if (input === null || input === undefined) return undefined;
  // A number goes down the same path as its digits would: 1750000000 is seconds
  // whether the parser handed it over quoted or not. Deciding the unit from the
  // argument's type instead would put the two 55 years apart.
  const raw = typeof input === "number" ? (Number.isFinite(input) ? String(input) : "") : input;

  // Merchant Center availability windows are "start / end". The start is the
  // date the field means; a caller that needs the window parses both halves.
  const slash = raw.indexOf("/");
  const s = (slash === -1 ? raw : raw.slice(0, slash)).trim();
  if (!s) return undefined;

  if (EPOCH_MILLIS.test(s)) return Number(s);
  if (EPOCH_SECONDS.test(s)) return Number(s) * 1000;

  const m = ISO.exec(s);
  if (!m) return undefined;

  const [, day, time, zone] = m;
  // No time is midnight UTC, and no zone means UTC — never the host's zone.
  const ms = Date.parse(time ? `${day}T${time}${zone ?? "Z"}` : `${day}T00:00:00Z`);
  return Number.isNaN(ms) ? undefined : ms;
}
