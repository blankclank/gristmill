// "2016-02-24T11:07+0100 / 2016-02-29T23:07+0100" -> 1456308420000. Epoch ms, not
// a Date: one number per row, and never throws.
//
// `Date.parse` alone fails twice over: it is implementation-defined off ISO 8601,
// so input is gated to ISO shapes first, and a zoneless timestamp reads as *local*
// time — the same feed would import differently per host.

/** ISO 8601 date, optionally with a time and optionally with a zone. */
const ISO =
  /^(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)(Z|[+-]\d{2}:?\d{2})?)?$/;

const EPOCH_SECONDS = /^\d{10}$/;
const EPOCH_MILLIS = /^\d{13}$/;

export function coerceDate(input: string | number | null | undefined): number | undefined {
  if (input === null || input === undefined) return undefined;
  // A number takes the same path as its digits: deciding the unit from the
  // argument's type would put quoted and unquoted 55 years apart.
  const raw = typeof input === "number" ? (Number.isFinite(input) ? String(input) : "") : input;

  // Merchant Center availability windows are "start / end"; the start is the
  // date the field means.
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
