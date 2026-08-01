import { pick, type Row } from "./fields.ts";
import { columnsOf, nest, type Nested, type Schema } from "./schema.ts";

export type FormatName = "csv" | "tsv" | "psv" | "dsv" | "jsonl" | "json" | "xml";

/** `rand` is the row's own stream, so the variant follows from the row index. */
export type Render = (row: Row, index: number, rand: () => number) => string;

export type Serializer = {
  contentType: string;
  ext: string;
  head?: () => string;
  row: (row: Row, index: number) => string;
  tail?: () => string;
  /** Legal but hostile: must decode back to exactly what `row` gives. */
  messyRow?: Render;
  /** Damaged element, intact document — the parser is meant to skip and carry
   *  on. Absent when a format has no recovery to exercise. */
  malformedRow?: Render;
  /** Unrecoverable: a run must not report a clean success. Invalid-but-well-
   *  formed rows are not this — they come from bad() and render through `row`. */
  brokenRow: Render;
};

const first = (row: Row) => Object.values(row)[0] ?? "";

function dsv(schema: Schema, delimiter: string, contentType: string, ext: string): Serializer {
  const names = columnsOf(schema);
  const needsQuote = (v: string) =>
    v.includes(delimiter) || v.includes('"') || v.includes("\n") || v.includes("\r");
  const quoted = (v: string) => `"${v.replaceAll('"', '""')}"`;
  const q = (v: string) => (needsQuote(v) ? quoted(v) : v);

  const cells = (row: Row) => names.map((n) => row[n] ?? "");
  const line = (vs: string[], end = "\n") => vs.join(delimiter) + end;
  const at = (vs: string[], rand: () => number, f: (v: string) => string) => {
    const i = Math.floor(rand() * vs.length);
    return vs.map((v, j) => (j === i ? f(v) : q(v)));
  };

  return {
    contentType,
    ext,
    head: () => names.join(delimiter) + "\n",
    row: (row) => line(cells(row).map(q)),

    messyRow: (row, _i, rand) =>
      pick(rand, [
        () => line(cells(row).map(quoted)),
        () => line(cells(row).map(q), "\r\n"),
        () => line(cells(row).map(quoted), "\r\n"),
      ])(),

    malformedRow: (row, _i, rand) => {
      const vs = cells(row);
      return pick(rand, [
        () => line(vs.slice(0, Math.max(1, vs.length - 2)).map(q)),
        () => line([...vs.map(q), "extra", "extra"]),
        () => line(at(vs, rand, (v) => `${v}${delimiter}shifted`)),
        () => line(at(vs, rand, (v) => `${quoted(v)}junk`)),
        () => line([...vs.map(q), ""]),
        // A lone CR is a terminator of its own, so one row arrives as two.
        () => `${q(vs[0] ?? "")}\r${vs.slice(1).map(q).join(delimiter)}\n`,
      ])();
    },

    // csvRows never throws, so the damage here is lost rows: an unterminated
    // quote is the one defect that eats what follows it.
    brokenRow: (row, _i, rand) =>
      pick(rand, [
        () => `${first(row)}${delimiter}"unterminated\n`,
        () => `${cells(row).map(q).join(delimiter)}${delimiter}"\n`,
      ])(),
  };
}

const xmlEscape = (v: string) =>
  v.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

/** Alternating decimal and hex, so both branches of the parser's decoder run. */
const charRefs = (v: string) =>
  [...v]
    .map((c, i) =>
      i % 2 ? `&#x${c.codePointAt(0)!.toString(16)};` : `&#${c.codePointAt(0)};`,
    )
    .join("");

/** `]]>` inside the payload would close it early; no generated value has one. */
const cdata = (v: string) => (v.includes("]]>") ? xmlEscape(v) : `<![CDATA[${v}]]>`);

type XmlStyle = {
  leaf?: (v: string) => string;
  /** Emitted before every child: indentation, a comment, an instruction. */
  between?: string;
  selfClose?: boolean;
  reverse?: boolean;
};

/**
 * A dotted name is a sub-element, a counted field is the same tag repeated, and
 * `ns` prefixes every name the way Merchant Center does — without declaring the
 * namespace, because that is what real feeds do.
 */
function xmlBody(node: Nested, ns: string, style: XmlStyle = {}): string {
  const { leaf = xmlEscape, between = "", selfClose = false, reverse = false } = style;
  const entries = Object.entries(node);
  if (reverse) entries.reverse();

  let out = "";
  for (const [key, value] of entries) {
    const tag = ns ? `${ns}:${key}` : key;
    const one = (v: string) =>
      selfClose && v === "" ? `<${tag}/>` : `<${tag}>${leaf(v)}</${tag}>`;

    if (typeof value === "string") out += between + one(value);
    else if (Array.isArray(value)) {
      for (const v of value) out += between + one(v);
    } else out += `${between}<${tag}>${xmlBody(value, ns, style)}</${tag}>`;
  }
  return out;
}

export function serializer(
  format: FormatName,
  schema: Schema,
  delimiter?: string,
  ns = "",
): Serializer {
  switch (format) {
    case "csv":
      return dsv(schema, delimiter ?? ",", "text/csv; charset=utf-8", "csv");
    case "tsv":
      return dsv(schema, delimiter ?? "\t", "text/tab-separated-values; charset=utf-8", "tsv");
    case "psv":
      return dsv(schema, delimiter ?? "|", "text/plain; charset=utf-8", "psv");
    case "dsv":
      if (!delimiter) throw new Error("format=dsv requires a delimiter");
      return dsv(schema, delimiter, "text/plain; charset=utf-8", "dsv");

    case "jsonl":
      return {
        contentType: "application/x-ndjson; charset=utf-8",
        ext: "jsonl",
        row: (row) => JSON.stringify(nest(schema, row)) + "\n",
        messyRow: (row, _i, rand) => jsonMessy(schema, row, rand, false) + "\n",
        malformedRow: (row, _i, rand) => jsonMalformed(row, rand) + "\n",
        brokenRow: (row, _i, rand) => jsonBroken(row, rand) + "\n",
      };

    case "json": {
      const sep = (i: number) => (i === 0 ? "" : ",");
      return {
        contentType: "application/json; charset=utf-8",
        ext: "json",
        head: () => '{"items":[',
        row: (row, i) => sep(i) + JSON.stringify(nest(schema, row)),
        tail: () => "]}",
        messyRow: (row, i, rand) => sep(i) + jsonMessy(schema, row, rand, true),
        malformedRow: (row, i, rand) => sep(i) + jsonMalformed(row, rand),
        brokenRow: (row, i, rand) => sep(i) + jsonBroken(row, rand),
      };
    }

    case "xml": {
      const tag = (name: string) => (ns ? `${ns}:${name}` : name);
      const item = (body: string) => `  <${tag("item")}>${body}</${tag("item")}>\n`;
      const body = (row: Row, style?: XmlStyle) => xmlBody(nest(schema, row), ns, style);

      return {
        contentType: "application/xml; charset=utf-8",
        ext: "xml",
        head: () => '<?xml version="1.0" encoding="UTF-8"?>\n<feed>\n',
        row: (row) => item(body(row)),
        tail: () => "</feed>\n",

        // All legal, all decoding to the same row: text is trimmed and
        // indentation never becomes a value.
        messyRow: (row, _i, rand) =>
          item(
            pick(rand, [
              () => body(row, { leaf: cdata }),
              () => body(row, { leaf: charRefs }),
              () => `${body(row, { between: "\n    ", selfClose: true })}\n  `,
              () => body(row, { between: "<!-- a comment, & an escape -->" }),
              () => body(row, { between: '<?sort by="id"?>' }),
              () => body(row, { reverse: true }),
            ])(),
          ),

        // No malformedRow: xmlRows has no skip path, so a damaged element can
        // only be fatal.
        brokenRow: (row, _i, rand) => {
          const id = xmlEscape(first(row));
          return pick(rand, [
            () => `  <${tag("item")}><${tag("id")}>${id}</${tag("id")}><${tag("title")}>dangling\n`,
            () => `  <${tag("item")}><${tag("id")}>${id}</${tag("title")}></${tag("item")}>\n`,
            () => `  <${tag("item")}><${tag("id")}>${id}</${tag("id")}></${tag("item")}></${tag("item")}>\n`,
            () => `  <${tag("item")}><${tag("id")}>a < b</${tag("id")}></${tag("item")}>\n`,
            () => `  <${tag("item")} index=3><${tag("id")}>${id}</${tag("id")}></${tag("item")}>\n`,
            () => `  <${tag("item")}><!-- never terminated <${tag("id")}>${id}\n`,
          ])();
        },
      };
    }
    default:
      throw new Error(`unknown format: ${String(format)}`);
  }
}

/** Compact input only: escaping a pretty-printed layout would put an escape
 *  sequence outside a string and stop being JSON. */
const asciiOnly = (s: string) =>
  s.replace(/[^\x20-\x7E]/g, (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`);

const reverseKeys = (v: Nested): Nested =>
  Object.fromEntries(
    Object.entries(v)
      .reverse()
      .map(([k, x]) => [k, x && typeof x === "object" && !Array.isArray(x) ? reverseKeys(x) : x]),
  );

/** `indent` is for `json` only: NDJSON is one object per line, so a wrapped
 *  jsonl element would stop being the format rather than stress it. */
function jsonMessy(schema: Schema, row: Row, rand: () => number, indent: boolean): string {
  const o = nest(schema, row);
  const compact = [
    () => asciiOnly(JSON.stringify(o)),
    () => JSON.stringify(reverseKeys(o)),
    () => asciiOnly(JSON.stringify(reverseKeys(o))),
  ];
  return pick(rand, indent
    ? [...compact, () => JSON.stringify(o, null, "\t"), () => JSON.stringify(reverseKeys(o), null, 2)]
    : compact,
  )();
}

/** Brace-balanced, so the scanner stays positioned and the next element parses. */
function jsonMalformed(row: Row, rand: () => number): string {
  const id = JSON.stringify(first(row));
  return pick(rand, [
    () => `{"id":${id},}`,
    () => `{id:${id}}`,
    () => `{'id':'${first(row).replaceAll("'", "")}'}`,
    () => `{"id":${id},"stock":NaN}`,
    () => `{"id":${id},"stock":undefined}`,
    // Valid JSON, wrong shape — skipped as a non-object, not as a parse failure.
    () => JSON.stringify(`${first(row)} was here`),
    () => "null",
    () => `[${id},1]`,
    () => `{"id":${id},,"stock":1}`,
  ])();
}

/** Nesting that never closes: JSON has no landmark to resync to. */
function jsonBroken(row: Row, rand: () => number): string {
  const id = JSON.stringify(first(row));
  return pick(rand, [
    () => `{"id":${id},"o":{`,
    () => `{"id":${id},"s":"never closed`,
    () => `{"id":${id},"a":[`,
  ])();
}

export const FORMATS: FormatName[] = ["csv", "tsv", "psv", "dsv", "jsonl", "json", "xml"];
export const isFormat = (s: string): s is FormatName => (FORMATS as string[]).includes(s);
