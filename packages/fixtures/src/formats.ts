import { COLUMNS, type Product } from "./rows.ts";

export type FormatName = "csv" | "tsv" | "psv" | "dsv" | "jsonl" | "json" | "xml";

export type Serializer = {
  contentType: string;
  ext: string;
  head?: () => string;
  row: (p: Product, index: number) => string;
  tail?: () => string;
  /**
   * Invalid row, valid document. Missing/garbage fields — the parser yields it,
   * validation rejects it, the run continues. This is what real feeds look like.
   */
  badRow: (p: Product, index: number) => string;
  /**
   * Structurally corrupt: unclosed tag, unterminated quote. Poisons everything
   * after it. Exercises the fatal-parse path, not the per-row reject path.
   */
  brokenRow: (p: Product, index: number) => string;
};

const values = (p: Product) => COLUMNS.map((c) => p[c]);

function dsv(delimiter: string, contentType: string, ext: string): Serializer {
  const q = (v: string) =>
    v.includes(delimiter) || v.includes('"') || v.includes("\n") || v.includes("\r")
      ? `"${v.replaceAll('"', '""')}"`
      : v;
  return {
    contentType,
    ext,
    head: () => COLUMNS.join(delimiter) + "\n",
    row: (p) => values(p).map(q).join(delimiter) + "\n",
    // Right shape, wrong values — what a real feed defect looks like. Full width,
    // so the garbage lands in the columns it claims to be in.
    badRow: (p) =>
      COLUMNS.map((c) =>
        c === "price" ? "n/a" : c === "stock" ? "TWO" : c === "ean" ? "" : q(p[c]),
      ).join(delimiter) + "\n",
    // Unterminated quote — swallows every following line.
    brokenRow: (p) => `${p.id}${delimiter}"broken${delimiter}${p.title}\n`,
  };
}

const xmlEscape = (v: string) =>
  v.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

const SERIALIZERS: Record<Exclude<FormatName, "dsv">, Serializer> = {
  csv: dsv(",", "text/csv; charset=utf-8", "csv"),
  tsv: dsv("\t", "text/tab-separated-values; charset=utf-8", "tsv"),
  psv: dsv("|", "text/plain; charset=utf-8", "psv"),

  jsonl: {
    contentType: "application/x-ndjson; charset=utf-8",
    ext: "jsonl",
    row: (p) => JSON.stringify(p) + "\n",
    badRow: (p) => JSON.stringify({ id: p.id, price: null, stock: "many" }) + "\n",
    brokenRow: (p) => `{"id":"${p.id}","price":}\n`,
  },

  json: {
    contentType: "application/json; charset=utf-8",
    ext: "json",
    head: () => '{"items":[',
    row: (p, i) => (i === 0 ? "" : ",") + JSON.stringify(p),
    tail: () => "]}",
    badRow: (p, i) => (i === 0 ? "" : ",") + JSON.stringify({ id: p.id, price: null, stock: "many" }),
    brokenRow: (p, i) => (i === 0 ? "" : ",") + `{"id":"${p.id}",}`,
  },

  xml: {
    contentType: "application/xml; charset=utf-8",
    ext: "xml",
    head: () => '<?xml version="1.0" encoding="UTF-8"?>\n<feed>\n',
    row: (p) =>
      "  <item>" +
      COLUMNS.map((c) => `<${c}>${xmlEscape(p[c])}</${c}>`).join("") +
      "</item>\n",
    tail: () => "</feed>\n",
    // Well-formed <item>, garbage content. Document still parses end to end.
    badRow: (p) =>
      `  <item><id>${p.id}</id><price>n/a</price><stock>TWO</stock></item>\n`,
    // Unclosed <item> — every later element nests inside it and </feed> mismatches.
    brokenRow: (p) => `  <item><id>${p.id}</id><title>${xmlEscape(p.title)}\n`,
  },
};

export function serializer(format: FormatName, delimiter?: string): Serializer {
  if (format === "dsv") {
    if (!delimiter) throw new Error("format=dsv requires a delimiter");
    return dsv(delimiter, "text/plain; charset=utf-8", "dsv");
  }
  const s = SERIALIZERS[format];
  if (!s) throw new Error(`unknown format: ${format}`);
  return delimiter && (format === "csv" || format === "tsv" || format === "psv")
    ? dsv(delimiter, s.contentType, s.ext)
    : s;
}

export const FORMATS = Object.keys(SERIALIZERS).concat("dsv") as FormatName[];
