import type { Row } from "./fields.ts";
import { columnsOf, nest, type Nested, type Schema } from "./schema.ts";

export type FormatName = "csv" | "tsv" | "psv" | "dsv" | "jsonl" | "json" | "xml";

export type Serializer = {
  contentType: string;
  ext: string;
  head?: () => string;
  row: (row: Row, index: number) => string;
  tail?: () => string;
  /**
   * Structurally corrupt: unclosed tag, unterminated quote. Poisons everything
   * after it. Exercises the fatal-parse path, not the per-row reject path.
   *
   * Invalid-but-well-formed rows are not here — those come from the field
   * registry's bad() values and render through `row` like anything else.
   */
  brokenRow: (row: Row, index: number) => string;
};

const first = (row: Row) => Object.values(row)[0] ?? "";

function dsv(schema: Schema, delimiter: string, contentType: string, ext: string): Serializer {
  // Flat by definition: a dotted name stays a literal column name and a repeat
  // becomes `name_0..n-1`, which is what a real CSV export of a nested feed is.
  const names = columnsOf(schema);
  const q = (v: string) =>
    v.includes(delimiter) || v.includes('"') || v.includes("\n") || v.includes("\r")
      ? `"${v.replaceAll('"', '""')}"`
      : v;
  return {
    contentType,
    ext,
    head: () => names.join(delimiter) + "\n",
    row: (row) => names.map((n) => q(row[n] ?? "")).join(delimiter) + "\n",
    // Unterminated quote — swallows every following line.
    brokenRow: (row) => `${first(row)}${delimiter}"broken${delimiter}oops\n`,
  };
}

const xmlEscape = (v: string) =>
  v.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

/**
 * Nested row -> elements. A dotted name is a sub-element, a counted field is
 * the same tag repeated, and `ns` prefixes every name the way Merchant Center
 * puts `g:` on everything — deliberately without declaring the namespace,
 * because that is what real feeds do.
 */
function xmlBody(node: Nested, ns: string): string {
  let out = "";
  for (const [key, value] of Object.entries(node)) {
    const tag = ns ? `${ns}:${key}` : key;
    if (typeof value === "string") out += `<${tag}>${xmlEscape(value)}</${tag}>`;
    else if (Array.isArray(value)) {
      for (const v of value) out += `<${tag}>${xmlEscape(v)}</${tag}>`;
    } else out += `<${tag}>${xmlBody(value, ns)}</${tag}>`;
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
        brokenRow: (row) => `{"id":"${first(row)}","price":}\n`,
      };

    case "json":
      return {
        contentType: "application/json; charset=utf-8",
        ext: "json",
        head: () => '{"items":[',
        row: (row, i) => (i === 0 ? "" : ",") + JSON.stringify(nest(schema, row)),
        tail: () => "]}",
        brokenRow: (row, i) => (i === 0 ? "" : ",") + `{"id":"${first(row)}",}`,
      };

    case "xml": {
      const tag = (name: string) => (ns ? `${ns}:${name}` : name);
      return {
        contentType: "application/xml; charset=utf-8",
        ext: "xml",
        head: () => '<?xml version="1.0" encoding="UTF-8"?>\n<feed>\n',
        row: (row) => `  <${tag("item")}>${xmlBody(nest(schema, row), ns)}</${tag("item")}>\n`,
        tail: () => "</feed>\n",
        // Unclosed <item>: every later element nests inside it, </feed> mismatches.
        brokenRow: (row) =>
          `  <${tag("item")}><${tag("id")}>${xmlEscape(first(row))}</${tag("id")}><${tag("title")}>dangling\n`,
      };
    }
  }
  throw new Error(`unknown format: ${format}`);
}

export const FORMATS: FormatName[] = ["csv", "tsv", "psv", "dsv", "jsonl", "json", "xml"];
