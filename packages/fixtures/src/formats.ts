import type { Row } from "./fields.ts";
import type { Schema } from "./schema.ts";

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
  const names = schema.map((f) => f.name);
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

export function serializer(format: FormatName, schema: Schema, delimiter?: string): Serializer {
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
        row: (row) => JSON.stringify(row) + "\n",
        brokenRow: (row) => `{"id":"${first(row)}","price":}\n`,
      };

    case "json":
      return {
        contentType: "application/json; charset=utf-8",
        ext: "json",
        head: () => '{"items":[',
        row: (row, i) => (i === 0 ? "" : ",") + JSON.stringify(row),
        tail: () => "]}",
        brokenRow: (row, i) => (i === 0 ? "" : ",") + `{"id":"${first(row)}",}`,
      };

    case "xml":
      return {
        contentType: "application/xml; charset=utf-8",
        ext: "xml",
        head: () => '<?xml version="1.0" encoding="UTF-8"?>\n<feed>\n',
        row: (row) =>
          "  <item>" +
          Object.entries(row).map(([k, v]) => `<${k}>${xmlEscape(v)}</${k}>`).join("") +
          "</item>\n",
        tail: () => "</feed>\n",
        // Unclosed <item>: every later element nests inside it, </feed> mismatches.
        brokenRow: (row) => `  <item><id>${xmlEscape(first(row))}</id><title>dangling\n`,
      };
  }
  throw new Error(`unknown format: ${format}`);
}

export const FORMATS: FormatName[] = ["csv", "tsv", "psv", "dsv", "jsonl", "json", "xml"];
