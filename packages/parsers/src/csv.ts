import { parse } from "csv-parse/stream";

export type Row = Record<string, string>;

export type CsvOptions = {
  delimiter?: string;
  /**
   * Called per unparseable row. Skipped rows must be counted, not silently
   * dropped — "reject, count, move on" needs the count.
   */
  onSkip?: (raw: string | undefined) => void;
};

/**
 * Web stream of bytes -> rows. csv-parse because it stays flat on 5M+ rows
 * where PapaParse buffers, and because quoted delimiters and embedded newlines
 * (both of which the fixtures emit) kill every naive split.
 *
 * `csv-parse/stream` is a real TransformStream, so this is web streams the whole
 * way and backpressure reaches the socket by itself.
 */
export function csvRows(
  bytes: ReadableStream<Uint8Array>,
  opts: CsvOptions = {},
): ReadableStream<Row> {
  return bytes.pipeThrough(
    parse({
      columns: true,
      bom: true,
      delimiter: opts.delimiter ?? ",",
      // A ragged row is a data defect, not a reason to abandon the feed.
      relax_column_count: true,
      skip_records_with_error: true,
      on_skip: (_err, raw) => {
        opts.onSkip?.(raw);
        return undefined;
      },
      // csv-parse types the stream API as a bare TransformStream.
    }) as unknown as TransformStream<Uint8Array, Row>,
  );
}
