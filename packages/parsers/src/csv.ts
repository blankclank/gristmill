export type Row = Record<string, string>;

export type CsvOptions = {
  delimiter?: string;
  /**
   * Called per row that could not be parsed: end of input inside an
   * unterminated quote, or a row that ran past `maxRowChars`. A row with the
   * wrong number of fields is a data defect, not a parse failure: it is
   * emitted, padded or truncated to the header, and left for the schema.
   */
  onSkip?: (raw: string | undefined) => void;
  /**
   * Give up on a row this long and resync at the next newline. One stray quote
   * otherwise makes the rest of the file a single field, and the whole point of
   * this pipeline is that a 40 GB feed costs the same memory as a 40 MB one.
   * Must exceed the largest row the feed can legitimately contain. Default 1 MB.
   */
  maxRowChars?: number;
};

const QUOTE = 34; // "
const CR = 13;
const LF = 10;

/**
 * Web stream of bytes -> rows, in memory bounded by one row — `maxRowChars` is
 * what keeps that true when the input says otherwise.
 *
 * Hand-written after packages/bench/src/parsers.ts measured the streaming
 * alternatives on JavaScriptCore with 64 KB chunks:
 *
 *   uDSV        2,132k rows/s   570 MB/s
 *   this        1,137k rows/s   304 MB/s
 *   csv-parse     144k rows/s    38 MB/s
 *
 * csv-parse, which this replaces, is 7.9x slower than the code below — the
 * published benchmarks that rate it competitive are all V8. uDSV is faster
 * still and was rejected on correctness: given a header of three columns and a
 * short row, it merges that row with the next one rather than padding it
 * (`1,ok` + `2,ok,9.99` came back as a single record with `title: "ok\n2"`).
 * Ragged rows are routine in affiliate feeds, and silently fusing two products
 * into one is worse than any throughput number is good.
 *
 * The speed is all in the scanning strategy: find the next delimiter or newline
 * and slice between them, and only walk character by character inside a quoted
 * field, which most fields are not.
 */
export function csvRows(
  bytes: ReadableStream<Uint8Array>,
  opts: CsvOptions = {},
): ReadableStream<Row> {
  const delim = opts.delimiter ?? ",";
  // Rejected rather than truncated to its first character: a two-character
  // delimiter would otherwise parse the whole file wrong and say nothing.
  if (delim.length !== 1) throw new Error(`delimiter must be one character, got: ${delim}`);
  const delimiter = delim.charCodeAt(0);
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  const decoder = new TextDecoder();

  let buf = "";
  let header: string[] | null = null;
  let fields: string[] = [];
  /** A field was completed and its delimiter or newline has not been read yet. */
  let expectTerminator = false;
  let first = true;
  /** Abandoned a row; drop input until the next newline. */
  let skipping = false;

  let controller!: TransformStreamDefaultController<Row>;

  const emit = () => {
    // A blank line is whitespace, not a row of empty columns.
    if (fields.length === 1 && fields[0] === "") {
      fields = [];
      return;
    }
    if (!header) {
      header = fields;
      fields = [];
      return;
    }
    const row: Row = {};
    // Short rows pad, long rows truncate. Neither borrows from the next line.
    for (let i = 0; i < header.length; i++) row[header[i]!] = fields[i] ?? "";
    fields = [];
    controller.enqueue(row);
  };

  /**
   * Consume whole fields out of `buf`. Returns where the unconsumed tail starts:
   * a field is never completed until its terminator has been seen, so a value
   * split across two chunks is held rather than emitted short.
   */
  const drain = (final: boolean): number => {
    let pos = 0;

    if (skipping) {
      const nl = buf.indexOf("\n");
      if (nl === -1) return buf.length; // still inside the abandoned row
      skipping = false;
      pos = nl + 1;
    }

    for (;;) {
      if (expectTerminator) {
        if (pos >= buf.length) return pos;
        const c = buf.charCodeAt(pos);
        // A trailing CR is ambiguous too: CRLF is one terminator, a lone CR is
        // also one, and splitting them would emit an extra empty row.
        if (c === CR && pos + 1 >= buf.length && !final) return pos;
        expectTerminator = false;
        if (c === delimiter) {
          pos++;
        } else if (c === CR || c === LF) {
          if (c === CR) pos++;
          if (buf.charCodeAt(pos) === LF) pos++;
          emit();
        } else {
          // Junk between a closing quote and its terminator. Real feeds do this
          // (`"a" ,b`); dropping it beats failing the row.
          pos++;
          expectTerminator = true;
        }
        continue;
      }

      if (pos >= buf.length) return pos;

      let value: string;
      if (buf.charCodeAt(pos) === QUOTE) {
        let at = pos + 1;
        let out = "";
        let closed = false;
        for (;;) {
          const q = buf.indexOf('"', at);
          if (q === -1) break;
          // A quote at the very end is ambiguous: the next chunk decides whether
          // it closes the field or is the first half of an escaped `""`.
          if (q + 1 >= buf.length && !final) return pos;
          if (buf.charCodeAt(q + 1) === QUOTE) {
            out += buf.slice(at, q + 1); // "" is one literal quote
            at = q + 2;
            continue;
          }
          out += buf.slice(at, q);
          at = q + 1;
          closed = true;
          break;
        }
        if (!closed) {
          if (!final) return pos; // the quote may close in the next chunk
          // End of input inside a quote: the rest of the file was one field.
          opts.onSkip?.(buf.slice(pos));
          fields = [];
          return buf.length;
        }
        value = out;
        pos = at;
      } else {
        let at = pos;
        while (at < buf.length) {
          const c = buf.charCodeAt(at);
          if (c === delimiter || c === CR || c === LF) break;
          at++;
        }
        if (at === buf.length && !final) return pos; // terminator not seen yet
        value = buf.slice(pos, at);
        pos = at;
      }

      fields.push(value);
      expectTerminator = true;
    }
  };

  return bytes.pipeThrough(
    new TransformStream<Uint8Array, Row>({
      start: (c) => {
        controller = c;
      },
      transform: (chunk) => {
        buf += decoder.decode(chunk, { stream: true });
        // Checked against the buffer, not the chunk: an empty first chunk is
        // legal, and testing that one would leave the BOM in the first header.
        if (first && buf.length > 0) {
          first = false;
          if (buf.charCodeAt(0) === 0xfeff) buf = buf.slice(1);
        }
        buf = buf.slice(drain(false));

        // What is left is one partial row. If it has outgrown the limit, no
        // amount of further input will make it parse — an unterminated quote
        // swallows the rest of the file otherwise.
        if (buf.length > maxRowChars) {
          opts.onSkip?.(buf.slice(0, 200));
          fields = [];
          expectTerminator = false;
          skipping = true;
          buf = buf.slice(drain(false));
        }
      },
      flush: () => {
        drain(true);
        // A file that does not end in a newline still ends in a row.
        if (fields.length) emit();
      },
    }),
  );
}
