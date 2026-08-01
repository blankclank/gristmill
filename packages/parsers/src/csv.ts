export type Row = Record<string, string>;

export type CsvOptions = {
  delimiter?: string;
  /**
   * Called per unparseable row: input ending inside a quote, or a row past
   * `maxRowChars`. A wrong field count is a data defect, not a parse failure —
   * padded or truncated to the header and left for the schema.
   */
  onSkip?: (raw: string | undefined) => void;
  /**
   * Give up on a row this long and resync at the next newline — one stray quote
   * otherwise makes the rest of the file a single field. Must exceed the
   * largest row the feed can legitimately contain. Default 1 MB.
   */
  maxRowChars?: number;
  /**
   * Any TextDecoder label — `iso-8859-1`, `windows-1252`, `utf-16le`. Default
   * utf-8. Caller-stated on purpose: a transcoded feed's own declaration lies,
   * and an unknown label throws rather than falling back.
   */
  encoding?: string;
};

const QUOTE = 34; // "
const CR = 13;
const LF = 10;

/**
 * Web stream of bytes -> rows, bounded by one row — `maxRowChars` keeps that
 * true when the input says otherwise. Hand-written after `pnpm bench:parsers`;
 * DESIGN.md has the comparison, including why uDSV lost on ragged rows.
 */
export function csvRows(
  bytes: ReadableStream<Uint8Array>,
  opts: CsvOptions = {},
): ReadableStream<Row> {
  const delim = opts.delimiter ?? ",";
  // Rejected, not truncated: a two-character delimiter would parse the whole
  // file wrong and say nothing.
  if (delim.length !== 1) throw new Error(`delimiter must be one character, got: ${delim}`);
  const delimiter = delim.charCodeAt(0);
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  const decoder = new TextDecoder(opts.encoding);

  let buf = "";
  let header: string[] | null = null;
  let fields: string[] = [];
  /** A field was completed and its delimiter or newline has not been read yet. */
  let expectTerminator = false;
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
   * Consume whole fields out of `buf`, returning where the unconsumed tail
   * starts. A field isn't complete until its terminator arrives, so a value
   * split across chunks is held rather than emitted short.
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
        // CRLF and a lone CR are each one terminator; splitting them at a chunk
        // boundary would emit an extra empty row.
        if (c === CR && pos + 1 >= buf.length && !final) return pos;
        expectTerminator = false;
        if (c === delimiter) {
          pos++;
        } else if (c === CR || c === LF) {
          if (c === CR) pos++;
          if (buf.charCodeAt(pos) === LF) pos++;
          emit();
        } else {
          // Junk between a closing quote and its terminator (`"a" ,b`). Real
          // feeds do this; dropping it beats failing the row.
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
        // No BOM handling: TextDecoder strips one for the encoding it was given,
        // including when the bytes straddle a chunk boundary. Stripping U+FEFF
        // again here only ever caught a second BOM.
        buf += decoder.decode(chunk, { stream: true });
        buf = buf.slice(drain(false));

        // One partial row is left. Past the limit, no further input parses it.
        if (buf.length > maxRowChars) {
          opts.onSkip?.(buf.slice(0, 200));
          fields = [];
          expectTerminator = false;
          skipping = true;
          buf = buf.slice(drain(false));
        }
      },
      flush: () => {
        buf += decoder.decode(); // trailing bytes of a split character
        drain(true);
        // A file that does not end in a newline still ends in a row.
        if (fields.length) emit();
      },
    }),
  );
}
