export type Row = Record<string, string>;

export type CsvOptions = {
  delimiter?: string;
  /**
   * Called per unparseable row. A wrong field count is a data defect, not a
   * parse failure — padded or truncated to the header and left for the schema.
   */
  onSkip?: (raw: string | undefined) => void;
  /**
   * Give up on a row this long and resync at the next newline — one stray quote
   * otherwise makes the rest of the file a single field. Default 1 MB.
   */
  maxRowChars?: number;
  /** Any TextDecoder label. Default utf-8; an unknown label throws, never falls back. */
  encoding?: string;
};

const QUOTE = 34;
const CR = 13;
const LF = 10;

/**
 * Bytes -> rows, bounded by one row. Hand-written after `pnpm bench:parsers`;
 * DESIGN.md has the comparison, including why uDSV lost on ragged rows.
 */
export function csvRows(
  bytes: ReadableStream<Uint8Array>,
  opts: CsvOptions = {},
): ReadableStream<Row> {
  const delim = opts.delimiter ?? ",";
  if (delim.length !== 1) throw new Error(`delimiter must be one character, got: ${delim}`);
  const delimiter = delim.charCodeAt(0);
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  const decoder = new TextDecoder(opts.encoding);

  let buf = "";
  let header: string[] | null = null;
  let fields: string[] = [];
  /** A field completed, its delimiter or newline not read yet. */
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
   * starts. A value split across chunks is held rather than emitted short.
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
        // CRLF and a lone CR are each one terminator.
        if (c === CR && pos + 1 >= buf.length && !final) return pos;
        expectTerminator = false;
        if (c === delimiter) {
          pos++;
        } else if (c === CR || c === LF) {
          if (c === CR) pos++;
          if (buf.charCodeAt(pos) === LF) pos++;
          emit();
        } else {
          // Junk between a closing quote and its terminator (`"a" ,b`).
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
          // Ambiguous: the next chunk decides whether it closes the field or is
          // the first half of an escaped `""`.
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
        // No BOM handling: TextDecoder already strips one, chunk-straddling included.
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
