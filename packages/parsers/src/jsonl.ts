import type { JsonRow } from "./json.ts";

export type JsonlOptions = {
  /**
   * Called per unparseable line. A line is a whole record, so a broken one
   * costs exactly itself — the same trade as a bad CSV row.
   */
  onSkip?: (raw: string | undefined) => void;
  /**
   * Give up on a line this long and resync at the next newline. Default 1 MB.
   * Unlike `jsonRows` this *can* resync: a newline is a real landmark here.
   */
  maxRowChars?: number;
  /** Any TextDecoder label. Default utf-8; an unknown label throws, never falls back. */
  encoding?: string;
};

/**
 * Bytes -> rows, bounded by one line. No `path`, no nesting depth, no array:
 * the format's whole grammar is `JSON.parse` per line.
 *
 * Splitting on a newline is safe rather than lucky. RFC 8259 forbids unescaped
 * control characters inside strings, so a literal line break between two quotes
 * is a syntax error and `JSON.stringify` has no way to emit one — the byte that
 * ends a record cannot appear inside one.
 *
 * **A truncated download is undetectable here, and that is accepted.** JSONL has
 * no envelope, so every prefix ending at a line boundary is itself a valid
 * document; a cut mid-line calls `onSkip`, and a cut on a boundary is silent.
 * No parser-level rule fixes that — requiring a trailing newline would reject
 * the feeds that legitimately omit one and still miss the boundary case. The
 * check that works is bytes read against `SourceStat.size`, above the parser.
 */
export function jsonlRows(
  bytes: ReadableStream<Uint8Array>,
  opts: JsonlOptions = {},
): ReadableStream<JsonRow> {
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  const decoder = new TextDecoder(opts.encoding);

  let buf = "";
  /** Abandoned a line; drop input until the next newline. */
  let skipping = false;
  let controller!: TransformStreamDefaultController<JsonRow>;

  const emit = (line: string) => {
    // Trims the `\r` of a CRLF feed too, which JSON would reject.
    const text = line.trim();
    if (text === "") return; // a blank line is whitespace, not an empty row
    let value: unknown;
    try {
      value = JSON.parse(text);
    } catch {
      opts.onSkip?.(text.slice(0, 200));
      return;
    }
    // A scalar or an array is not a row, and casting one would make the row
    // type a lie rather than a description.
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      opts.onSkip?.(text.slice(0, 200));
      return;
    }
    // No null prototype needed: `JSON.parse` *defines* `__proto__` rather than
    // assigning it, so the row's prototype is untouched.
    controller.enqueue(value as JsonRow);
  };

  /** Consume whole lines out of `buf`, leaving the unterminated tail. */
  const drain = () => {
    if (skipping) {
      const nl = buf.indexOf("\n");
      // Held bytes are dead either way, and dropping them keeps an abandoned
      // line from reporting itself once per `maxRowChars` on the way past.
      if (nl === -1) {
        buf = "";
        return;
      }
      skipping = false;
      buf = buf.slice(nl + 1);
    }
    for (;;) {
      const nl = buf.indexOf("\n");
      if (nl === -1) return;
      emit(buf.slice(0, nl));
      buf = buf.slice(nl + 1);
    }
  };

  return bytes.pipeThrough(
    new TransformStream<Uint8Array, JsonRow>({
      start: (c) => {
        controller = c;
      },
      transform: (chunk) => {
        // No BOM handling: TextDecoder already strips one, chunk-straddling included.
        buf += decoder.decode(chunk, { stream: true });
        drain();
        // One unterminated line is left. Past the limit, no further input parses it.
        if (buf.length > maxRowChars) {
          opts.onSkip?.(buf.slice(0, 200));
          buf = "";
          skipping = true;
        }
      },
      flush: () => {
        buf += decoder.decode(); // trailing bytes of a split character
        drain();
        // A file that does not end in a newline still ends in a row — and an
        // abandoned line left `buf` empty, so this drops it rather than emitting
        // its tail.
        emit(buf);
      },
    }),
  );
}
