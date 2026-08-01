import type { JsonRow } from "./json.ts";

export type JsonlOptions = {
  /** Called per unparseable line. */
  onSkip?: (raw: string | undefined) => void;
  /** Give up on a line this long and resync at the next newline. Default 1 MB. */
  maxRowChars?: number;
  /** Any TextDecoder label. Default utf-8; an unknown label throws, never falls back. */
  encoding?: string;
};

/**
 * Bytes -> rows, bounded by one line. Splitting on a newline is safe: RFC 8259
 * forbids the unescaped control characters inside strings.
 *
 * A truncated download is undetectable here — every prefix ending at a line
 * boundary is a valid document. The check that works is bytes read against
 * `SourceStat.size`, above the parser.
 */
export function jsonlRows(
  bytes: ReadableStream<Uint8Array>,
  opts: JsonlOptions = {},
): ReadableStream<JsonRow> {
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  if (!(maxRowChars >= 1)) throw new Error(`maxRowChars must be at least 1, got: ${maxRowChars}`);
  const decoder = new TextDecoder(opts.encoding);

  let buf = "";
  /** Abandoned a line; drop input until the next newline. */
  let skipping = false;
  let controller!: TransformStreamDefaultController<JsonRow>;

  const emit = (line: string) => {
    // Trims the `\r` of a CRLF feed too, which JSON would reject.
    const text = line.trim();
    if (text === "") return;
    let value: unknown;
    try {
      value = JSON.parse(text);
    } catch {
      opts.onSkip?.(text.slice(0, 200));
      return;
    }
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      opts.onSkip?.(text.slice(0, 200));
      return;
    }
    // No null prototype needed: `JSON.parse` defines `__proto__` rather than assigning it.
    controller.enqueue(value as JsonRow);
  };

  /** Consume whole lines out of `buf`, leaving the unterminated tail. */
  const drain = () => {
    if (skipping) {
      const nl = buf.indexOf("\n");
      // Dropping keeps an abandoned line from reporting itself once per `maxRowChars`.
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
        if (buf.length > maxRowChars) {
          opts.onSkip?.(buf.slice(0, 200));
          buf = "";
          skipping = true;
        }
      },
      flush: () => {
        buf += decoder.decode(); // trailing bytes of a split character
        drain();
        // A file that does not end in a newline still ends in a row.
        emit(buf);
      },
    }),
  );
}
