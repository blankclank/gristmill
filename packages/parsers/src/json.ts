export type JsonRow = Record<string, unknown>;

export type JsonOptions = {
  /**
   * Root-level key holding the array of rows. Required unless the document *is*
   * the array — guessing which of several arrays holds the rows turns a decoy
   * `"errors": []` into a silent zero-row import. One key, never a nested one:
   * an array under `{"data":{"products":[…]}}` fails the run rather than being
   * found by a search that could just as well find the wrong array.
   */
  path?: string;
  /**
   * Called per unparseable element. A brace-balanced element that `JSON.parse`
   * rejects leaves the scanner correctly positioned, so the next one still
   * parses — the same trade as a bad CSV row.
   */
  onSkip?: (raw: string | undefined) => void;
  /**
   * Give up on an element this long and fail the run. Default 1 MB. Unlike CSV
   * there is nothing to resync to: a newline means nothing to JSON nesting.
   */
  maxRowChars?: number;
  /** Any TextDecoder label. Default utf-8; an unknown label throws, never falls back. */
  encoding?: string;
};

const QUOTE = 34;
const BACKSLASH = 92;
const COMMA = 44;
const COLON = 58;
const LBRACE = 123;
const RBRACE = 125;
const LBRACKET = 91;
const RBRACKET = 93;

/** JSON's whitespace is exactly these four. */
const isSpace = (c: number) => c === 32 || c === 10 || c === 9 || c === 13;

/**
 * Bytes -> rows, bounded by one element. The scanner tracks string state and
 * nesting depth and nothing else: it finds where each element of the row array
 * starts and ends, and `JSON.parse` turns the span into a value.
 *
 * Building values by hand would be the mistake. `pnpm bench:parsers` puts this
 * at 54% of the throughput of `JSON.parse` over the whole document buffered in
 * memory, so a hand-written value parser is bidding to beat V8's C++ one for a
 * ceiling of 1.85x. Splitting is the part JavaScript can win.
 *
 * Escapes cannot fool it: `[` is six characters, and only a raw `[` counts.
 */
export function jsonRows(
  bytes: ReadableStream<Uint8Array>,
  opts: JsonOptions = {},
): ReadableStream<JsonRow> {
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  const decoder = new TextDecoder(opts.encoding);
  const path = opts.path;

  let buf = "";
  let controller!: TransformStreamDefaultController<JsonRow>;

  /** Containers open. 0 before the document, and while seeking only. */
  let depth = 0;
  /** Depth inside the row array once it is found, -1 while still seeking. */
  let rowDepth = -1;
  /** The last string at depth 1 that a `:` confirmed was a key. */
  let lastKey: string | null = null;
  /** The row array closed. Whatever follows it is not this feed's business. */
  let closed = false;

  const emit = (span: string) => {
    const text = span.trim();
    if (text === "") return; // `[]`, or the whitespace after the last comma
    let value: unknown;
    try {
      value = JSON.parse(text);
    } catch {
      opts.onSkip?.(text.slice(0, 200));
      return;
    }
    // A scalar or a nested array is not a row, and casting one would make the
    // row type a lie rather than a description.
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      opts.onSkip?.(text.slice(0, 200));
      return;
    }
    // No null prototype needed: `JSON.parse` *defines* `__proto__` rather than
    // assigning it, so the row's prototype is untouched. Spreading a row
    // downstream is what would reach the setter.
    controller.enqueue(value as JsonRow);
  };

  /**
   * One past the closing quote of the string starting at `from`, or -1 when the
   * chunk ends inside it. A quote closes only after an even run of backslashes.
   */
  const stringEnd = (from: number): number => {
    let at = from + 1;
    for (;;) {
      const q = buf.indexOf('"', at);
      if (q === -1) return -1;
      let back = q - 1;
      while (back >= from && buf.charCodeAt(back) === BACKSLASH) back--;
      if ((q - 1 - back) % 2 === 0) return q + 1;
      at = q + 1;
    }
  };

  /**
   * Consume whole elements out of `buf`, returning where the unconsumed tail
   * starts. An element straddling two chunks is re-scanned from its first
   * character, never half-applied.
   */
  const scan = (final: boolean): number => {
    let pos = 0;
    let elemStart = -1;

    for (;;) {
      if (rowDepth === -1) {
        while (pos < buf.length) {
          const c = buf.charCodeAt(pos);

          if (c === QUOTE) {
            const end = stringEnd(pos);
            // ponytail: a string longer than maxRowChars *before* the row array
            // fails the run. Real metadata is short; if one is not, seeking has
            // to track string state across chunks instead of holding the string.
            if (end === -1) return final ? buf.length : pos;
            if (depth === 1) {
              let at = end;
              while (at < buf.length && isSpace(buf.charCodeAt(at))) at++;
              if (at >= buf.length && !final) return pos;
              if (buf.charCodeAt(at) === COLON) lastKey = buf.slice(pos + 1, end - 1);
            }
            pos = end;
            continue;
          }

          if (c === LBRACE) {
            if (depth === 0 && path === undefined) {
              throw new SyntaxError("the document is an object: name the array of rows with `path`");
            }
            depth++;
            pos++;
            continue;
          }

          if (c === LBRACKET) {
            const matches = path === undefined ? depth === 0 : depth === 1 && lastKey === path;
            depth++;
            pos++;
            if (matches) {
              rowDepth = depth;
              elemStart = pos;
              break;
            }
            continue;
          }

          if (c === RBRACE || c === RBRACKET) depth--;
          pos++;
        }
        // Everything walked past while seeking is dead: only the row array's
        // own bytes are ever held.
        if (rowDepth === -1) return pos;
        continue;
      }

      // `d` is local and re-derived from `elemStart` on every rescan: a
      // half-walked element must not commit its nesting to `depth`.
      if (elemStart === -1) elemStart = pos;
      let at = elemStart;
      let d = rowDepth;
      while (at < buf.length) {
        const c = buf.charCodeAt(at);

        if (c === QUOTE) {
          const end = stringEnd(at);
          if (end === -1) return final ? buf.length : elemStart;
          at = end;
          continue;
        }

        if (c === LBRACE || c === LBRACKET) {
          d++;
          at++;
          continue;
        }

        if (c === RBRACE || c === RBRACKET) {
          d--;
          at++;
          if (d < rowDepth) {
            emit(buf.slice(elemStart, at - 1));
            closed = true;
            return buf.length;
          }
          continue;
        }

        if (c === COMMA && d === rowDepth) {
          emit(buf.slice(elemStart, at));
          at++;
          elemStart = at;
          continue;
        }

        at++;
      }

      // Out of input mid-element. On the last chunk that is a truncated
      // download, and `flush` fails the run rather than reporting a short feed.
      if (final) return buf.length;
      return elemStart;
    }
  };

  return bytes.pipeThrough(
    new TransformStream<Uint8Array, JsonRow>({
      start: (c) => {
        controller = c;
      },
      transform: (chunk) => {
        if (closed) return;
        // No BOM handling: TextDecoder already strips one, chunk-straddling
        // included — and `JSON.parse` rejects a document that keeps it.
        buf += decoder.decode(chunk, { stream: true });
        buf = buf.slice(scan(false));
        if (buf.length > maxRowChars) {
          throw new SyntaxError(`no element boundary in ${maxRowChars} characters`);
        }
      },
      flush: () => {
        if (closed) return;
        buf += decoder.decode(); // trailing bytes of a split character
        scan(true);
        if (closed) return;
        if (rowDepth === -1) {
          throw new SyntaxError(
            path === undefined
              ? "no array of rows in the document"
              : `no array at \`${path}\``,
          );
        }
        throw new SyntaxError("unexpected end of input inside the array of rows");
      },
    }),
  );
}
