export type JsonRow = Record<string, unknown>;

export type JsonOptions = {
  /** Root-level key holding the array of rows. Required unless the document *is* the array; never a nested path. */
  path?: string;
  /** Called per unparseable element. */
  onSkip?: (raw: string | undefined) => void;
  /** Fail the run past an element this long. Default 1 MB. */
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

const isSpace = (c: number) => c === 32 || c === 10 || c === 9 || c === 13;

/** Bytes -> rows, bounded by one element: the scanner only finds spans, `JSON.parse` builds the values. */
export function jsonRows(
  bytes: ReadableStream<Uint8Array>,
  opts: JsonOptions = {},
): ReadableStream<JsonRow> {
  const maxRowChars = opts.maxRowChars ?? 1_000_000;
  if (!(maxRowChars >= 1)) throw new Error(`maxRowChars must be at least 1, got: ${maxRowChars}`);
  const decoder = new TextDecoder(opts.encoding);
  const path = opts.path;

  let buf = "";
  let controller!: TransformStreamDefaultController<JsonRow>;

  let depth = 0;
  /** Depth inside the row array once found, -1 while still seeking. */
  let rowDepth = -1;
  /** The last string at depth 1 that a `:` confirmed was a key. */
  let lastKey: string | null = null;
  let closed = false;
  let skipping = false;
  let carryEscape = false;

  const emit = (span: string) => {
    const text = span.trim();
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

  /** Content starts at `base`: everything before it is resolved, so a backslash run cut by a chunk edge is not recounted. */
  const closeAt = (base: number): number => {
    let at = base;
    for (;;) {
      const q = buf.indexOf('"', at);
      if (q === -1) return -1;
      let back = q - 1;
      while (back >= base && buf.charCodeAt(back) === BACKSLASH) back--;
      if ((q - 1 - back) % 2 === 0) return q + 1;
      at = q + 1;
    }
  };

  const endsEscaped = (base: number): boolean => {
    let i = buf.length;
    while (i > base && buf.charCodeAt(i - 1) === BACKSLASH) i--;
    return (buf.length - i) % 2 === 1;
  };

  /** Consume whole elements out of `buf`, returning where the unconsumed tail starts. */
  const scan = (final: boolean): number => {
    let pos = 0;
    let elemStart = -1;

    for (;;) {
      if (rowDepth === -1) {
        if (skipping) {
          const base = carryEscape ? pos + 1 : pos;
          const end = closeAt(base);
          if (end === -1) {
            if (final) return buf.length;
            carryEscape = endsEscaped(base);
            return buf.length;
          }
          skipping = false;
          carryEscape = false;
          pos = end;
        }
        while (pos < buf.length) {
          const c = buf.charCodeAt(pos);

          if (c === QUOTE) {
            const end = closeAt(pos + 1);
            if (end === -1) {
              if (final) return buf.length;
              // A string longer than `path` cannot be the key being sought, so its bytes are dead.
              if (path !== undefined && buf.length - pos - 1 <= path.length) return pos;
              skipping = true;
              carryEscape = endsEscaped(pos + 1);
              return buf.length;
            }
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
        if (rowDepth === -1) return pos;
        continue;
      }

      // `d` stays local: a half-walked element must not commit its nesting to `depth`.
      if (elemStart === -1) elemStart = pos;
      let at = elemStart;
      let d = rowDepth;
      while (at < buf.length) {
        const c = buf.charCodeAt(at);

        if (c === QUOTE) {
          const end = closeAt(at + 1);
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
        // No BOM handling: TextDecoder already strips one, chunk-straddling included.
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
