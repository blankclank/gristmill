/** Attributes are `@name`, an element's own text alongside children is `#text`. */
export type XmlNode = { [key: string]: string | XmlNode | (string | XmlNode)[] };

/**
 * Null prototype because `__proto__` is a legal element name and would otherwise reach the
 * inherited setter. Two hops, because `{ __proto__: null }` types as having no index signature
 * at all — there is no overlap with `XmlNode` for a single assertion to narrow.
 */
const node = (): XmlNode => ({ __proto__: null }) as unknown as XmlNode;

export type XmlOptions = {
  /** Default: first child of the root, except under `<rss>`, where RSS 2.0 names it `item`. */
  item?: string;
  stripPrefix?: boolean;
  /** Any TextDecoder label. Default utf-8; `<?xml encoding=?>` is never consulted. */
  encoding?: string;
  /** Fail past one token this long. Default 4M. A token, not a row: only a text node grows a clean feed. */
  maxTokenChars?: number;
};

type Frame = { name: string; node: XmlNode | null; text: string };

const TAB = 9;
const LF = 10;
const CR = 13;
const SPACE = 32;
const HASH = 35;
const APOS = 39;
const SLASH = 47;
const EQ = 61;
const GT = 62;
const QUERY = 63;
const BANG = 33;
const QUOTE = 34;
const OPEN_BRACKET = 91;
const CLOSE_BRACKET = 93;
const LOWER_X = 120;
const UPPER_X = 88;

const isSpace = (c: number) => c === SPACE || c === LF || c === TAB || c === CR;

/** A Map, not an object: `&constructor;` on an object literal resolves to a function. */
const ENTITIES = new Map([
  ["amp", "&"],
  ["lt", "<"],
  ["gt", ">"],
  ["quot", '"'],
  ["apos", "'"],
]);

/** Longest reference that means anything is `&#x10FFFF;` — `;` 9 characters along. */
const MAX_ENTITY = 10;

/** DOCTYPE entities are never expanded, making billion-laughs impossible rather than guarded. */
function decodeEntities(s: string): string {
  let amp = s.indexOf("&");
  if (amp === -1) return s;

  let out = "";
  let at = 0;
  while (amp !== -1) {
    const end = s.indexOf(";", amp + 1);
    if (end !== -1 && end - amp <= MAX_ENTITY) {
      const body = s.slice(amp + 1, end);
      let rep;
      if (body.charCodeAt(0) === HASH) {
        const hex = body.charCodeAt(1) === LOWER_X || body.charCodeAt(1) === UPPER_X;
        const cp = hex ? parseInt(body.slice(2), 16) : parseInt(body.slice(1), 10);
        // Lone surrogates and out-of-range code points throw out of fromCodePoint.
        if (cp >= 0 && cp <= 0x10ffff && !(cp >= 0xd800 && cp <= 0xdfff)) {
          rep = String.fromCodePoint(cp);
        }
      } else {
        rep = ENTITIES.get(body);
      }
      if (rep !== undefined) {
        out += s.slice(at, amp) + rep;
        at = end + 1;
        amp = s.indexOf("&", at);
        continue;
      }
    }
    amp = s.indexOf("&", amp + 1);
  }
  return at === 0 ? s : out + s.slice(at);
}

const MAX_TOKEN_CHARS = 4_000_000;

/** Without it `<a><a><a>…` grows a frame per element for as long as the bytes last. */
const MAX_DEPTH = 256;

/** Bytes -> rows, bounded by one row. Namespaces are not resolved, and malformed XML is fatal. */
export function xmlRows(
  bytes: ReadableStream<Uint8Array>,
  opts: XmlOptions = {},
): ReadableStream<XmlNode> {
  const strip = opts.stripPrefix ?? true;
  const maxTokenChars = opts.maxTokenChars ?? MAX_TOKEN_CHARS;
  if (!(maxTokenChars >= 1)) {
    throw new Error(`maxTokenChars must be at least 1, got: ${maxTokenChars}`);
  }
  const keys = new Map<string, string>();
  const key = (n: string): string => {
    let k = keys.get(n);
    if (k === undefined) {
      k = strip ? n.slice(n.indexOf(":") + 1) : n;
      keys.set(n, k);
    }
    return k;
  };
  const attrKeys = new Map<string, string>();
  const attrKey = (n: string): string => {
    let k = attrKeys.get(n);
    if (k === undefined) {
      k = `@${key(n)}`;
      attrKeys.set(n, k);
    }
    return k;
  };

  let item = opts.item;
  let depth = 0;
  /** Raw name of every open element, by depth. Close tags match in place. */
  const open: string[] = [];
  const frames: Frame[] = [];
  let sp = 0;

  const row = (text: string): XmlNode => {
    const out = node();
    if (text) out["#text"] = text;
    return out;
  };

  const decoder = new TextDecoder(opts.encoding);
  let buf = "";
  /** Characters dropped from the front of `buf`, for error positions. */
  let consumed = 0;
  let controller!: TransformStreamDefaultController<XmlNode>;

  const fail = (msg: string, at: number): never => {
    throw new SyntaxError(`${msg} at character ${consumed + at}`);
  };

  /** Returns whether the element is inside a row. */
  const beginTag = (raw: string): boolean => {
    depth++;
    if (depth > MAX_DEPTH) fail(`nested deeper than ${MAX_DEPTH} elements`, 0);
    open[depth - 1] = raw;
    const name = key(raw);
    // From the RSS 2.0 spec, not from position: first-child would be <channel>.
    if (depth === 1 && name === "rss" && item === undefined) item = "item";
    if (sp === 0 && !(item === undefined ? depth === 2 : name === item)) return false;
    item ??= name;

    const frame = (frames[sp] ??= { name: "", node: null, text: "" });
    frame.name = name;
    frame.node = null;
    frame.text = "";
    sp++;
    return true;
  };

  const closeTag = () => {
    depth--;
    if (sp === 0) return;
    const frame = frames[--sp]!;

    const text = frame.text.trim();
    const value: string | XmlNode = frame.node === null ? text : frame.node;
    if (frame.node !== null && text) frame.node["#text"] = text;

    const parent = sp === 0 ? undefined : frames[sp - 1]!;
    if (!parent) {
      controller.enqueue(typeof value === "string" ? row(value) : value);
      return;
    }
    const into = (parent.node ??= node());
    const existing = into[frame.name];
    if (existing === undefined) into[frame.name] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else into[frame.name] = [existing, value];
  };

  const onText = (from: number, to: number, entities: boolean) => {
    if (sp === 0) return;
    const frame = frames[sp - 1]!;
    if (frame.text === "") {
      // Indentation trims to nothing, so it never becomes a string.
      let i = from;
      while (i < to && isSpace(buf.charCodeAt(i))) i++;
      if (i === to) return;
      const raw = buf.slice(from, to);
      frame.text = entities ? decodeEntities(raw) : raw;
    } else {
      const raw = buf.slice(from, to);
      frame.text += entities ? decodeEntities(raw) : raw;
    }
  };

  /** One past the start tag's `>`, or -1. A bare `>` is legal inside an attribute. */
  const tagEnd = (from: number): number => {
    let quote = 0;
    for (let at = from + 1; at < buf.length; at++) {
      const c = buf.charCodeAt(at);
      if (quote !== 0) {
        if (c === quote) quote = 0;
      } else if (c === QUOTE || c === APOS) quote = c;
      else if (c === GT) return at + 1;
    }
    return -1;
  };

  const attributes = (from: number, to: number) => {
    const frame = frames[sp - 1]!;
    let at = from;
    for (;;) {
      while (at < to && isSpace(buf.charCodeAt(at))) at++;
      if (at >= to) return;

      const start = at;
      while (at < to && !isSpace(buf.charCodeAt(at)) && buf.charCodeAt(at) !== EQ) at++;
      const name = buf.slice(start, at);
      if (name === "") fail("attribute with no name", start);
      while (at < to && isSpace(buf.charCodeAt(at))) at++;
      if (buf.charCodeAt(at) !== EQ) fail(`attribute ${name} has no value`, start);
      at++;
      while (at < to && isSpace(buf.charCodeAt(at))) at++;

      const q = buf.charCodeAt(at);
      if (q !== QUOTE && q !== APOS) fail(`attribute ${name} is unquoted`, at);
      const end = buf.indexOf(q === QUOTE ? '"' : "'", at + 1);
      if (end === -1 || end >= to) fail(`attribute ${name} is unterminated`, at);
      (frame.node ??= node())[attrKey(name)] = decodeEntities(buf.slice(at + 1, end));
      at = end + 1;
    }
  };

  /** Consume whole tokens out of `buf`, returning where the unconsumed tail starts. */
  const scan = (final: boolean): number => {
    let pos = 0;
    for (;;) {
      if (pos >= buf.length) return pos;

      const lt = buf.indexOf("<", pos);
      if (lt === -1) {
        if (!final) return pos;
        onText(pos, buf.length, true);
        return buf.length;
      }
      if (lt > pos) onText(pos, lt, true);
      pos = lt;

      if (pos + 1 >= buf.length) {
        if (!final) return pos;
        fail("`<` at end of input", pos);
      }
      const c1 = buf.charCodeAt(pos + 1);

      if (c1 === BANG) {
        if (buf.startsWith("<!--", pos)) {
          const end = buf.indexOf("-->", pos + 4);
          if (end === -1) {
            if (!final) return pos;
            fail("unterminated comment", pos);
          }
          pos = end + 3;
          continue;
        }
        if (buf.startsWith("<![CDATA[", pos)) {
          const end = buf.indexOf("]]>", pos + 9);
          if (end === -1) {
            if (!final) return pos;
            fail("unterminated CDATA section", pos);
          }
          // Verbatim: `&amp;` inside CDATA is five characters, not an `&`.
          onText(pos + 9, end, false);
          pos = end + 3;
          continue;
        }
        // Neither matched, but the buffer may simply end mid-prefix.
        if (!final && buf.length - pos < 9) return pos;

        // <!DOCTYPE ...>, whose bracketed internal subset may contain `>`.
        let at = pos + 2;
        let bracket = 0;
        for (;;) {
          if (at >= buf.length) {
            if (!final) return pos;
            fail("unterminated declaration", pos);
          }
          const c = buf.charCodeAt(at);
          if (c === OPEN_BRACKET) bracket++;
          else if (c === CLOSE_BRACKET) bracket--;
          else if (c === GT && bracket <= 0) break;
          at++;
        }
        pos = at + 1;
        continue;
      }

      if (c1 === QUERY) {
        const end = buf.indexOf("?>", pos + 2);
        if (end === -1) {
          if (!final) return pos;
          fail("unterminated processing instruction", pos);
        }
        pos = end + 2;
        continue;
      }

      if (c1 === SLASH) {
        const end = buf.indexOf(">", pos + 2);
        if (end === -1) {
          if (!final) return pos;
          fail("unterminated end tag", pos);
        }
        if (depth === 0) fail("end tag outside the root element", pos);
        const expect = open[depth - 1]!;
        let e = end;
        while (e > pos + 2 && isSpace(buf.charCodeAt(e - 1))) e--; // `</item >`
        if (e - pos - 2 !== expect.length || !buf.startsWith(expect, pos + 2)) {
          fail(`</${buf.slice(pos + 2, e)}> closes <${expect}>`, pos);
        }
        closeTag();
        pos = end + 1;
        continue;
      }

      let e = pos + 1;
      while (e < buf.length) {
        const c = buf.charCodeAt(e);
        // A quote ends the name, or `<a"b>` takes the `>` shortcut below past the scan that tracks it.
        if (isSpace(c) || c === SLASH || c === GT || c === QUOTE || c === APOS) break;
        e++;
      }
      if (e >= buf.length) {
        if (!final) return pos;
        fail("unterminated start tag", pos);
      }
      if (e === pos + 1) fail("`<` must be escaped as `&lt;`", pos);
      let end;
      if (buf.charCodeAt(e) === GT) end = e + 1;
      else {
        end = tagEnd(e - 1); // no quote can precede `e`, so the scan starts where the name ended
        if (end === -1) {
          if (!final) return pos;
          fail("unterminated start tag", pos);
        }
      }

      const selfClosing = buf.charCodeAt(end - 2) === SLASH;
      if (beginTag(buf.slice(pos + 1, e))) attributes(e, selfClosing ? end - 2 : end - 1);
      if (selfClosing) closeTag();
      pos = end;
    }
  };

  return bytes.pipeThrough(
    new TransformStream<Uint8Array, XmlNode>({
      start: (c) => {
        controller = c;
      },
      transform: (chunk) => {
        buf += decoder.decode(chunk, { stream: true });
        const used = scan(false);
        if (used > 0) {
          buf = buf.slice(used);
          consumed += used;
        }
        if (buf.length > maxTokenChars) {
          fail(`no token boundary in ${maxTokenChars} characters`, 0);
        }
      },
      flush: () => {
        buf += decoder.decode(); // trailing bytes of a split character
        scan(true);
        if (depth !== 0) fail(`unexpected end of input inside <${open[depth - 1]}>`, buf.length);
      },
    }),
  );
}
