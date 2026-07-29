/**
 * One row, as XML actually shapes it. Attributes are `@name`, an element's own
 * text alongside children is `#text`, and a tag repeated inside its parent
 * collapses to an array.
 *
 * Ugly on purpose. `<price currency="PLN">12,99</price>` carries a value *and*
 * an attribute, and flattening it here would throw one of them away — only the
 * caller knows which of the two their feed means. `normalize` is where this
 * becomes a flat Product, so the schema never sees an `@` or a `#text`.
 */
export type XmlNode = { [key: string]: string | XmlNode | Array<string | XmlNode> };

/**
 * Every node starts here. The null prototype is not defensive tidiness: an
 * element named `__proto__` is legal XML, and on a normal object
 * `node["__proto__"] = value` reaches the inherited setter instead of making a
 * key. The field then vanishes from the row — in a parser whose whole promise
 * is losing nothing — and the row's prototype becomes whatever the feed sent,
 * so it can come back `instanceof Array` with a `length`. With no prototype
 * there is no setter to reach and the name is just a name.
 */
const node = (): XmlNode => ({ __proto__: null }) as unknown as XmlNode;

export type XmlOptions = {
  /**
   * Element that delimits one row — `item`, `product`, `entry`.
   *
   * Default: the first child of the root, except under an `<rss>` root, where
   * RSS 2.0 names it `item` — Merchant Center feeds are `<rss><channel><item>`,
   * and "first child of the root" would make one row of the entire channel.
   *
   * Any other wrapper element needs naming here. Detecting one in general means
   * waiting for a repeated sibling, and the wait is unbounded: the wrapper's
   * only child could be the whole document.
   */
  item?: string;
  /**
   * Drop namespace prefixes, so Merchant Center's `g:id` reads as `id`. Off
   * means the prefix stays part of the key.
   */
  stripPrefix?: boolean;
};

/**
 * `node` stays null until the element turns out to have an attribute or a
 * child, so a leaf — which is most of a product feed — never allocates one.
 * Frames themselves are pooled: see `frames`.
 */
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

/**
 * A Map rather than an object, because the lookup key comes from the feed:
 * `&constructor;` on an object literal resolves to a function and `&__proto__;`
 * to a prototype, and either would be spliced into the text as `[object
 * Object]`. Same hazard as the row objects, one level down.
 */
const ENTITIES = new Map([
  ["amp", "&"],
  ["lt", "<"],
  ["gt", ">"],
  ["quot", '"'],
  ["apos", "'"],
]);

/**
 * How far past an `&` to keep looking for its `;`. The longest reference that
 * means anything here is `&#x10FFFF;`, where the `;` sits 9 characters along.
 * Past that the `&` is just an ampersand and the scan should not keep reading.
 */
const MAX_ENTITY = 10;

/**
 * The five named entities plus numeric character references.
 *
 * Everything else is left as written. A feed that ships a bare `&` in a product
 * title — which they do, constantly — is malformed XML, and failing the run
 * over it would trade a whole catalogue for a character. Entities declared in a
 * DOCTYPE are not expanded either, which is what makes the billion-laughs
 * expansion structurally impossible here rather than merely guarded against.
 */
function decodeEntities(s: string): string {
  let amp = s.indexOf("&");
  if (amp === -1) return s;

  let out = "";
  let at = 0;
  while (amp !== -1) {
    const end = s.indexOf(";", amp + 1);
    if (end !== -1 && end - amp <= MAX_ENTITY) {
      const body = s.slice(amp + 1, end);
      let rep: string | undefined;
      if (body.charCodeAt(0) === HASH) {
        const hex = body.charCodeAt(1) === LOWER_X || body.charCodeAt(1) === UPPER_X;
        const cp = hex ? parseInt(body.slice(2), 16) : parseInt(body.slice(1), 10);
        // Lone surrogates and out-of-range code points would throw out of
        // fromCodePoint, which is not worth failing a feed over.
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

/**
 * Held input that no further bytes can complete. Only ever one token: text ends
 * at the next `<`, so what grows past this is an unterminated CDATA section or
 * comment swallowing the rest of the feed — the same failure `maxRowChars`
 * exists for in the CSV parser, and the same reason. A legitimate text node
 * this long would have to be a megabyte of base64 in one element.
 *
 * ponytail: a constant until a feed legitimately exceeds it, then an option.
 */
const MAX_TOKEN_CHARS = 4_000_000;

/**
 * Nesting past this is a malformed or hostile document, not a product feed —
 * real ones nest three or four deep. Without the cap `<a><a><a>…` grows a frame
 * and a stack entry per element for as long as the bytes last, which is the one
 * way left to make this parser's footprint depend on the length of the feed.
 * An unclosed tag is already fatal; this only makes it fatal sooner.
 */
const MAX_DEPTH = 256;

/**
 * Web stream of bytes -> rows, in memory bounded by one row rather than one
 * document. Only the subtree under the row element is ever materialised;
 * everything outside it is counted and dropped.
 *
 * A tokeniser rather than a DOM parser for that reason, and it also removes the
 * step the row element usually costs: no need to sniff the tag from a buffered
 * prefix and replay the stream, because the parse is already running when the
 * first child of the root shows up.
 *
 * Hand-written after packages/bench/src/parsers.ts measured the alternatives on
 * JavaScriptCore with 64 KB chunks. saxes, which this replaces, is correct and
 * allocates an object per element and a string per text fragment; that churn is
 * what packages/bench/src/memory.ts sees as peak RSS climbing with feed length
 * while the live heap stays flat. fast-xml-parser was rejected outright: it
 * takes a whole document, coerces `<id>0071</id>` to the number 71, repairs
 * malformed nesting silently, and throws on an element named `__proto__`.
 *
 * The speed is all in the scanning strategy, and it is the same one the CSV
 * parser uses: jump to the next delimiter — here `<` — and slice between them,
 * walking character by character only inside a tag, which most of a feed is not.
 *
 * Namespaces are deliberately not resolved. Feeds routinely use `g:` without
 * declaring `xmlns:g`, which is a hard error for a namespace-aware parser and
 * a non-event for this one.
 *
 * Malformed XML is fatal, unlike a malformed CSV row: an unclosed tag swallows
 * every element after it, so there is no "skip and continue" that wouldn't be
 * inventing structure.
 */
export function xmlRows(
  bytes: ReadableStream<Uint8Array>,
  opts: XmlOptions = {},
): ReadableStream<XmlNode> {
  const strip = opts.stripPrefix ?? true;
  // Memoised: a feed has a handful of distinct tag names and repeats them once
  // per row, so this is a few entries against one slice per element parsed.
  //
  // Unbounded, deliberately, and the one thing here that scales with the input
  // rather than with the shape of it — a feed of a million distinct tag names
  // would hold a million entries. That is not a product feed, and capping it
  // would put a branch in the hottest lookup in the parser to defend against a
  // document that has already lost the caller their catalogue.
  const keys = new Map<string, string>();
  const key = (n: string): string => {
    let k = keys.get(n);
    if (k === undefined) {
      k = strip ? n.slice(n.indexOf(":") + 1) : n;
      keys.set(n, k);
    }
    return k;
  };
  /** The same, with the `@` already on it, so an attribute builds no string. */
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
  /**
   * Raw name of every element currently open, indexed by depth. A close tag is
   * matched against this in place, so unwinding the document allocates nothing.
   */
  const open: string[] = [];
  /**
   * Frame pool. Depth inside a row is small and repeats for every row, so the
   * frames are reused rather than reallocated — only the nodes that escape to
   * the caller are freshly built.
   */
  const frames: Frame[] = [];
  /** Height of the live stack. Zero until a row starts. */
  let sp = 0;

  /** A row element that turned out to be a leaf still leaves as a node. */
  const row = (text: string): XmlNode => {
    const out = node();
    if (text) out["#text"] = text;
    return out;
  };

  const decoder = new TextDecoder();
  /** Unconsumed input. At most one incomplete token; see `MAX_TOKEN_CHARS`. */
  let buf = "";
  /** Characters already dropped from the front of `buf`, for error positions. */
  let consumed = 0;
  // Handlers only ever run inside write() and close(), both of which happen
  // after start() — so this is assigned before anything reads it.
  let controller!: TransformStreamDefaultController<XmlNode>;

  const fail = (msg: string, at: number): never => {
    throw new SyntaxError(`${msg} at character ${consumed + at}`);
  };

  /**
   * Enter an element. Returns whether it is inside a row, which is the only
   * case where its attributes are worth reading.
   */
  const beginTag = (raw: string): boolean => {
    depth++;
    if (depth > MAX_DEPTH) fail(`nested deeper than ${MAX_DEPTH} elements`, 0);
    open[depth - 1] = raw;
    const name = key(raw);
    // RSS 2.0 names its row element: <rss><channel><item>. Taken from the spec
    // rather than from position — "first child of the root" would be <channel>,
    // and one level deeper would be <title>, whichever the feed lists first.
    if (depth === 1 && name === "rss" && item === undefined) item = "item";
    // Outside a row: start one at the named element, or, with no name, at the
    // first child of the root.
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
    // `node === null` *is* the emptiness test. Object.keys(...).length === 0
    // allocated a key array per element only to compare it against zero.
    const value: string | XmlNode = frame.node === null ? text : frame.node;
    if (frame.node !== null && text) frame.node["#text"] = text;

    const parent = sp === 0 ? undefined : frames[sp - 1]!;
    if (!parent) {
      // The row element closed. `<item/>` is emitted as an empty row rather
      // than dropped: it was read, the schema is what decides a row is
      // unusable, and a row that never reaches the schema is missing from the
      // report as well as from the store. Same reason CSV emits ragged rows.
      controller.enqueue(typeof value === "string" ? row(value) : value);
      return;
    }
    // The parent has a child, so it is not a leaf after all — this is where its
    // node gets built, and never before.
    const into = (parent.node ??= node());
    const existing = into[frame.name];
    if (existing === undefined) into[frame.name] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else into[frame.name] = [existing, value];
  };

  const onText = (from: number, to: number, entities: boolean) => {
    if (sp === 0) return; // outside a row, and outside the row's subtree
    const frame = frames[sp - 1]!;
    if (frame.text === "") {
      // Indentation between elements is the commonest text run in a pretty
      // printed feed and trims away to nothing regardless, so it never becomes
      // a string at all. Once an element has real text, later runs are kept:
      // mixed content is the one place the spacing is load-bearing.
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

  /**
   * End of the start tag beginning at `from`, one past its `>`, or -1 if the
   * whole tag is not in the buffer yet. Quote aware: `<a b="x>y">` is one tag,
   * and an attribute value is the one place a bare `>` is legal.
   */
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

  /** Read `name="value"` pairs out of an already-delimited start tag. */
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
      // A valueless attribute is HTML, not XML, and guessing what it meant is
      // how a feed acquires fields nobody wrote.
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

  /**
   * Consume whole tokens out of `buf`. Returns where the unconsumed tail starts:
   * a token is never acted on until all of it has arrived, so nothing in here
   * runs twice when a tag straddles two chunks.
   */
  const scan = (final: boolean): number => {
    let pos = 0;
    for (;;) {
      if (pos >= buf.length) return pos;

      const lt = buf.indexOf("<", pos);
      if (lt === -1) {
        // Text ends at the next `<`. Without one there is nothing complete.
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
          // Character data verbatim: `&amp;` inside CDATA is four characters
          // and an ampersand, which is the entire point of the construct.
          onText(pos + 9, end, false);
          pos = end + 3;
          continue;
        }
        // Neither matched, but the buffer may simply end mid-prefix.
        if (!final && buf.length - pos < 9) return pos;

        // <!DOCTYPE ...>, whose internal subset is bracketed and may contain
        // `>`. Skipped wholesale: nothing in a DTD affects how this parser
        // reads the document.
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
        // Compared against the name the start tag already interned, in place,
        // so unwinding an element allocates nothing.
        let e = end;
        while (e > pos + 2 && isSpace(buf.charCodeAt(e - 1))) e--; // `</item >`
        if (e - pos - 2 !== expect.length || !buf.startsWith(expect, pos + 2)) {
          fail(`</${buf.slice(pos + 2, e)}> closes <${expect}>`, pos);
        }
        closeTag();
        pos = end + 1;
        continue;
      }

      // A start tag. Scanned to its end before anything is acted on, so that
      // holding a half-arrived tag costs one rescan rather than a rewind.
      const end = tagEnd(pos);
      if (end === -1) {
        if (!final) return pos;
        fail("unterminated start tag", pos);
      }
      let e = pos + 1;
      while (e < end) {
        const c = buf.charCodeAt(e);
        if (isSpace(c) || c === SLASH || c === GT) break;
        e++;
      }
      // Not a tag at all. A bare `<` in text is the single thing XML forbids
      // outright, and treating it as text is how a truncated feed parses.
      if (e === pos + 1) fail("`<` must be escaped as `&lt;`", pos);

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
        if (buf.length > MAX_TOKEN_CHARS) {
          fail(`no token boundary in ${MAX_TOKEN_CHARS} characters`, 0);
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
