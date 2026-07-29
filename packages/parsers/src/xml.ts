import { SaxesParser } from "saxes";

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

/**
 * Web stream of bytes -> rows, in memory bounded by one row rather than one
 * document. Only the subtree under the row element is ever materialised;
 * everything outside it is counted and dropped.
 *
 * SAX rather than a DOM parser for that reason, and it also removes the step
 * the row element usually costs: no need to sniff the tag from a buffered
 * prefix and replay the stream, because the parse is already running when the
 * first child of the root shows up.
 *
 * Namespaces are deliberately not resolved. Feeds routinely use `g:` without
 * declaring `xmlns:g`, which is a hard error for a namespace-aware parser and
 * a non-event for this one.
 */
export function xmlRows(
  bytes: ReadableStream<Uint8Array>,
  opts: XmlOptions = {},
): ReadableStream<XmlNode> {
  const strip = opts.stripPrefix ?? true;
  // Memoised: a feed has a handful of distinct tag names and repeats them once
  // per row, so this is a few entries against one slice per element parsed.
  const keys = new Map<string, string>();
  const key = (n: string): string => {
    let k = keys.get(n);
    if (k === undefined) {
      k = strip ? n.slice(n.indexOf(":") + 1) : n;
      keys.set(n, k);
    }
    return k;
  };

  let item = opts.item;
  let depth = 0;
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
  const parser = new SaxesParser({ fragment: false });
  // Handlers only ever run inside write() and close(), both of which happen
  // after start() — so this is assigned before anything reads it.
  let controller!: TransformStreamDefaultController<XmlNode>;

  parser.on("opentag", (tag) => {
    depth++;
    const name = key(tag.name);
    // RSS 2.0 names its row element: <rss><channel><item>. Taken from the spec
    // rather than from position — "first child of the root" would be <channel>,
    // and one level deeper would be <title>, whichever the feed lists first.
    if (depth === 1 && name === "rss" && item === undefined) item = "item";
    // Outside a row: start one at the named element, or, with no name, at the
    // first child of the root.
    if (sp === 0 && !(item === undefined ? depth === 2 : name === item)) return;
    item ??= name;

    let attrs: XmlNode | null = null;
    // `for...in` rather than Object.entries: entries builds an array of pairs
    // for every element parsed, including the overwhelming majority that carry
    // no attributes at all.
    for (const k in tag.attributes) {
      attrs ??= node();
      // Plain strings: this parser runs with namespace resolution off, which is
      // the only mode where saxes would hand back the richer attribute object.
      attrs[`@${key(k)}`] = tag.attributes[k] as string;
    }

    const frame = (frames[sp] ??= { name: "", node: null, text: "" });
    frame.name = name;
    frame.node = attrs;
    frame.text = "";
    sp++;
  });

  const onText = (t: string) => {
    if (sp > 0) frames[sp - 1]!.text += t;
  };
  parser.on("text", onText);
  parser.on("cdata", onText);

  parser.on("closetag", () => {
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
  });

  // Malformed XML is fatal, unlike a malformed CSV row: an unclosed tag
  // swallows every element after it, so there is no "skip and continue" that
  // wouldn't be inventing structure.
  parser.on("error", (err) => controller.error(err));

  return bytes.pipeThrough(
    new TransformStream<Uint8Array, XmlNode>({
      start: (c) => {
        controller = c;
      },
      transform: (chunk) => {
        parser.write(decoder.decode(chunk, { stream: true }));
      },
      flush: () => {
        parser.close();
      },
    }),
  );
}
