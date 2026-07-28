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

type Frame = { name: string; node: XmlNode; text: string };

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
  const key = (n: string) => (strip ? n.slice(n.indexOf(":") + 1) : n);

  let item = opts.item;
  let depth = 0;
  /** Empty until a row starts. Its height is the nesting inside that row. */
  const stack: Frame[] = [];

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
    if (stack.length === 0 && !(item === undefined ? depth === 2 : name === item)) return;
    item ??= name;

    const node: XmlNode = {};
    for (const [k, v] of Object.entries(tag.attributes)) node[`@${key(k)}`] = v;
    stack.push({ name, node, text: "" });
  });

  const onText = (t: string) => {
    const top = stack[stack.length - 1];
    if (top) top.text += t;
  };
  parser.on("text", onText);
  parser.on("cdata", onText);

  parser.on("closetag", () => {
    depth--;
    const frame = stack.pop();
    if (!frame) return;

    const text = frame.text.trim();
    let value: string | XmlNode;
    if (Object.keys(frame.node).length === 0) {
      value = text; // a leaf: no attributes, no children
    } else {
      if (text) frame.node["#text"] = text;
      value = frame.node;
    }

    const parent = stack[stack.length - 1];
    if (!parent) {
      // The row element closed. `<item/>` is emitted as an empty row rather
      // than dropped: it was read, the schema is what decides a row is
      // unusable, and a row that never reaches the schema is missing from the
      // report as well as from the store. Same reason CSV emits ragged rows.
      controller.enqueue(typeof value === "string" ? (value ? { "#text": value } : {}) : value);
      return;
    }
    const existing = parent.node[frame.name];
    if (existing === undefined) parent.node[frame.name] = value;
    else if (Array.isArray(existing)) existing.push(value);
    else parent.node[frame.name] = [existing, value];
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
