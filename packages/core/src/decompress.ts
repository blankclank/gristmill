import { Readable } from "node:stream";
import { createGunzip, createInflate, createInflateRaw } from "node:zlib";

export type Decompress = "gzip" | "deflate" | "deflate-raw";

/** Named format, or gzip whenever the bytes say so. Deflate has no header to detect. */
export async function decompressed(
  s: ReadableStream<Uint8Array>,
  how?: Decompress,
): Promise<ReadableStream<Uint8Array>> {
  if (how !== undefined) return inflated(s, how);

  const reader = s.getReader();
  // `chunkBytes` may be 1, and a short first chunk must not read as "not gzipped".
  const head: Uint8Array[] = [];
  const peek = new Uint8Array(2);
  let at = 0;
  while (at < 2) {
    const { done, value } = await reader.read();
    if (done) break;
    head.push(value);
    for (let i = 0; i < value.byteLength && at < 2; i++) peek[at++] = value[i]!;
  }

  // The peeked bytes go back whichever way it turns out.
  const rest = new ReadableStream<Uint8Array>({
    start: (c) => {
      for (const h of head) c.enqueue(h);
    },
    async pull(c) {
      const next = await reader.read();
      if (next.done) return c.close();
      c.enqueue(next.value);
    },
    cancel: (reason) => reader.cancel(reason),
  });

  const gzipped = at === 2 && peek[0] === 0x1f && peek[1] === 0x8b;
  return gzipped ? inflated(rest, "gzip") : rest;
}

/**
 * `pipe` carries the source's backpressure, and zlib's buffers are collectable.
 *
 * Both casts cross the same seam: `node:stream`'s web types are its own declarations, not the
 * lib.dom/undici `ReadableStream` every other signature here speaks. Same objects at runtime.
 */
function inflated(s: ReadableStream<Uint8Array>, how: Decompress): ReadableStream<Uint8Array> {
  const z =
    how === "gzip" ? createGunzip() : how === "deflate" ? createInflate() : createInflateRaw();
  return Readable.toWeb(
    Readable.fromWeb(s as Parameters<typeof Readable.fromWeb>[0]).pipe(z),
  ) as ReadableStream<Uint8Array>;
}
