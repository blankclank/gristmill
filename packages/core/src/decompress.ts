// Compression is transport, not syntax — a parser is handed bytes and has no
// business knowing they arrived squeezed. That is why this is here and not in
// @gristmill/parsers, where `encoding` lives.

export type Decompress = "gzip" | "deflate" | "deflate-raw";

/**
 * Named format, or gzip whenever the bytes say so. Deflate has to be named: it
 * has no header to recognise, so detecting it would be a guess rather than a
 * read.
 */
export async function decompressed(
  s: ReadableStream<Uint8Array>,
  how?: Decompress,
): Promise<ReadableStream<Uint8Array>> {
  if (how !== undefined) return s.pipeThrough(new DecompressionStream(how));

  const reader = s.getReader();
  // Keep reading until two bytes exist: `chunkBytes` may be 1, and a short first
  // chunk must not read as "not gzipped".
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
  return gzipped ? rest.pipeThrough(new DecompressionStream("gzip")) : rest;
}
