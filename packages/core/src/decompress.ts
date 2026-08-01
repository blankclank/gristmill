// Compression is transport, not syntax — a parser is handed bytes and has no
// business knowing they arrived squeezed. That is why this is here and not in
// @gristmill/parsers, where `encoding` lives.

export type Decompress = "gzip" | "deflate" | "deflate-raw";

/** Spelled out because core does not import from node:stream/web. */
type BytePair = {
  writable: WritableStream<Uint8Array>;
  readable: ReadableStream<Uint8Array>;
};

const inflate = (s: ReadableStream<Uint8Array>, format: Decompress): ReadableStream<Uint8Array> =>
  s.pipeThrough(new DecompressionStream(format) as unknown as BytePair);

/**
 * Named format, or gzip whenever the bytes say so. Deflate has to be named:
 * it has no header to recognise, so detecting it would be a guess rather than
 * a read.
 */
export function decompressed(
  s: ReadableStream<Uint8Array>,
  how?: Decompress,
): Promise<ReadableStream<Uint8Array>> | ReadableStream<Uint8Array> {
  return how === undefined ? gunzipIfGzipped(s) : inflate(s, how);
}

/** Read gzip's `1f 8b` and put the bytes back either way. */
async function gunzipIfGzipped(s: ReadableStream<Uint8Array>): Promise<ReadableStream<Uint8Array>> {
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

  return at === 2 && peek[0] === 0x1f && peek[1] === 0x8b ? inflate(rest, "gzip") : rest;
}
