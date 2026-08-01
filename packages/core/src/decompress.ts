// Compression is transport, not syntax, so it lives here and not in @gristmill/parsers.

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

const NOTHING = Symbol("no output yet");

// One chunk in per chunk demanded out. `pipeThrough` drains the source instead, and
// `writer.ready` cannot gate it — it is always resolved. `bench:decompress` measures both.
function inflated(s: ReadableStream<Uint8Array>, how: Decompress): ReadableStream<Uint8Array> {
  const ds = new DecompressionStream(how);
  const writer = ds.writable.getWriter();
  const out = ds.readable.getReader();
  const inp = s.getReader();
  let ended = false;
  let pending: ReturnType<typeof out.read> | null = null;

  const feedOne = async () => {
    try {
      const { done, value } = await inp.read();
      if (!done) await writer.write(value);
      else if (!ended) {
        ended = true;
        await writer.close();
      }
    } catch (cause) {
      // Abort, not rethrow: the read below waits on output that a dead source will never produce.
      ended = true;
      await writer.abort(cause).catch(() => {});
    }
    return NOTHING;
  };

  return new ReadableStream<Uint8Array>({
    async pull(c) {
      // Held across pulls: a chunk fed in may yield no output, and the read still stands.
      pending ??= out.read();
      while (!ended) {
        if ((await Promise.race([pending, feedOne()])) !== NOTHING) break;
      }
      const r = await pending;
      pending = null;
      if (r.done) return c.close();
      c.enqueue(r.value);
    },
    cancel: (reason) => void Promise.all([inp.cancel(reason), out.cancel(reason)]),
  });
}
