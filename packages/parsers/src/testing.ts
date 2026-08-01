// Test helpers. Not exported from the package index.

/** Only safe because the inputs here are test-sized. */
export async function collect<T>(rows: ReadableStream<T>): Promise<T[]> {
  const out: T[] = [];
  const reader = rows.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return out;
    out.push(value);
  }
}

/**
 * Fixed-size chunks, so field, row and element boundaries land mid-chunk. Size 1
 * splits every quote, every CRLF and every multi-byte character.
 */
export function chunked(text: string, size: number): ReadableStream<Uint8Array> {
  return chunkedBytes(new TextEncoder().encode(text), size);
}

/** Throws above U+00FF rather than handing back the low byte, as `charCodeAt` would. */
export function latin1(text: string): Uint8Array {
  return Uint8Array.from(text, (c) => {
    const b = c.charCodeAt(0);
    if (b > 0xff) throw new RangeError(`not latin-1: ${JSON.stringify(c)}`);
    return b;
  });
}

/** The same, for input already encoded as something other than utf-8. */
export function chunkedBytes(bytes: Uint8Array, size: number): ReadableStream<Uint8Array> {
  let at = 0;
  return new ReadableStream({
    pull(c) {
      if (at >= bytes.byteLength) return c.close();
      c.enqueue(bytes.subarray(at, (at += size)));
    },
  });
}
