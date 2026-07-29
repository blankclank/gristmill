// Test helpers shared by the parser suites. Not exported from the package index.

/** Drain a row stream. Only safe because the inputs here are test-sized. */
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
 * Bytes in fixed-size chunks, so field, row and element boundaries land
 * mid-chunk. A one-byte size splits every quote, every CRLF and every
 * multi-byte character, which is the case both parsers have to survive.
 */
export function chunked(text: string, size: number): ReadableStream<Uint8Array> {
  const bytes = new TextEncoder().encode(text);
  let at = 0;
  return new ReadableStream({
    pull(c) {
      if (at >= bytes.byteLength) return c.close();
      c.enqueue(bytes.subarray(at, (at += size)));
    },
  });
}
