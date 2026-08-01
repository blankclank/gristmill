// Test helpers shared by the source suites. Not exported from the package index.

/** Whole body as bytes. Test-sized inputs only. */
export const drain = async (s: { stream: ReadableStream<Uint8Array> }): Promise<Uint8Array> =>
  new Uint8Array(await new Response(s.stream).arrayBuffer());
