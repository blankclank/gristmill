import {
  RangeUnsupported,
  SourceChanged,
  type SourceReader,
  type SourceRef,
  type SourceStat,
} from "@gristmill/core";

/**
 * SourceReader over plain HTTP. `open()` with a range throws RangeUnsupported
 * rather than silently returning the whole body from offset zero — that silent
 * case is the one that duplicates rows.
 *
 * Nothing here bounds memory: undici's receive queue does, which is why the
 * node:http adapter that paused its socket was deleted. DESIGN.md.
 *
 * ponytail: no auth. Add a headers option when a feed actually needs one.
 * ponytail: assumes HEAD works. Servers that answer 405 need a ranged-GET
 * probe instead; add it with a test when one turns up.
 * ponytail: `fetch` always decodes `content-encoding`. A feed needing its wire
 * bytes wants the deleted node:http adapter back.
 */
export function httpSource(): SourceReader {
  const headers = (extra?: Record<string, string>) => new Headers(extra);

  return {
    async stat(ref: SourceRef): Promise<SourceStat> {
      const res = await fetch(ref.uri, { method: "HEAD", headers: headers() });
      if (!res.ok) throw new Error(`HEAD ${ref.uri} -> ${res.status}`);

      const len = res.headers.get("content-length");
      return {
        size: len === null ? undefined : Number(len),
        etag: res.headers.get("etag") ?? undefined,
        acceptsRanges: (res.headers.get("accept-ranges") ?? "none").toLowerCase().includes("bytes"),
      };
    },

    async open(ref, range) {
      const extra: Record<string, string> = {};
      if (range) extra["range"] = `bytes=${range.start}-${range.end ?? ""}`;
      // Pin the object version so a resume can't splice two different files.
      if (ref.etag) extra["if-match"] = ref.etag;

      const res = await fetch(ref.uri, { headers: headers(extra) });

      if (res.status === 412) throw new SourceChanged(ref.uri);
      if (range && res.status === 200) {
        await res.body?.cancel();
        throw new RangeUnsupported(ref.uri);
      }
      if (!res.ok) throw new Error(`GET ${ref.uri} -> ${res.status}`);
      // Handed over as fetch produced it: capping the read is core's job, since
      // every source has the problem. See `chunkBytes`.
      if (!res.body) throw new Error(`GET ${ref.uri} -> no body`);
      return res.body;
    },
  };
}
