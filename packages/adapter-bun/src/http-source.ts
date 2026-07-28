import {
  RangeUnsupported,
  SourceChanged,
  type SourceReader,
  type SourceRef,
  type SourceStat,
} from "@gristmill/core";

export type HttpSourceOptions = {
  headers?: HeadersInit;
  /** Injectable for tests. Defaults to global fetch. */
  fetch?: typeof fetch;
};

/**
 * SourceReader over plain HTTP. Works against servers that support Range and
 * servers that don't — `stat().acceptsRanges` says which, and `open()` with a
 * range throws RangeUnsupported rather than silently handing back the whole
 * body from offset zero. That silent case is the one that duplicates rows.
 */
export function httpSource(opts: HttpSourceOptions = {}): SourceReader {
  const doFetch = opts.fetch ?? fetch;
  const base = opts.headers;

  const headers = (extra?: Record<string, string>) => {
    const h = new Headers(base);
    for (const [k, v] of Object.entries(extra ?? {})) h.set(k, v);
    return h;
  };

  return {
    async stat(ref: SourceRef): Promise<SourceStat> {
      const res = await doFetch(ref.uri, { method: "HEAD", headers: headers() });
      // Some servers 405 HEAD. A 0-byte ranged GET answers the same questions.
      if (res.status === 405 || res.status === 501) return statByProbe(ref);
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

      const res = await doFetch(ref.uri, { headers: headers(extra) });

      if (res.status === 412) throw new SourceChanged(ref.uri);
      if (range && res.status === 200) {
        await res.body?.cancel();
        throw new RangeUnsupported(ref.uri);
      }
      if (!res.ok) throw new Error(`GET ${ref.uri} -> ${res.status}`);
      if (!res.body) throw new Error(`GET ${ref.uri} -> no body`);
      return res.body;
    },
  };

  async function statByProbe(ref: SourceRef): Promise<SourceStat> {
    const res = await doFetch(ref.uri, { headers: headers({ range: "bytes=0-0" }) });
    await res.body?.cancel();
    if (!res.ok) throw new Error(`GET ${ref.uri} -> ${res.status}`);

    // "bytes 0-0/12345" — the only place a chunked server may still reveal a total.
    const total = /\/(\d+)$/.exec(res.headers.get("content-range") ?? "")?.[1];
    return {
      size: total === undefined ? undefined : Number(total),
      etag: res.headers.get("etag") ?? undefined,
      acceptsRanges: res.status === 206,
    };
  }
}
