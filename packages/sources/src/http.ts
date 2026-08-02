import {
  RangeUnsupported,
  SourceChanged,
  type SourceOpen,
  type SourceReader,
  type SourceStat,
} from "@gristmill/core";

/** Either verb: a GET already carries everything a HEAD would have said. */
function statOf(res: Response): SourceStat {
  // On a 206 `content-length` is the slice, and `*` for the total means unknown.
  const total = res.headers.get("content-range")?.split("/")[1];
  // `fetch` decodes `content-encoding`, so a stated length would count bytes nobody receives.
  const stated = res.headers.get("content-encoding") ? null : res.headers.get("content-length");
  const raw = total === "*" ? null : (total ?? stated);
  // Truthiness, not a null check: `Number("")` is 0, and a stated size of 0 makes `run()`
  // throw TruncatedRead over a feed that read fine.
  const size = raw ? Number(raw) : NaN;
  return {
    size: Number.isFinite(size) ? size : undefined,
    etag: res.headers.get("etag") ?? undefined,
    // A 206 is proof on its own; a 200 has to say so.
    acceptsRanges:
      res.status === 206 ||
      (res.headers.get("accept-ranges") ?? "none").toLowerCase().includes("bytes"),
  };
}

export type HttpSourceOptions = {
  /** Sent on both verbs. A range or etag passed to `open` overrides one here. */
  headers?: Record<string, string>;
};

/**
 * `open()` with a range throws RangeUnsupported rather than returning the whole
 * body from offset zero, which would duplicate rows.
 *
 * ponytail: `stat()` assumes HEAD works; a 405 origin needs a ranged-GET probe.
 * ponytail: 429/503 are a bare Error and 304 is unreachable; both need the unbuilt poller.
 * ponytail: `fetch` always decodes `content-encoding`; wire bytes need a node:http adapter.
 */
export function httpSource(opts: HttpSourceOptions = {}): SourceReader {
  return {
    async stat(ref): Promise<SourceStat> {
      const res = await fetch(ref.uri, { method: "HEAD", headers: opts.headers });
      if (!res.ok) throw new Error(`HEAD ${ref.uri} -> ${res.status}`);
      return statOf(res);
    },

    async open(ref, range): Promise<SourceOpen> {
      const headers = new Headers(opts.headers);
      if (range) headers.set("range", `bytes=${range.start}-${range.end ?? ""}`);
      // Only a strong tag: RFC 9110 13.1.1 makes If-Match a strong comparison, so a
      // weak one (nginx gzip) asks every compliant origin for a 412.
      if (ref.etag && !ref.etag.startsWith("W/")) headers.set("if-match", ref.etag);

      const res = await fetch(ref.uri, { headers });

      if (res.status === 412) throw new SourceChanged(ref.uri);
      if (range && res.status === 200) {
        await res.body?.cancel();
        throw new RangeUnsupported(ref.uri);
      }
      if (!res.ok) throw new Error(`GET ${ref.uri} -> ${res.status}`);
      if (!res.body) throw new Error(`GET ${ref.uri} -> no body`);

      const stat = statOf(res);
      // Works whatever the server does with If-Match, weak tags included.
      if (ref.etag !== undefined && stat.etag !== undefined && stat.etag !== ref.etag) {
        await res.body.cancel();
        throw new SourceChanged(ref.uri);
      }
      return { stream: res.body, stat };
    },
  };
}
