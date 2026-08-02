import {
  NotModified,
  RangeUnsupported,
  Retryable,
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

/** RFC 9110 10.2.3: delta-seconds or an HTTP-date, and an origin may send neither. */
function retryAfterMs(res: Response): number | undefined {
  const value = res.headers.get("retry-after");
  if (!value) return undefined;
  const seconds = Number(value);
  const ms = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(value) - Date.now();
  // A date already past is a zero wait, not a negative one.
  return Number.isFinite(ms) ? Math.max(0, ms) : undefined;
}

/** Every non-ok status leaves here, so 429 and 503 can never reach a caller as a bare Error. */
function fail(res: Response, verb: string, uri: string): never {
  if (res.status === 429 || res.status === 503) {
    throw new Retryable(uri, res.status, retryAfterMs(res));
  }
  throw new Error(`${verb} ${uri} -> ${res.status}`);
}

export type HttpSourceOptions = {
  /** Sent on both verbs. A range or etag passed to `open` overrides one here. */
  headers?: Record<string, string>;
};

/**
 * `open()` with a range throws RangeUnsupported rather than returning the whole
 * body from offset zero, which would duplicate rows.
 *
 * ponytail: `fetch` always decodes `content-encoding`; wire bytes need a node:http adapter.
 */
export function httpSource(opts: HttpSourceOptions = {}): SourceReader {
  /** For an origin that refuses HEAD. One byte of body, and a 206 names the whole object's size. */
  async function probe(uri: string): Promise<SourceStat> {
    const headers = new Headers(opts.headers);
    headers.set("range", "bytes=0-0");
    const res = await fetch(uri, { headers });
    // An origin that ignores the range answers 200 and the whole feed, so cancel either way.
    await res.body?.cancel();
    if (!res.ok) fail(res, "GET", uri);
    return statOf(res);
  }

  return {
    async stat(ref): Promise<SourceStat> {
      const res = await fetch(ref.uri, { method: "HEAD", headers: opts.headers });
      // 501 as well as 405: an origin may call HEAD unimplemented rather than not allowed.
      if (res.status === 405 || res.status === 501) return probe(ref.uri);
      if (!res.ok) fail(res, "HEAD", ref.uri);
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
      // Only reachable through an `if-none-match` the caller set: `ref.etag` is a guard, which
      // is the opposite question. A poller asking "changed?" spends one round trip, not two.
      if (res.status === 304) throw new NotModified(ref.uri);
      if (range && res.status === 200) {
        await res.body?.cancel();
        throw new RangeUnsupported(ref.uri);
      }
      if (!res.ok) fail(res, "GET", ref.uri);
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
