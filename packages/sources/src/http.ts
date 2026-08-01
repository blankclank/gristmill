import {
  RangeUnsupported,
  SourceChanged,
  type SourceOpen,
  type SourceReader,
  type SourceRef,
  type SourceStat,
} from "@gristmill/core";

/** Either verb: a GET already carries everything a HEAD would have said. */
function statOf(res: Response): SourceStat {
  // On a 206 `content-length` is the slice; `*` for the total means unknown,
  // which is not the same as "it shrank".
  const total = res.headers.get("content-range")?.split("/")[1];
  // `fetch` decodes `content-encoding`, so the stated length counts compressed
  // bytes nobody receives. Unknown beats wrong: `run()` holds the read to it.
  const stated = res.headers.get("content-encoding") ? null : res.headers.get("content-length");
  const raw = total === "*" ? null : (total ?? stated);
  const size = raw === null ? NaN : Number(raw);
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
 * `open()` with a range throws RangeUnsupported rather than silently returning
 * the whole body from offset zero — the silent case duplicates rows.
 *
 * Nothing here bounds memory: undici's receive queue does, which is why the
 * node:http adapter that paused its socket was deleted. DESIGN.md.
 *
 * ponytail: `stat()` assumes HEAD works. Servers answering 405 need a ranged-GET
 * probe instead; add it with a test when one turns up. `run()` never reaches
 * this path — it takes the stat off its own GET.
 * ponytail: 429/503 come back as a bare Error, and 304 is unreachable because
 * nothing sends if-none-match. Both are shaped for a poller/retry loop that
 * does not exist yet; classify them when one does, not before.
 * ponytail: `fetch` always decodes `content-encoding`. A feed needing its wire
 * bytes wants the deleted node:http adapter back.
 */
export function httpSource(opts: HttpSourceOptions = {}): SourceReader {
  return {
    async stat(ref: SourceRef): Promise<SourceStat> {
      const res = await fetch(ref.uri, { method: "HEAD", headers: opts.headers });
      if (!res.ok) throw new Error(`HEAD ${ref.uri} -> ${res.status}`);
      return statOf(res);
    },

    async open(ref, range): Promise<SourceOpen> {
      const headers = new Headers(opts.headers);
      if (range) headers.set("range", `bytes=${range.start}-${range.end ?? ""}`);
      // Only a strong tag. RFC 9110 13.1.1 makes If-Match a strong comparison,
      // so sending a weak one asks every compliant origin for a 412 — and nginx
      // weakens etags on gzip, so a large feed is exactly the one carrying it.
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
