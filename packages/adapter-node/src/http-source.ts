import http from "node:http";
import https from "node:https";
import { pipeline, Readable } from "node:stream";
import zlib from "node:zlib";
import {
  RangeUnsupported,
  SourceChanged,
  type SourceReader,
  type SourceRef,
  type SourceStat,
} from "@gristmill/core";

/**
 * The `SourceReader` contract over `node:http`, which stops reading the socket
 * when the pipeline stops asking for bytes. Run it on Node: under Bun the compat
 * layer beneath it discards the pause, so it bounds nothing. DESIGN.md.
 */
export type NodeHttpSourceOptions = {
  /** Redirects followed before giving up. Default 5. */
  maxRedirects?: number;
  /**
   * Connect-and-headers budget, milliseconds. Default 60_000. Not applied to the
   * body: a socket this adapter paused is idle, and at 500ms a reader that paused
   * 1.5s died with `aborted` after 65 KB of a 20 MB feed.
   */
  timeoutMs?: number;
  /**
   * Ask for compressed bytes and inflate them here. Default true. Inflating
   * inside the adapter keeps it on the far side of the pause, so a gzipped feed
   * is bounded like a plain one. Off automatically for ranged reads — see `open`.
   */
  decompress?: boolean;
};

type Response = { status: number; headers: http.IncomingHttpHeaders; body: Readable };

/** Node's `http.get` with redirects followed and the response never buffered. */
function send(
  uri: string,
  method: "GET" | "HEAD",
  headers: Record<string, string>,
  opts: Required<NodeHttpSourceOptions>,
): Promise<Response> {
  return new Promise((resolve, reject) => {
    let hops = 0;

    const go = (at: string) => {
      const url = new URL(at);
      const mod = url.protocol === "https:" ? https : http;
      const req = mod.request(url, { method, headers }, (res) => {
        // Budget spent. Past here the only thing that looks like a stall is this
        // adapter pausing on purpose — see `timeoutMs`.
        req.setTimeout(0);

        const status = res.statusCode ?? 0;
        const location = status >= 300 && status < 400 ? res.headers.location : undefined;

        if (location) {
          res.resume(); // drained, not destroyed: keeps the socket reusable

          if (++hops > opts.maxRedirects) {
            reject(new Error(`more than ${opts.maxRedirects} redirects from ${uri}`));
            return;
          }
          go(new URL(location, at).href);
          return;
        }

        resolve({ status, headers: res.headers, body: res });
      });

      req.setTimeout(opts.timeoutMs, () => {
        req.destroy(new Error(`${method} ${at} timed out after ${opts.timeoutMs}ms`));
      });
      req.on("error", reject);
      req.end();
    };

    go(uri);
  });
}

/** `content-encoding` -> the transform that undoes it. */
function inflate(res: Response): Readable {
  const encoding = String(res.headers["content-encoding"] ?? "identity").toLowerCase();
  if (encoding === "identity" || encoding === "") return res.body;

  const decoder =
    encoding === "gzip" || encoding === "x-gzip"
      ? zlib.createGunzip()
      : encoding === "deflate"
        ? zlib.createInflate()
        : encoding === "br"
          ? zlib.createBrotliDecompress()
          : null;
  if (!decoder) {
    res.body.resume(); // or the socket holds a body nobody will read
    throw new Error(`unsupported content-encoding: ${encoding}`);
  }

  // `pipeline`, not `.pipe()`: pipe carries data and backpressure but not errors,
  // so a socket dying mid-body left the decoder waiting forever and the read
  // never settled. Also destroys the response on cancel. Callback is required;
  // errors surface through the decoder's `error` event in `toWeb`.
  return pipeline(res.body, decoder, () => {});
}

/**
 * Node stream -> web stream, demand wired to the socket. The whole package is
 * the `pause` below. `Readable.toWeb` measures the same and is one call; spelled
 * out because it is the one mechanism worth being able to read.
 */
function toWeb(r: Readable): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(c) {
      r.on("data", (chunk: Buffer) => {
        c.enqueue(chunk); // a Buffer is already a Uint8Array
        // Consumer is behind: stop reading, and the receive window closes behind
        // us so the sender stops too. Bun has no equivalent.
        if ((c.desiredSize ?? 1) <= 0) r.pause();
      });
      r.on("end", () => c.close());
      r.on("error", (err) => c.error(err));
    },
    pull() {
      r.resume();
    },
    cancel(reason) {
      r.destroy(reason instanceof Error ? reason : undefined);
    },
  });
}

export function nodeHttpSource(opts: NodeHttpSourceOptions = {}): SourceReader {
  const settings: Required<NodeHttpSourceOptions> = {
    maxRedirects: opts.maxRedirects ?? 5,
    timeoutMs: opts.timeoutMs ?? 60_000,
    decompress: opts.decompress ?? true,
  };

  return {
    async stat(ref: SourceRef): Promise<SourceStat> {
      const res = await send(ref.uri, "HEAD", {}, settings);
      res.body.resume(); // HEAD has no body, but the response still needs ending
      if (res.status < 200 || res.status >= 300) {
        throw new Error(`HEAD ${ref.uri} -> ${res.status}`);
      }

      const len = res.headers["content-length"];
      return {
        size: len === undefined ? undefined : Number(len),
        etag: res.headers.etag ?? undefined,
        acceptsRanges: String(res.headers["accept-ranges"] ?? "none").toLowerCase().includes("bytes"),
      };
    },

    async open(ref, range) {
      const headers: Record<string, string> = {};
      if (range) headers["range"] = `bytes=${range.start}-${range.end ?? ""}`;
      // Pin the object version so a resume can't splice two different files.
      if (ref.etag) headers["if-match"] = ref.etag;
      // A range offsets bytes on the wire, which compressed are not the bytes
      // anyone counted — so gzip and Range are mutually exclusive here.
      headers["accept-encoding"] = settings.decompress && !range ? "gzip, deflate, br" : "identity";

      const res = await send(ref.uri, "GET", headers, settings);

      if (res.status === 412) {
        res.body.resume();
        throw new SourceChanged(ref.uri);
      }
      if (range && res.status === 200) {
        // A full body where a suffix was asked for: reading it replays rows.
        res.body.resume();
        throw new RangeUnsupported(ref.uri);
      }
      if (res.status < 200 || res.status >= 300) {
        res.body.resume();
        throw new Error(`GET ${ref.uri} -> ${res.status}`);
      }

      return toWeb(settings.decompress ? inflate(res) : res.body);
    },
  };
}
