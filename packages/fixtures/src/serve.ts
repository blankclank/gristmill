import http from "node:http";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import type { AddressInfo } from "node:net";

export type Fixture = {
  /** `http://localhost:<port>`, with the port the OS actually gave us. */
  origin: string;
  /** Drops live connections too — a stalled feed would otherwise hold the process. */
  close(): Promise<void>;
};

/**
 * Runs a `Request -> Response` handler on `node:http`.
 *
 * The fixture handler is already written against web types, so this is the only
 * runtime-specific part of the server and the only thing that had to change when
 * `Bun.serve` went away. Body backpressure is the point: `Readable.fromWeb` pulls
 * the web stream on demand, so a throttled feed throttles the generator rather
 * than buffering ahead of the client.
 *
 * ponytail: no request body. The fixture answers GET and HEAD; add one when
 * something needs to POST.
 */
export function serve(
  handle: (req: Request) => Response,
  port = 0,
  /** Loopback by default. `0.0.0.0` to reach it from another container. */
  host = "127.0.0.1",
): Promise<Fixture> {
  const server = http.createServer((req, res) => void respond(handle, req, res));

  // Every timeout off. A feed at `bps=2000` or `ttfb=30000` is a slow feed on
  // purpose, and the default 300s request timeout would kill it as a stall.
  server.timeout = 0;
  server.requestTimeout = 0;
  server.headersTimeout = 0;
  server.keepAliveTimeout = 0;

  return new Promise((ok, fail) => {
    // Without this an in-use port kills the process instead of rejecting.
    server.once("error", fail);

    server.listen(port, host, () => {
      server.removeListener("error", fail);
      const { port: bound } = server.address() as AddressInfo;
      ok({
        origin: `http://localhost:${bound}`,
        close: () =>
          new Promise((done) => {
            server.closeAllConnections();
            server.close(() => done());
          }),
      });
    });
  });
}

async function respond(
  handle: (req: Request) => Response,
  req: http.IncomingMessage,
  res: http.ServerResponse,
) {
  let out: Response;
  try {
    out = handle(toRequest(req));
  } catch (e) {
    res.writeHead(500).end(String(e instanceof Error ? e.message : e));
    return;
  }

  const headers: Record<string, string> = {};
  out.headers.forEach((v, k) => {
    headers[k] = v;
  });
  res.writeHead(out.status, headers);

  // HEAD keeps the headers and drops the body — including content-length, which
  // is the whole reason `stat()` calls it.
  if (req.method === "HEAD" || out.body === null) {
    res.end();
    await out.body?.cancel();
    return;
  }

  try {
    await pipeline(Readable.fromWeb(out.body), res);
  } catch {
    // `abortAt` errors the feed mid-body. A clean `end()` here would look like a
    // complete short response; destroying the socket is what the caller must see.
    res.destroy();
  }
}

function toRequest(req: http.IncomingMessage): Request {
  const host = req.headers.host ?? "localhost";
  const headers = new Headers();
  for (const [k, v] of Object.entries(req.headers)) {
    if (v === undefined) continue;
    for (const one of Array.isArray(v) ? v : [v]) headers.append(k, one);
  }
  return new Request(`http://${host}${req.url}`, { method: req.method, headers });
}
