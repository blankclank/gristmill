#!/usr/bin/env bun
import { feed, type FeedOptions } from "./stream.ts";
import { serializer, FORMATS, type FormatName } from "./formats.ts";

const USAGE = `gristmill fixture feed server

GET /feed?<params>          stream a generated feed
GET /                       this help

  format=${FORMATS.join("|")}   (default csv)
  delimiter=;                 override/define the delimiter (required for dsv)
  rows=100000                 row count (default 1000)
  bytes=5000000               produce ~N bytes instead of N rows (wins over rows)
  from=0                      first row index
  seed=1                      deterministic content seed
  bad=0.01                    fraction of rows that fail validation but keep the
                              document parseable (missing/garbage fields)
  broken=0.001                fraction of structurally corrupt rows — unclosed tags,
                              unterminated quotes. Poisons the rest of the document
                              by design; use it to test the fatal-parse path only.
  bps=1000000                 throttle to N bytes/sec
  chunk=65536                 bytes per network write
  ttfb=500                    ms before the first byte
  abortAt=1000000             kill the connection after N bytes
  gzip=1                      gzip the response
  status=500                  force an HTTP status, empty body

Same params always produce byte-identical output (except throttling/timing).
`;

const num = (v: string | null) => (v === null || v === "" ? undefined : Number(v));

function options(q: URLSearchParams): FeedOptions {
  return {
    format: (q.get("format") ?? "csv") as FormatName,
    delimiter: q.get("delimiter") ?? undefined,
    rows: num(q.get("rows")),
    bytes: num(q.get("bytes")),
    from: num(q.get("from")),
    seed: num(q.get("seed")),
    bad: num(q.get("bad")),
    broken: num(q.get("broken")),
    bps: num(q.get("bps")),
    chunk: num(q.get("chunk")),
    ttfb: num(q.get("ttfb")),
    abortAt: num(q.get("abortAt")),
  };
}

export function handle(req: Request): Response {
  const url = new URL(req.url);
  if (url.pathname === "/") return new Response(USAGE, { headers: { "content-type": "text/plain" } });
  if (url.pathname !== "/feed") return new Response("not found", { status: 404 });

  const q = url.searchParams;
  const status = num(q.get("status"));
  if (status && status >= 400) return new Response(`forced ${status}`, { status });

  let opts: FeedOptions;
  let s: ReturnType<typeof serializer>;
  try {
    opts = options(q);
    s = serializer(opts.format ?? "csv", opts.delimiter);
  } catch (e) {
    return new Response(String(e instanceof Error ? e.message : e), { status: 400 });
  }

  let body = feed(opts);
  const headers = new Headers({
    "content-type": s.contentType,
    "content-disposition": `inline; filename="feed.${s.ext}${q.get("gzip") ? ".gz" : ""}"`,
    "cache-control": "no-store",
  });

  // ponytail: no Range support — generation is deterministic but offsets aren't
  // indexed. Add when the HTTP SourceReader needs resume.
  headers.set("accept-ranges", "none");

  if (q.get("gzip")) {
    // CompressionStream's writable is typed BufferSource — wider than our chunk type.
    body = body.pipeThrough(new CompressionStream("gzip") as ReadableWritablePair<Uint8Array, Uint8Array>);
    headers.set("content-encoding", "gzip");
  }

  return new Response(body, { status: status ?? 200, headers });
}

if (import.meta.main) {
  const server = Bun.serve({
    port: Number(process.env.PORT ?? 8787),
    idleTimeout: 0, // slow feeds are the point
    fetch: handle,
  });
  console.log(`fixtures on ${server.url}`);
}
