#!/usr/bin/env node
import { createHash } from "node:crypto";
import { feed, type FeedOptions } from "./stream.ts";
import { serve } from "./serve.ts";
import { serializer, FORMATS, type FormatName } from "./formats.ts";
import { defaultSchema, isName, isPreset, parseFields, PRESETS } from "./schema.ts";
import { KIND_NAMES } from "./fields.ts";

const USAGE = `gristmill fixture feed server

GET /feed?<params>          stream a generated feed
GET /                       this help

  fields=id,title,priceIso    the row shape. Entry syntax: [name:]kind[count]
                              e.g. fields=sku:id,net:priceDot,gross:priceComma
                              a dotted name nests in JSON/XML and stays a
                              literal column in CSV: shipping.country
                              a count repeats: img:additionalImage[3], which
                              CSV writes as img_0,img_1,img_2
  preset=${Object.keys(PRESETS).join("|")}
                              a named field list (default: legacy)

  format=${FORMATS.join("|")}   (default csv)
  delimiter=;                 override/define the delimiter (required for dsv)
  ns=g                        XML only: prefix every tag, as Merchant Center
                              does. Undeclared, exactly like the real thing
  rows=100000                 row count (default 1000)
  bytes=5000000               produce exactly N bytes instead of N rows. Also what
                              enables Content-Length + Range/206 (offsets need a
                              known total). Without it: chunked and unresumable.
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
  gzip=1                      serve a gzipped *object*, the way a provider ships
                              a .csv.gz: no content-encoding, so the client is
                              handed compressed bytes to decompress itself
  gzip=transport              content-encoding: gzip instead, which fetch undoes
                              before the caller sees a byte
  etag=weak                   serve W/"..." instead of a strong tag. If-Match uses
                              strong comparison, so a weak one can never match and
                              every conditional GET gets a 412
  status=500                  force an HTTP status, empty body

Same params always produce byte-identical output (except throttling/timing).
A field's value depends only on its own name and the row index, so adding or
removing a field never shifts what the others generate.

field kinds:
${KIND_NAMES.join(" ")}

countryCode, currency, locale and every price* kind read the same per-row
context, so they always agree with each other. JP is in the pool on purpose:
zero decimal places is where naive price coercion breaks.
`;

const num = (v: string | null) => (v === null || v === "" ? undefined : Number(v));

/** Same rule as a field name: it becomes part of a tag. */
function nsFrom(q: URLSearchParams): string | undefined {
  const ns = q.get("ns");
  if (!ns) return undefined;
  // Serving `<<bad:item>` with a 200 would make the caller debug their parser.
  if (!isName(ns)) throw new Error(`invalid ns: ${ns}`);
  return ns;
}

function schemaFrom(q: URLSearchParams) {
  const fields = q.get("fields");
  if (fields) return parseFields(fields);

  const preset = q.get("preset");
  if (!preset) return defaultSchema();
  if (!isPreset(preset)) throw new Error(`unknown preset: ${preset}`);
  return parseFields(PRESETS[preset]);
}

function options(q: URLSearchParams): FeedOptions {
  return {
    format: (q.get("format") ?? "csv") as FormatName,
    delimiter: q.get("delimiter") ?? undefined,
    schema: schemaFrom(q),
    ns: nsFrom(q),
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
    s = serializer(opts.format ?? "csv", opts.schema ?? defaultSchema(), opts.delimiter);
  } catch (e) {
    return new Response(String(e instanceof Error ? e.message : e), { status: 400 });
  }

  // Two different things share one param. An object is a .csv.gz the caller
  // decompresses; transport is content-encoding, which fetch undoes on the way
  // in. Only the first exercises anything downstream of the socket.
  const gz = q.get("gzip");
  const gzTransport = gz === "transport";
  const gzObject = !!gz && !gzTransport;

  const headers = new Headers({
    "content-type": gzObject ? "application/gzip" : s.contentType,
    "content-disposition": `inline; filename="feed.${s.ext}${gzObject ? ".gz" : ""}"`,
    "cache-control": "no-store",
    // Same params always produce the same bytes, so this validator is honest.
    // A digest per request costs nothing; the feed itself is the expensive part.
    etag: `${q.get("etag") === "weak" ? "W/" : ""}"${createHash("sha1").update(url.search).digest("base64url").slice(0, 12)}"`,
  });

  // Resume pins the etag so it can't splice two different objects together.
  // Strong comparison, per RFC 9110 13.1.1: a weak tag never matches, which is
  // what makes `etag=weak` a server no If-Match can ever satisfy.
  const ifMatch = req.headers.get("if-match");
  if (ifMatch && ifMatch !== "*") {
    const etag = headers.get("etag")!;
    const matched = !etag.startsWith("W/") && ifMatch.split(",").some((t) => t.trim() === etag);
    if (!matched) return new Response("etag mismatch", { status: 412 });
  }

  // Range needs a known total length. Only `bytes` gives one without generating
  // the whole feed first, and gzip would move every offset anyway. Without it
  // the response is chunked and unresumable — the degraded path, on purpose.
  const total = gz ? undefined : opts.bytes;
  const range = total !== undefined ? parseRange(req.headers.get("range"), total) : undefined;
  headers.set("accept-ranges", total === undefined ? "none" : "bytes");

  if (range === "unsatisfiable") {
    return new Response("range not satisfiable", {
      status: 416,
      headers: { "content-range": `bytes */${total}` },
    });
  }
  if (range) {
    opts.byteStart = range.start;
    opts.byteEnd = range.end + 1;
    headers.set("content-range", `bytes ${range.start}-${range.end}/${total}`);
    headers.set("content-length", String(range.end - range.start + 1));
  } else if (total !== undefined) {
    headers.set("content-length", String(total));
  }

  let body = feed(opts);
  if (gz) {
    body = body.pipeThrough(new CompressionStream("gzip"));
    if (gzTransport) headers.set("content-encoding", "gzip");
  }

  return new Response(body, { status: status ?? (range ? 206 : 200), headers });
}

/** `bytes=a-b` / `bytes=a-` / `bytes=-n`. Single range only. */
function parseRange(
  header: string | null,
  total: number,
): { start: number; end: number } | "unsatisfiable" | undefined {
  if (!header) return undefined;
  const m = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
  if (!m || (!m[1] && !m[2])) return undefined; // malformed: ignore, send 200
  const start = m[1] ? Number(m[1]) : total - Number(m[2]);
  const end = m[1] ? (m[2] ? Math.min(Number(m[2]), total - 1) : total - 1) : total - 1;
  if (start < 0 || start >= total || end < start) return "unsatisfiable";
  return { start, end };
}

if (import.meta.main) {
  // HOST=0.0.0.0 to reach it from another container; loopback otherwise.
  const { origin } = await serve(handle, Number(process.env.PORT ?? 8787), process.env.HOST);
  console.log(`fixtures on ${origin}`);
}
