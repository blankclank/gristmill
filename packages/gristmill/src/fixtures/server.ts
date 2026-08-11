#!/usr/bin/env node
import { createHash } from "node:crypto";
import { KIND_NAMES } from "./fields.ts";
import { FORMATS, type FormatName, isFormat, serializer } from "./formats.ts";
import {
	defaultSchema,
	isName,
	isPreset,
	PRESETS,
	parseFields,
	type Schema,
} from "./schema.ts";
import { serve } from "./serve.ts";
import { checkTiers, type FeedOptions, feed } from "./stream.ts";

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
                              a named field list, used when fields= is absent

  format=${FORMATS.join("|")}   (default csv)
  delimiter=;                 override/define the delimiter (required for dsv)
  ns=g                        XML only: prefix every tag, as Merchant Center
                              does. Undeclared, exactly like the real thing
  rows=100000                 row count (default 1000)
  bytes=5000000               produce exactly N bytes instead of N rows. Also what
                              enables Content-Length + Range/206 (offsets need a
                              known total). Without it: chunked, and no ranges.
  from=0                      first row index
  seed=1                      deterministic content seed
  four tiers of damage, each a fraction of rows and each testing one thing:

  bad=0.01                    the row parses, the values are junk. One of a menu
                              per field kind, so no two bad rows read alike
  messy=0.05                  legal but hostile encoding — CDATA, entity and
                              character references, comments, processing
                              instructions, over-quoted CSV, CRLF, \\u escapes,
                              reordered keys. The row must still read CORRECTLY
  malformed=0.01              the element is damaged, the document is not: the
                              parser is meant to skip it and carry on. Not
                              available for format=xml, which has no skip path
  broken=0.001                unrecoverable — unclosed tags, unterminated quotes,
                              nesting that never closes. Poisons the rest of the
                              document by design; a run must not report success.
                              CSV cannot throw, so there it means lost rows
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
  etag=none                   serve no validator at all, the way plenty of origins
                              don't. A poller can only diff such a feed by size
  status=500                  force an HTTP status, empty body
  headStatus=405              force a status on HEAD only, leaving GET working —
                              an origin that answers metadata with "not allowed"
  retryAfter=1                seconds, on a forced status. 429 and 503 carry one
                              in the wild and a scheduler spends it

Same params always produce byte-identical output (except throttling/timing).
A field's value depends only on its own name and the row index, so adding or
removing a field never shifts what the others generate.

field kinds:
${KIND_NAMES.join(" ")}

countryCode, currency, locale and every price* kind read the same per-row
context, so they always agree with each other. JP is in the pool on purpose:
zero decimal places is where naive price coercion breaks.
`;

const num = (v: string | null) =>
	v === null || v === "" ? undefined : Number(v);

/** Same rule as a field name: it becomes part of a tag. */
function nsFrom(q: URLSearchParams): string | undefined {
	const ns = q.get("ns");
	if (!ns) return undefined;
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

/** `format` and `schema` are always resolved here, so nothing downstream re-defaults them. */
function options(
	q: URLSearchParams,
): FeedOptions & { format: FormatName; schema: Schema } {
	const format = q.get("format") ?? "csv";
	if (!isFormat(format)) throw new Error(`unknown format: ${format}`);
	return {
		format,
		delimiter: q.get("delimiter") ?? undefined,
		schema: schemaFrom(q),
		ns: nsFrom(q),
		rows: num(q.get("rows")),
		bytes: num(q.get("bytes")),
		from: num(q.get("from")),
		seed: num(q.get("seed")),
		bad: num(q.get("bad")),
		messy: num(q.get("messy")),
		malformed: num(q.get("malformed")),
		broken: num(q.get("broken")),
		bps: num(q.get("bps")),
		chunk: num(q.get("chunk")),
		ttfb: num(q.get("ttfb")),
		abortAt: num(q.get("abortAt")),
	};
}

export function handle(req: Request): Response {
	const url = new URL(req.url);
	if (url.pathname === "/")
		return new Response(USAGE, { headers: { "content-type": "text/plain" } });
	if (url.pathname !== "/feed")
		return new Response("not found", { status: 404 });

	const q = url.searchParams;
	const retryAfter = q.get("retryAfter");
	const forced = num(q.get("status"));
	const headForced =
		req.method === "HEAD" ? num(q.get("headStatus")) : undefined;
	const status = headForced ?? forced;
	if (status && status >= 400) {
		return new Response(`forced ${status}`, {
			status,
			headers: retryAfter ? { "retry-after": retryAfter } : undefined,
		});
	}

	let opts: ReturnType<typeof options>;
	let s: ReturnType<typeof serializer>;
	try {
		opts = options(q);
		s = serializer(opts.format, opts.schema, opts.delimiter, opts.ns);
		checkTiers(s, opts.format, opts);
	} catch (e) {
		return new Response(String(e instanceof Error ? e.message : e), {
			status: 400,
		});
	}

	// An object is a .csv.gz the caller decompresses; transport is content-encoding, which fetch undoes.
	const gz = q.get("gzip");
	const gzTransport = gz === "transport";
	const gzObject = !!gz && !gzTransport;

	const headers = new Headers({
		"content-type": gzObject ? "application/gzip" : s.contentType,
		"content-disposition": `inline; filename="feed.${s.ext}${gzObject ? ".gz" : ""}"`,
		"cache-control": "no-store",
	});
	// Same params always produce the same bytes, so this validator is honest.
	const etag =
		q.get("etag") === "none"
			? undefined
			: `${q.get("etag") === "weak" ? "W/" : ""}"${createHash("sha1").update(url.search).digest("base64url").slice(0, 12)}"`;
	if (etag) headers.set("etag", etag);

	// Strong comparison, per RFC 9110 13.1.1: a weak tag never matches.
	const ifMatch = req.headers.get("if-match");
	if (ifMatch && ifMatch !== "*") {
		const matched =
			etag !== undefined &&
			!etag.startsWith("W/") &&
			ifMatch.split(",").some((t) => t.trim() === etag);
		if (!matched) return new Response("etag mismatch", { status: 412 });
	}

	// If-None-Match is the opposite question, and RFC 9110 13.1.2 answers it with weak
	// comparison: W/"x" and "x" are the same object here, unlike above.
	const ifNoneMatch = req.headers.get("if-none-match");
	if (etag !== undefined && ifNoneMatch) {
		const weak = (t: string) => t.trim().replace(/^W\//, "");
		if (
			ifNoneMatch === "*" ||
			ifNoneMatch.split(",").some((t) => weak(t) === weak(etag))
		) {
			// 304 carries the validator and no body, per RFC 9110 15.4.5.
			return new Response(null, { status: 304, headers: { etag } });
		}
	}

	// Range needs a known total: only `bytes` gives one without generating the whole feed.
	const total = gz ? undefined : opts.bytes;
	const range =
		total !== undefined
			? parseRange(req.headers.get("range"), total)
			: undefined;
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
		// @types/node 25 types the pair over `NonSharedUint8Array`; CompressionStream is
		// declared over `BufferSource`. One object at runtime, two spellings in the types.
		body = body.pipeThrough(
			new CompressionStream("gzip") as unknown as TransformStream<
				Uint8Array,
				Uint8Array
			>,
		);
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
	const end = m[1]
		? m[2]
			? Math.min(Number(m[2]), total - 1)
			: total - 1
		: total - 1;
	if (start < 0 || start >= total || end < start) return "unsatisfiable";
	return { start, end };
}

if (import.meta.main) {
	// HOST=0.0.0.0 to reach it from another container; loopback otherwise.
	const { origin } = await serve(
		handle,
		Number(process.env.PORT ?? 8787),
		process.env.HOST,
	);
	console.log(`fixtures on ${origin}`);
}
