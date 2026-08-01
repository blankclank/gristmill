#!/usr/bin/env node
// Which parser per format, and is writing our own worth it? Measured in 64 KB
// chunks, the way the pipeline reads. DESIGN.md has the results.
//
// Streaming parsers only — PapaParse and csv-simple-parser buffer the whole
// document, failing the hard constraint before throughput matters.
//
//   pnpm bench:parsers

import { readFile } from "node:fs/promises";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { parse as csvParse } from "csv-parse/stream";
import { parser as jsonParser } from "stream-json";
import { pick } from "stream-json/filters/pick.js";
import { streamArray } from "stream-json/streamers/stream-array.js";
import { inferSchema, initParser } from "udsv";
import { SaxesParser } from "saxes";
import { SaxEventType, SAXParser } from "sax-wasm";
import { Parser as HtmlParser } from "htmlparser2";
// Ships no types. Kept in the table as a documented rejection, not a candidate.
// @ts-expect-error -- no declaration file
import Saxophone from "saxophone";
import { csvRows, jsonRows, jsonlRows, xmlRows } from "@gristmill/parsers";
import { feed } from "@gristmill/fixtures";

const ROWS = 200_000;
const REPEATS = 3;
const CHUNK = 64 * 1024; // what an HTTP body actually hands over

type Row = Record<string, string>;

const bytesOf = async (s: ReadableStream<Uint8Array>) => new Uint8Array(await new Response(s).arrayBuffer());

// Generated only for the tables actually being run: `pnpm bench:parsers json`
// should not spend a minute building a 97 MB XML feed it will not read.
let csvBytes!: Uint8Array;
let xmlBytes!: Uint8Array;
let jsonBytes!: Uint8Array;
let jsonlBytes!: Uint8Array;
const decoder = new TextDecoder();

function* chunks(bytes: Uint8Array): Generator<Uint8Array> {
  for (let at = 0; at < bytes.byteLength; at += CHUNK) yield bytes.subarray(at, at + CHUNK);
}

type Candidate = { name: string; run: () => Promise<number> | number };

const bytesStream = (bytes: Uint8Array) =>
  new ReadableStream<Uint8Array>({
    start(c) {
      for (const chunk of chunks(bytes)) c.enqueue(chunk);
      c.close();
    },
  });

/** Count the rows that carry an id. */
async function countOurs(rows: ReadableStream<{ id?: unknown }>): Promise<number> {
  let n = 0;
  const r = rows.getReader();
  for (;;) {
    const { done, value } = await r.read();
    if (done) return n;
    if (value.id) n++;
  }
}

const countCsvParse = async () => {
  let n = 0;
  const stream = new ReadableStream<Uint8Array>({
    start(c) {
      for (const chunk of chunks(csvBytes)) c.enqueue(chunk);
      c.close();
    },
  }).pipeThrough(
    csvParse({ columns: true, bom: true, relax_column_count: true }) as TransformStream<Uint8Array, Row>,
  );
  const r = stream.getReader();
  for (;;) {
    const { done, value } = await r.read();
    if (done) return n;
    if (value.id) n++;
  }
};

const csvCandidates: Candidate[] = [
  { name: "csv-parse (replaced)", run: countCsvParse },

  { name: "ours (shipping)", run: () => countOurs(csvRows(bytesStream(csvBytes))) },

  {
    name: "uDSV",
    run: () => {
      let n = 0;
      const text = decoder.decode(csvBytes.subarray(0, CHUNK));
      const parser = initParser(inferSchema(text));
      const onRow = (row: Row) => {
        if (row.id) n++;
      };
      for (const chunk of chunks(csvBytes)) {
        parser.chunk<Row>(decoder.decode(chunk, { stream: true }), parser.stringObjs, onRow);
      }
      parser.end();
      return n;
    },
  },
];

let wasm!: Uint8Array;

// Every entry but ours only counts tags and throws the document away, so they
// are all being flattered.
const xmlCandidates: Candidate[] = [
  { name: "ours (shipping)", run: () => countOurs(xmlRows(bytesStream(xmlBytes))) },

  {
    // Correct, but allocates an object per element and a string per text
    // fragment — memory.ts saw that as peak RSS climbing with feed length.
    name: "saxes (replaced), tags only",
    run: () => {
      let n = 0;
      let depth = 0;
      const parser = new SaxesParser({ fragment: false });
      parser.on("opentag", () => {
        if (++depth === 2) n++;
      });
      parser.on("closetag", () => depth--);
      for (const chunk of chunks(xmlBytes)) parser.write(decoder.decode(chunk, { stream: true }));
      parser.close();
      return n;
    },
  },

  {
    // Faster than saxes and unusable: xmlMode still applies HTML error recovery,
    // so a corrupt feed yields plausible rows with silently wrong nesting.
    name: "htmlparser2, tags only",
    run: () => {
      let n = 0;
      let depth = 0;
      const parser = new HtmlParser(
        {
          onopentagname: () => {
            if (++depth === 2) n++;
          },
          onclosetag: () => depth--,
        },
        { xmlMode: true },
      );
      for (const chunk of chunks(xmlBytes)) parser.write(decoder.decode(chunk, { stream: true }));
      parser.end();
      return n;
    },
  },

  {
    // Fastest here and least usable: no entity decoding, attributes handed back
    // unparsed, and malformed input hangs instead of erroring.
    name: "saxophone, tags only",
    run: () =>
      new Promise<number>((resolve, reject) => {
        let n = 0;
        let depth = 0;
        const parser = new Saxophone();
        parser.on("tagopen", (tag: { isSelfClosing: boolean }) => {
          if (++depth === 2) n++;
          if (tag.isSelfClosing) depth--;
        });
        parser.on("tagclose", () => depth--);
        parser.on("error", reject);
        parser.on("finish", () => resolve(n));
        for (const chunk of chunks(xmlBytes)) parser.write(decoder.decode(chunk, { stream: true }));
        parser.end();
      }),
  },

  {
    name: "sax-wasm, tags only",
    run: async () => {
      let n = 0;
      let depth = 0;
      const parser = new SAXParser(SaxEventType.OpenTag | SaxEventType.CloseTag);
      await parser.prepareWasm(new Uint8Array(wasm));
      parser.eventHandler = (event) => {
        if (event === SaxEventType.OpenTag) {
          if (++depth === 2) n++;
        } else depth--;
      };
      for (const chunk of chunks(xmlBytes)) parser.write(chunk);
      parser.end();
      return n;
    },
  },
];

// The fixture wraps its rows in `{"items":[…]}`, which is the shape a JSON feed
// actually ships: an array under a key, alongside a count.
const jsonCandidates: Candidate[] = [
  {
    name: "ours (shipping)",
    run: () => countOurs(jsonRows(bytesStream(jsonBytes), { path: "items" })),
  },

  {
    // Not a candidate: it buffers the whole document, which is the constraint
    // that ruled out PapaParse. Here to price what splitting costs against
    // V8's own parser — the ceiling any hand-written JSON parser is bidding for.
    name: "JSON.parse whole doc",
    run: () => (JSON.parse(decoder.decode(jsonBytes)) as { items: { id?: unknown }[] }).items
      .filter((r) => r.id).length,
  },

  {
    // The library people reach for. Streams correctly, and pays a token event
    // per key and per value for a document we only need cut into elements.
    name: "stream-json",
    run: () =>
      new Promise<number>((resolve, reject) => {
        let n = 0;
        // `asStream()`, not the bare call: those return chain() stages.
        const out = Readable.from(chunks(jsonBytes), { objectMode: false })
          .pipe(jsonParser.asStream())
          .pipe(pick.asStream({ filter: "items" }))
          .pipe(streamArray.asStream());
        out.on("data", (d: { value: { id?: unknown } }) => {
          if (d.value.id) n++;
        });
        out.on("end", () => resolve(n));
        out.on("error", reject);
      }),
  },
];

// No library entry: `stream-json`'s jsonl parser is the same tokeniser priced in
// the JSON table, and nothing else streams newline-delimited JSON without
// buffering. The baseline is the whole argument here anyway.
const jsonlCandidates: Candidate[] = [
  { name: "ours (shipping)", run: () => countOurs(jsonlRows(bytesStream(jsonlBytes))) },

  {
    // Not a candidate: buffers the document. Here to price streaming against
    // the same work done with the file already in memory.
    name: "split + JSON.parse, buffered",
    run: () =>
      decoder
        .decode(jsonlBytes)
        .split("\n")
        .filter((l) => l !== "")
        .filter((l) => (JSON.parse(l) as { id?: unknown }).id).length,
  },
];

async function measure(c: Candidate): Promise<{ ms: number; rows: number }> {
  const t = performance.now();
  const rows = await c.run();
  return { ms: (performance.now() - t), rows };
}

async function table(title: string, mb: number, candidates: Candidate[]) {
  const results: { name: string; ms: number; rows: number }[] = [];
  for (const c of candidates) {
    await measure(c); // warm the JIT
    let best = Infinity;
    let rows = 0;
    for (let i = 0; i < REPEATS; i++) {
      const r = await measure(c);
      rows = r.rows;
      if (r.ms < best) best = r.ms;
    }
    results.push({ name: c.name, ms: best, rows });
  }

  results.sort((a, b) => a.ms - b.ms);
  const fastest = results[0]!.ms;
  console.log(`\n${title} — ${ROWS.toLocaleString()} rows, ${mb.toFixed(0)} MB, best of ${REPEATS}\n`);
  console.log(
    `${"parser".padEnd(28)} ${"rows/sec".padStart(10)} ${"MB/sec".padStart(10)} ` +
      `${"ms".padStart(8)} ${"vs best".padStart(8)} ${"rows".padStart(9)}`,
  );
  for (const r of results) {
    console.log(
      `${r.name.padEnd(28)} ${Math.round(ROWS / (r.ms / 1000)).toLocaleString().padStart(10)} ` +
        `${(mb / (r.ms / 1000)).toFixed(0).padStart(10)} ${r.ms.toFixed(0).padStart(8)} ` +
        `${(r.ms / fastest).toFixed(2).padStart(7)}x ${r.rows.toLocaleString().padStart(9)}`,
    );
  }

  const counts = new Set(results.map((r) => r.rows));
  if (counts.size !== 1) console.log(`\nWARNING: parsers disagree on the row count: ${[...counts].join(", ")}`);
}

// `pnpm bench:parsers` runs every table; `pnpm bench:parsers json xml` runs those.
const only = process.argv.slice(2).map((s) => s.toLowerCase());
const asked = (name: string) => only.length === 0 || only.includes(name);
const FORMATS = ["csv", "xml", "json", "jsonl"];
const unknown = only.filter((n) => !FORMATS.includes(n));
if (unknown.length) {
  throw new Error(`unknown format: ${unknown.join(", ")}. Pick from ${FORMATS.join(", ")}.`);
}

console.log(`Node ${process.version} (V8), ${CHUNK / 1024} KB chunks`);

if (asked("csv")) {
  csvBytes = await bytesOf(feed({ rows: ROWS }));
  await table("CSV", csvBytes.byteLength / 1e6, csvCandidates);
}
if (asked("xml")) {
  xmlBytes = await bytesOf(feed({ rows: ROWS, format: "xml" }));
  wasm = await readFile(fileURLToPath(import.meta.resolve("sax-wasm/lib/sax-wasm.wasm")));
  await table("XML", xmlBytes.byteLength / 1e6, xmlCandidates);
}
if (asked("json")) {
  jsonBytes = await bytesOf(feed({ rows: ROWS, format: "json" }));
  await table("JSON", jsonBytes.byteLength / 1e6, jsonCandidates);
}
if (asked("jsonl")) {
  jsonlBytes = await bytesOf(feed({ rows: ROWS, format: "jsonl" }));
  await table("JSONL", jsonlBytes.byteLength / 1e6, jsonlCandidates);
}
