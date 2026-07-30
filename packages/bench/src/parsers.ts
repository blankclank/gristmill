#!/usr/bin/env node
// Which CSV and XML parser, and is writing our own worth it?
//
// The published numbers all measure "parse this string", which the pipeline
// never has — it has 64 KB chunks and a promise that memory stays flat on a
// 40 GB file. That is what this measures instead.
//
// The rankings here were originally taken on JavaScriptCore, under Bun. They
// have not been re-taken since the move to Node, and V8 is where the published
// numbers come from, so the imported ones may well invert. See PLAN.md item 12.
//
// Only streaming parsers are here. PapaParse and csv-simple-parser are the fast
// ones people reach for and both need the whole document in memory, which fails
// the hard constraint before throughput is worth measuring — a number for them
// would only invite someone to trade the constraint away.
//
//   pnpm bench:parsers

import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { parse as csvParse } from "csv-parse/stream";
import { inferSchema, initParser } from "udsv";
import { SaxesParser } from "saxes";
import { SaxEventType, SAXParser } from "sax-wasm";
import { Parser as HtmlParser } from "htmlparser2";
// Ships no types. Kept in the table as a documented rejection, not a candidate.
// @ts-expect-error -- no declaration file
import Saxophone from "saxophone";
import { csvRows, xmlRows } from "@gristmill/parsers";
import { feed } from "@gristmill/fixtures";

const ROWS = 200_000;
const REPEATS = 3;
const CHUNK = 64 * 1024; // what an HTTP body actually hands over

type Row = Record<string, string>;

// ---------------------------------------------------------------- inputs

const bytesOf = async (s: ReadableStream<Uint8Array>) => new Uint8Array(await new Response(s).arrayBuffer());

const csvBytes = await bytesOf(feed({ rows: ROWS }));
const xmlBytes = await bytesOf(feed({ rows: ROWS, format: "xml" }));
const decoder = new TextDecoder();

function* chunks(bytes: Uint8Array): Generator<Uint8Array> {
  for (let at = 0; at < bytes.byteLength; at += CHUNK) yield bytes.subarray(at, at + CHUNK);
}

// ---------------------------------------------------------------- candidates

type Candidate = { name: string; run: () => Promise<number> | number };

const bytesStream = (bytes: Uint8Array) =>
  new ReadableStream<Uint8Array>({
    start(c) {
      for (const chunk of chunks(bytes)) c.enqueue(chunk);
      c.close();
    },
  });

/** Drain a shipped parser and count the rows that carry an id. */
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
    csvParse({ columns: true, bom: true, relax_column_count: true }) as unknown as TransformStream<
      Uint8Array,
      Row
    >,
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
      // onData per row, so nothing accumulates — the streaming comparison would
      // be meaningless if uDSV were quietly building the whole array.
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

// ---------------------------------------------------------------- XML

const wasm = await readFile(fileURLToPath(import.meta.resolve("sax-wasm/lib/sax-wasm.wasm")));

const xmlCandidates: Candidate[] = [
  // Ours builds the rows as well. Every other entry here only counts tags and
  // throws the document away, so they are all being flattered: the honest
  // comparison is ours against a tags-only number, and it still wins all but
  // one of them.
  { name: "ours (shipping)", run: () => countOurs(xmlRows(bytesStream(xmlBytes))) },

  {
    // What ours replaced, and correct — the reason to leave was allocation, not
    // behaviour: an object per element and a string per text fragment, which
    // packages/bench/src/memory.ts saw as peak RSS climbing with feed length.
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
    // Faster than saxes and unusable: in xmlMode it still applies HTML error
    // recovery, so `<item><title>dangling<item>` is repaired by inventing the
    // close tags (id,id,item,title,item,feed) instead of failing. A corrupt
    // feed would yield plausible rows with silently wrong nesting.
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
    // The fastest thing measured here and the least usable: it does not decode
    // entities (`Steel &amp; Oak` and `caf&#233;` arrive raw), hands attributes
    // back as an unparsed string, and on malformed input it neither errors nor
    // finishes — the run hangs.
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

// ---------------------------------------------------------------- run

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
  // Widths kept next to the row that uses them, because the header drifted out
  // of alignment the first time a candidate got a longer name.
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

console.log(`Node ${process.version} (V8), ${CHUNK / 1024} KB chunks`);
await table("CSV", csvBytes.byteLength / 1e6, csvCandidates);
await table("XML", xmlBytes.byteLength / 1e6, xmlCandidates);
