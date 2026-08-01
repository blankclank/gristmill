import { rng } from "./fields.ts";
import { serializer, type FormatName, type Render, type Serializer } from "./formats.ts";
import { defaultSchema, makeRow, type Schema } from "./schema.ts";

export type FeedOptions = {
  format?: FormatName;
  delimiter?: string;
  schema?: Schema;
  ns?: string;
  rows?: number;
  /** Produce exactly this many bytes. Wins over `rows`. Last row may be torn. */
  bytes?: number;
  /** Serve only bytes [byteStart, byteEnd) of the feed — HTTP Range support. */
  byteStart?: number;
  byteEnd?: number;
  from?: number;
  seed?: number;
  /** Fraction of rows invalid but well-formed, 0..1. Deterministic per index. */
  bad?: number;
  /** Fraction of rows encoded legally but hostilely — must still read correctly. */
  messy?: number;
  /** Fraction of rows the parser must skip and carry on from. Not for XML. */
  malformed?: number;
  /** Fraction of rows structurally corrupt, 0..1 — poisons the rest of the document. */
  broken?: number;
  bps?: number;
  chunk?: number;
  ttfb?: number;
  abortAt?: number;
};

const enc = new TextEncoder();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// No state, so any range of rows agrees. `salt` keeps the tiers independent.
function defective(index: number, ratio: number, salt: number): boolean {
  if (ratio <= 0) return false;
  let h = Math.imul(index ^ salt, 0x85ebca6b);
  h ^= h >>> 13;
  return ((h >>> 0) % 10000) / 10000 < ratio;
}

/** A tier the format cannot render is an error, not silently clean rows. */
function need(render: Render | undefined, tier: string, format: FormatName): Render {
  if (!render) throw new Error(`format=${format} has no ${tier} rows`);
  return render;
}

export function checkTiers(s: Serializer, format: FormatName, opts: FeedOptions): void {
  if (opts.malformed) need(s.malformedRow, "malformed", format);
  if (opts.messy) need(s.messyRow, "messy", format);
}

type Tiers = { messy: number; malformed: number; broken: number };

/** Broken beats malformed beats messy: one row carries one kind of damage. */
function renderer(s: Serializer, format: FormatName, index: number, t: Tiers): Render {
  if (defective(index, t.broken, 0x1f83d9ab)) return s.brokenRow;
  if (defective(index, t.malformed, 0x27d4eb2f)) return need(s.malformedRow, "malformed", format);
  if (defective(index, t.messy, 0xc2b2ae35)) return need(s.messyRow, "messy", format);
  return s.row;
}

export function feed(opts: FeedOptions = {}): ReadableStream<Uint8Array> {
  const {
    format = "csv", delimiter, rows = 1000, bytes, from = 0, seed = 1,
    bad = 0, bps, chunk = 64 * 1024, ttfb = 0, abortAt,
    byteStart = 0, byteEnd, schema = defaultSchema(), ns,
    messy = 0, malformed = 0, broken = 0,
  } = opts;

  const s = serializer(format, schema, delimiter, ns);
  const tiers = { messy, malformed, broken };

  // Eagerly, so an unsupported tier fails before a byte rather than mid-body.
  checkTiers(s, format, opts);

  let index = from;
  let emitted = 0;
  let produced = 0; // generated, before windowing
  let sent = 0;     // enqueued
  let started = 0;
  let done = false;

  const pending: Uint8Array[] = [];
  let pendingBytes = 0;

  const push = (str: string) => {
    const b = enc.encode(str);
    pending.push(b);
    pendingBytes += b.byteLength;
  };

  const take = (): Uint8Array => {
    const out = new Uint8Array(pendingBytes);
    let o = 0;
    for (const b of pending) { out.set(b, o); o += b.byteLength; }
    pending.length = 0;
    pendingBytes = 0;
    return out;
  };

  const stop = byteEnd ?? bytes ?? Infinity;
  const more = () => (bytes !== undefined ? produced + pendingBytes < bytes : emitted < rows);

  return new ReadableStream<Uint8Array>({
    async start() {
      if (ttfb > 0) await sleep(ttfb);
      started = Date.now();
      if (s.head) push(s.head());
    },

    async pull(controller) {
      // Loops because a chunk can fall entirely before byteStart: rows are
      // variable width, so seeking means generating and discarding.
      for (;;) {
        while (pendingBytes < chunk && !done) {
          if (more()) {
            const row = makeRow(schema, index, seed, defective(index, bad, 0x9e3779b9));
            const rand = rng(Math.imul(index, 0x27d4eb2d) ^ seed);
            push(renderer(s, format, index, tiers)(row, emitted, rand));
            index++;
            emitted++;
          } else {
            if (s.tail) push(s.tail());
            done = true;
          }
        }

        const out = take();
        const at = produced;
        produced += out.byteLength;

        // Clip to the requested window. `bytes` is exact: a torn last row is
        // the price of a known Content-Length.
        const lo = Math.max(0, byteStart - at);
        const hi = Math.min(out.byteLength, stop - at);
        const finished = done || produced >= stop;

        if (hi > lo) {
          const slice = out.subarray(lo, hi);
          sent += slice.byteLength;

          if (abortAt !== undefined && sent >= abortAt) {
            controller.error(new Error(`fixture abort at ${sent} bytes`));
            return;
          }
          if (bps) {
            const owed = (sent / bps) * 1000 - (Date.now() - started);
            if (owed > 0) await sleep(owed);
          }

          controller.enqueue(slice);
          if (finished) controller.close();
          return;
        }

        if (finished) {
          controller.close();
          return;
        }
      }
    },
  });
}
