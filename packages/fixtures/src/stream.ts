import { serializer, type FormatName } from "./formats.ts";
import { product } from "./rows.ts";

export type FeedOptions = {
  format?: FormatName;
  delimiter?: string;
  /** Row count. Ignored when `bytes` is set. */
  rows?: number;
  /** Produce exactly this many bytes. Wins over `rows`. Last row may be torn. */
  bytes?: number;
  /** Serve only bytes [byteStart, byteEnd) of the feed — HTTP Range support. */
  byteStart?: number;
  byteEnd?: number;
  /** First row index — lets a caller fake a resumed read. */
  from?: number;
  seed?: number;
  /**
   * Fraction of rows that are invalid but well-formed, 0..1. The document still
   * parses; these rows fail validation. Deterministic per index.
   */
  bad?: number;
  /**
   * Fraction of rows that are structurally corrupt, 0..1. Unclosed tags,
   * unterminated quotes — poisons the rest of the document by design.
   */
  broken?: number;
  /** Throttle to N bytes/sec. Undefined = full speed. */
  bps?: number;
  /** Bytes per enqueue. Default 64 KiB. */
  chunk?: number;
  /** Delay before the first byte, ms. */
  ttfb?: number;
  /** Error the stream after ~N bytes, to exercise resume. */
  abortAt?: number;
};

const enc = new TextEncoder();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Deterministic "is this row defective?" — no state, so any range of rows agrees.
// `salt` keeps the bad and broken selections independent.
function defective(index: number, ratio: number, salt: number): boolean {
  if (ratio <= 0) return false;
  let h = Math.imul(index ^ salt, 0x85ebca6b);
  h ^= h >>> 13;
  return ((h >>> 0) % 10000) / 10000 < ratio;
}

export function feed(opts: FeedOptions = {}): ReadableStream<Uint8Array> {
  const {
    format = "csv", delimiter, rows = 1000, bytes, from = 0, seed = 1,
    bad = 0, broken = 0, bps, chunk = 64 * 1024, ttfb = 0, abortAt,
    byteStart = 0, byteEnd,
  } = opts;

  const s = serializer(format, delimiter);
  let index = from;
  let emitted = 0;
  let produced = 0; // absolute bytes generated, before windowing
  let sent = 0;     // bytes actually enqueued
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
      // Loops because a chunk can fall entirely before byteStart — seeking to a
      // byte offset means generating and discarding, rows are variable width.
      for (;;) {
        while (pendingBytes < chunk && !done) {
          if (more()) {
            const p = product(index, seed);
            const write =
              defective(index, broken, 0x1f83d9ab) ? s.brokenRow
              : defective(index, bad, 0x9e3779b9) ? s.badRow
              : s.row;
            push(write(p, emitted));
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

/** Exact byte length of a feed. Generates it — fine for fixtures, not for feeds. */
export async function feedSize(opts: FeedOptions = {}): Promise<number> {
  if (opts.bytes !== undefined && opts.byteStart === undefined && opts.byteEnd === undefined) {
    return opts.bytes;
  }
  let n = 0;
  for await (const c of feed(opts) as unknown as AsyncIterable<Uint8Array>) n += c.byteLength;
  return n;
}

/** Whole feed as a string. Test/inspection only — never on a real ingest path. */
export async function feedText(opts: FeedOptions = {}): Promise<string> {
  return new Response(feed(opts)).text();
}
