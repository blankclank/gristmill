import type { StandardSchemaV1 } from "@standard-schema/spec";
import { decompressed, type Decompress } from "./decompress.ts";
import { createLogger, type Logger } from "./logger.ts";
import { createMetrics, logReport, type Report } from "./metrics.ts";
import { TruncatedRead, type SourceReader, type SourceRef, type SourceStat } from "./ports.ts";
import { emptyIssues, validateBatch, type Draft, type IssueSummary } from "./validate.ts";

export type Ctx = {
  count: (name: string, n?: number) => void;
  /** Starts a caller-owned timer against the report's own clock. Call the result to stop it. */
  time: (name: string) => () => void;
  log: Logger;
};

export type RunReport = Report & { issues: IssueSummary; source: SourceStat };

type Common<Raw> = {
  source: SourceReader;
  ref: SourceRef;
  parse: (bytes: ReadableStream<Uint8Array>, ctx: Ctx) => ReadableStream<Raw>;
  batchSize?: number;
  /** Bytes handed to `parse` per read. Default 64 KiB, must be >= 1. */
  chunkBytes?: number;
  /** For a compressed *object*, not `Content-Encoding`. Only needed for deflate. */
  decompress?: Decompress;
  /** Cancels the read between batches, never mid-flush. */
  signal?: AbortSignal;
  /** Defaults to a stdout logger. Pass `noopLogger` for a silent run. */
  logger?: Logger;
};

export type ValidatedOptions<Raw, Out, In = unknown> = Common<Raw> & {
  normalize?: (raw: Raw, ctx: Ctx) => Draft<NoInfer<In>>;
  schema: StandardSchemaV1<In, Out>;
  sink: (batch: Out[], ctx: Ctx) => void | Promise<void>;
  /** Default 500. Counts are always complete. */
  sampleIssues?: number;
};

export type RawOptions<Raw> = Common<Raw> & {
  normalize?: never;
  schema?: never;
  sampleIssues?: never;
  sink: (batch: Raw[], ctx: Ctx) => void | Promise<void>;
};

export type PipelineOptions<Raw, Out, In = unknown> =
  | ValidatedOptions<Raw, Out, In>
  | RawOptions<Raw>;

/**
 * source -> parse -> batch -> sink.
 *
 * ponytail: batches on row count only; add the "N rows or M ms" timer when a
 * trickling ingress lands.
 */
export function run<Raw, Out, In = unknown>(opts: ValidatedOptions<Raw, Out, In>): Promise<RunReport>;
export function run<Raw>(opts: RawOptions<Raw>): Promise<RunReport>;

// Overloads rather than a bare union: a union gives the sink's parameter no
// contextual type, so every caller would have to annotate it.
export async function run<Raw, Out, In>(opts: PipelineOptions<Raw, Out, In>): Promise<RunReport> {
  const {
    source, ref, parse, normalize, schema, decompress, signal,
    batchSize = 1000, chunkBytes = 64 * 1024, sampleIssues = 500,
  } = opts;
  if (!(chunkBytes >= 1)) throw new Error(`chunkBytes must be at least 1, got: ${chunkBytes}`);
  if (!(batchSize >= 1)) throw new Error(`batchSize must be at least 1, got: ${batchSize}`);
  // One signature for both arms: inside the implementation the overloads are erased, so the
  // union's `Out[] | Raw[]` parameter has no common type to call through.
  const sink = opts.sink as (batch: unknown[], ctx: Ctx) => void | Promise<void>;
  const log = (opts.logger ?? createLogger()).child({ uri: ref.uri });
  const metrics = createMetrics({ logger: log });
  // Detached, not wrapped: neither method reads `this`.
  const ctx: Ctx = { count: metrics.count, time: metrics.time, log };
  const issues = emptyIssues();

  signal?.throwIfAborted();

  const { stream: body, stat } = await phase("open", () => source.open(ref));
  log.info("source", {
    sizeMb: stat.size === undefined ? "unknown" : +(stat.size / 1e6).toFixed(1),
    etag: stat.etag,
  });

  let bytes = 0;
  let lastBytes = 0;

  let batch: Raw[] = [];
  let rowsSeen = 0;
  let loopStart = metrics.now();
  let fetchMs = 0;
  let pullStartedAt: number | null = null;

  /** Clamped to the current window: a read in flight across a flush would bill the flush to `fetch`. */
  const chargeFetch = (until: number) => {
    if (pullStartedAt === null) return;
    fetchMs += until - Math.max(pullStartedAt, loopStart);
    pullStartedAt = until;
  };

  // A pull source rather than a pipeThrough: `pull` isn't called while the
  // consumer is busy, so the await below times arrival and not backpressure.
  const source_ = body.getReader();
  let carry: Uint8Array | null = null;
  let carryAt = 0;

  const counted = new ReadableStream<Uint8Array>({
    async pull(c) {
      if (carry === null) {
        pullStartedAt = metrics.now();
        const { done, value } = await source_.read();
        chargeFetch(metrics.now());
        pullStartedAt = null;
        if (done) return c.close();
        bytes += value.byteLength; // wire bytes, before any decompression
        carry = value;
        carryAt = 0;
      }
      const end = Math.min(carryAt + chunkBytes, carry.byteLength);
      c.enqueue(carry.subarray(carryAt, end));
      carryAt = end;
      if (carryAt >= carry.byteLength) carry = null;
    },
    cancel: (reason) => source_.cancel(reason),
  });

  const closeReadWindow = () => {
    const end = metrics.now();
    chargeFetch(end);
    const parseMs = end - loopStart - fetchMs;
    metrics.record("fetch", fetchMs);
    metrics.record("parse", parseMs);
    return { fetchMs, parseMs };
  };

  const openReadWindow = () => {
    loopStart = metrics.now();
    fetchMs = 0;
  };

  const flush = async () => {
    const read = closeReadWindow();

    let inputs: unknown[] = batch;
    let normalizeMs = 0;
    if (normalize) {
      const t = metrics.now();
      // Not point-free: `map` passes the index, and `normalize` now takes a second parameter.
      inputs = batch.map((raw) => normalize(raw, ctx));
      normalizeMs = metrics.now() - t;
      metrics.record("normalize", normalizeMs);
    }

    let rows: Out[];
    let validateMs = 0;
    if (schema) {
      const t = metrics.now();
      rows = await validateBatch(schema, inputs, rowsSeen, issues, sampleIssues);
      validateMs = metrics.now() - t;
      metrics.record("validate", validateMs);
    } else {
      // Sound by the overloads rather than by this line: no schema means `RawOptions`, whose
      // sink takes `Raw[]`, and `Out` is unbound on that arm.
      rows = inputs as Out[];
    }

    const sinkAt = metrics.now();
    await sink(rows, ctx);
    const sinkMs = metrics.now() - sinkAt;
    metrics.record("sink", sinkMs);

    metrics.observe(batch.length, bytes - lastBytes);
    rowsSeen += batch.length;
    lastBytes = bytes;
    if (log.enabled("debug")) {
      log.debug("batch", {
        rows: batch.length,
        kept: rows.length,
        mb: +(bytes / 1e6).toFixed(1),
        fetchMs: Math.round(read.fetchMs),
        parseMs: Math.round(read.parseMs),
        normalizeMs: Math.round(normalizeMs),
        validateMs: Math.round(validateMs),
        sinkMs: Math.round(sinkMs),
      });
    }
    batch = [];
    openReadWindow();
  };

  // Cancel, not a flag: polling never gets a turn while a read is outstanding.
  const onAbort = () => void source_.cancel(signal?.reason).catch(() => {});
  signal?.addEventListener("abort", onAbort, { once: true });
  // A listener added after the abort never fires.
  if (signal?.aborted) onAbort();

  try {
    const input = await decompressed(counted, decompress);
    for await (const value of parse(input, ctx)) {
      signal?.throwIfAborted();
      if (rowsSeen === 0 && batch.length === 0) metrics.markFirstRow();
      batch.push(value);
      if (batch.length >= batchSize) await flush();
    }
    // A cancelled read reports done, so the loop ends instead of throwing.
    signal?.throwIfAborted();
    if (batch.length) await flush();
    else closeReadWindow();
    // Throws rather than reports: a resolved promise lets the caller upsert a partial feed.
    if (stat.size !== undefined && bytes !== stat.size) {
      throw new TruncatedRead(ref.uri, bytes, stat.size);
    }
  } catch (err) {
    // The socket is this function's to close rather than the throw's to carry back up `parse`:
    // cancel does reach the source through a stream chain built the usual way, but only after
    // however many turns that chain takes, and a `parse` that pipes with `preventCancel` never
    // propagates it at all. Awaited, so on return the read is over.
    await source_.cancel(err).catch(() => {});
    // How far it got, since the report it would have returned dies with the throw.
    const reached = metrics.report();
    const far = { ...reached.counts, rows: reached.rows, rejected: issues.rows };
    if (signal?.aborted && err === signal.reason) {
      log.info("cancelled", far);
    } else {
      log.error("ingest failed", { err, ...far });
    }
    throw err;
  } finally {
    signal?.removeEventListener("abort", onAbort);
  }

  const report: RunReport = { ...metrics.report(), issues, source: stat };
  logReport(log, report, issues.rows ? { rejected: issues.rows } : undefined);
  if (issues.rows) log.warn("rejected rows", { byPath: issues.byPath });
  return report;

  async function phase<T>(name: string, fn: () => Promise<T>): Promise<T> {
    const stop = metrics.phase(name);
    try {
      return await fn();
    } finally {
      stop();
    }
  }
}
