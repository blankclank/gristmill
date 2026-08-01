import type { StandardSchemaV1 } from "@standard-schema/spec";
import { decompressed, type Decompress } from "./decompress.ts";
import { createLogger, noopLogger, type Logger } from "./logger.ts";
import { createMetrics, logReport, type Report } from "./metrics.ts";
import type { SourceReader, SourceRef, SourceStat } from "./ports.ts";
import { emptyIssues, validateBatch, type IssueSummary } from "./validate.ts";

/** Fresh per batch, so an async sink cannot read a later batch's numbers. */
export type Ctx = {
  count: (name: string, n?: number) => void;
  log: Logger;
  /** Rows parsed through the end of this batch, across resumes. Hand back as `startRow`. */
  rowsRead: number;
  /** The etag `rowsRead` belongs to. */
  source: SourceStat;
};

export type RunReport = Report & { issues: IssueSummary; source: SourceStat };

type Common<Raw> = {
  source: SourceReader;
  ref: SourceRef;
  parse: (bytes: ReadableStream<Uint8Array>, ctx: Ctx) => ReadableStream<Raw>;
  batchSize?: number;
  /** Bytes handed to `parse` per read. Default 64 KiB, must be >= 1. */
  chunkBytes?: number;
  /** Resume: drop this many parsed rows. Safe to under-estimate, fatal to over-estimate. */
  startRow?: number;
  /** For a compressed *object*, not `Content-Encoding`. Only needed for deflate. */
  decompress?: Decompress;
  /** Cancels the read between batches, never mid-flush. */
  signal?: AbortSignal;
  logger?: Logger;
  /** Return the report without logging it. */
  quiet?: boolean;
};

export type ValidatedOptions<Raw, Out> = Common<Raw> & {
  normalize?: (raw: Raw) => unknown;
  schema: StandardSchemaV1<unknown, Out>;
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

export type PipelineOptions<Raw, Out> = ValidatedOptions<Raw, Out> | RawOptions<Raw>;

/**
 * source -> parse -> batch -> sink, with the instrumentation built in.
 *
 * ponytail: batches on row count only. DESIGN.md's "N rows or M ms" matters for
 * trickling sources; a file always has the next row ready. Add the timer when a
 * streaming ingress lands.
 */
export function run<Raw, Out>(opts: ValidatedOptions<Raw, Out>): Promise<RunReport>;
export function run<Raw>(opts: RawOptions<Raw>): Promise<RunReport>;

// Overloads rather than a bare union: a union gives the sink's parameter no
// contextual type, so every caller would have to annotate it.
export async function run<Raw, Out>(opts: PipelineOptions<Raw, Out>): Promise<RunReport> {
  const {
    source, ref, parse, normalize, schema, decompress, signal,
    batchSize = 1000, chunkBytes = 64 * 1024, sampleIssues = 500, startRow = 0,
  } = opts;
  if (!(chunkBytes >= 1)) throw new Error(`chunkBytes must be at least 1, got: ${chunkBytes}`);
  if (!(startRow >= 0)) throw new Error(`startRow must not be negative, got: ${startRow}`);
  const sink = opts.sink as (batch: unknown[], ctx: Ctx) => void | Promise<void>;
  const log = (opts.logger ?? (opts.quiet ? noopLogger : createLogger())).child({ uri: ref.uri });
  const metrics = createMetrics({ logger: log });
  const count = (name: string, n?: number) => metrics.count(name, n);
  const issues = emptyIssues();

  signal?.throwIfAborted();

  const { stream: body, stat } = await phase("open", () => source.open(ref));
  log.info("source", {
    sizeMb: stat.size === undefined ? "unknown" : +(stat.size / 1e6).toFixed(1),
    resumable: stat.acceptsRanges,
    etag: stat.etag,
  });

  if (startRow > 0) {
    log.info("resuming", { startRow, pinned: ref.etag });
    if (!ref.etag) log.warn("resuming without a pinned etag — a changed feed skips the wrong rows");
  }
  let toSkip = startRow;

  let bytes = 0;
  let lastBytes = 0;

  let batch: Raw[] = [];
  let rowsSeen = 0;
  let loopStart = metrics.now();
  let fetchMs = 0;
  let pullStartedAt: number | null = null;

  /**
   * Charge the outstanding read up to `until`, clamped to the current window: a
   * read stays in flight across a flush, so charging it end to end bills the
   * flush to `fetch` and parse absorbs the error twice.
   */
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
      inputs = batch.map(normalize);
      normalizeMs = metrics.now() - t;
      metrics.record("normalize", normalizeMs);
    }

    let rows: Out[];
    let validateMs = 0;
    if (schema) {
      const t = metrics.now();
      rows = await validateBatch(schema, inputs, startRow + rowsSeen, issues, sampleIssues);
      validateMs = metrics.now() - t;
      metrics.record("validate", validateMs);
    } else {
      rows = inputs as Out[];
    }

    const sinkAt = metrics.now();
    await sink(rows, { count, log, source: stat, rowsRead: startRow + rowsSeen + batch.length });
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
  // A listener added after the abort never fires, and `open` is long enough to
  // abort inside it.
  if (signal?.aborted) onAbort();

  let reader: ReadableStreamDefaultReader<Raw> | undefined;
  try {
    const input = await decompressed(counted, decompress);
    reader = parse(input, { count, log, source: stat, rowsRead: startRow }).getReader();
    for (;;) {
      const { done, value } = await reader.read();
      // Before `done`: a cancelled read also reports done.
      signal?.throwIfAborted();
      if (done) break;
      if (rowsSeen === 0 && batch.length === 0) metrics.markFirstRow();
      if (toSkip > 0) {
        toSkip--;
        continue;
      }
      batch.push(value);
      if (batch.length >= batchSize) await flush();
    }
    if (batch.length) await flush();
    else closeReadWindow();
    // A run that sank nothing looks exactly like one that finished.
    if (toSkip > 0) {
      throw new Error(
        `resume at row ${startRow}, but the feed ended after ${startRow - toSkip} rows`,
      );
    }
    if (startRow > 0) metrics.count("rowsSkipped", startRow);
  } catch (err) {
    await reader?.cancel().catch(() => {});
    if (signal?.aborted && err === signal.reason) {
      log.info("cancelled", { rows: metrics.report().rows });
    } else {
      log.error("ingest failed", { err, rows: metrics.report().rows });
    }
    throw err;
  } finally {
    signal?.removeEventListener("abort", onAbort);
  }

  const report: RunReport = { ...metrics.report(), issues, source: stat };
  if (!opts.quiet) {
    logReport(log, report, issues.rows ? { rejected: issues.rows } : undefined);
    if (issues.rows) log.warn("rejected rows", { byPath: issues.byPath });
  }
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
