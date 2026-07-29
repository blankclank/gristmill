import type { StandardSchemaV1 } from "@standard-schema/spec";
import { createLogger, noopLogger, type Logger } from "./logger.ts";
import { createMetrics, logReport, type Report } from "./metrics.ts";
import type { SourceReader, SourceRef } from "./ports.ts";
import { emptyIssues, validateBatch, type IssueSummary } from "./validate.ts";

/** Handed to parse and sink so their tallies land in the returned Report. */
export type Ctx = {
  count: (name: string, n?: number) => void;
  log: Logger;
};

export type RunReport = Report & { issues: IssueSummary };

type Common<Raw> = {
  source: SourceReader;
  ref: SourceRef;
  /** Bytes in, rows out. One per format; see @gristmill/parsers. */
  parse: (bytes: ReadableStream<Uint8Array>, ctx: Ctx) => ReadableStream<Raw>;
  batchSize?: number;
  /**
   * Cap on the bytes handed to `parse` per read. Default 64 KiB.
   *
   * A source is free to answer a read with whatever it has: `fetch` coalesces,
   * and against a fast server it returns megabytes however the server wrote
   * them. Nothing overflows, but every stage downstream sizes its working set
   * to one chunk — a parser decodes it into a string twice its width — so the
   * chunk, not the batch, is what a read costs.
   *
   * The effect is modest and the default is not a cliff. 500k XML rows, one
   * process per size, changing nothing else: 16 KiB -> 144 MB, 64 KiB -> 154 MB,
   * 512 KiB -> 170 MB, 4.6 MB -> 170 MB and 12% slower. What it really buys is
   * that the number is ours rather than the server's — a source answering with
   * 50 MB writes cannot decide this process's working set.
   *
   * Splitting costs nothing: the slices are views on the source's buffer.
   *
   * Must be at least one byte. Zero would hand `parse` an empty slice without
   * ever advancing, which is a hang rather than a slow run.
   */
  chunkBytes?: number;
  logger?: Logger;
  /** Return the report without logging it. */
  quiet?: boolean;
};

/**
 * A schema types the sink. `normalize` prepares rows for it, so its output is
 * unknown until the schema says otherwise.
 */
export type ValidatedOptions<Raw, Out> = Common<Raw> & {
  /**
   * "12,99 zł" -> 1299, and whatever else turns this feed's shape into the one
   * the schema describes. See @gristmill/coerce.
   *
   * Not folded into the schema: one schema per domain, one normalize per feed.
   * Also the faster placement — DESIGN.md, `bun run bench:coerce`.
   */
  normalize?: (raw: Raw) => unknown;
  /**
   * Any Standard Schema — Zod, Valibot, ArkType, TypeBox+Ajv, or 20 lines of
   * your own. The pipeline depends on the spec, never on a validator.
   */
  schema: StandardSchemaV1<unknown, Out>;
  sink: (batch: Out[], ctx: Ctx) => void | Promise<void>;
  /** Issues kept for inspection. Counts are always complete. Default 500. */
  sampleIssues?: number;
};

/** No schema, so the sink gets rows exactly as the parser produced them. */
export type RawOptions<Raw> = Common<Raw> & {
  /**
   * No schema, so no normalize: its output would have no type to become, and
   * the sink would still be told it had raw rows. Transform inside `parse`
   * instead, where the stream's element type follows along.
   */
  normalize?: never;
  schema?: never;
  sampleIssues?: never;
  sink: (batch: Raw[], ctx: Ctx) => void | Promise<void>;
};

export type PipelineOptions<Raw, Out> = ValidatedOptions<Raw, Out> | RawOptions<Raw>;

/**
 * source -> parse -> batch -> sink, with the instrumentation built in. Callers
 * supply the three moving parts and get logs and metrics without wiring them,
 * because a stage nobody remembered to time is a stage nobody can profile.
 *
 * ponytail: batches on row count only. DESIGN.md's "N rows or M ms" matters for
 * trickling sources; a file always has the next row ready. Add the timer when a
 * streaming ingress lands.
 */
export function run<Raw, Out>(opts: ValidatedOptions<Raw, Out>): Promise<RunReport>;
export function run<Raw>(opts: RawOptions<Raw>): Promise<RunReport>;

// Overloads rather than a bare union: a union of object types does not give the
// sink's parameter a contextual type, so every caller would have to annotate it.
export async function run<Raw, Out>(opts: PipelineOptions<Raw, Out>): Promise<RunReport> {
  const {
    source, ref, parse, normalize, schema,
    batchSize = 1000, chunkBytes = 64 * 1024, sampleIssues = 500,
  } = opts;
  if (!(chunkBytes >= 1)) throw new Error(`chunkBytes must be at least 1, got: ${chunkBytes}`);
  // The overloads above already proved sink matches whatever ran last.
  const sink = opts.sink as (batch: unknown[], ctx: Ctx) => void | Promise<void>;
  const log = (opts.logger ?? (opts.quiet ? noopLogger : createLogger())).child({ uri: ref.uri });
  const metrics = createMetrics({ logger: log });
  const ctx: Ctx = { count: (name, n) => metrics.count(name, n), log };
  const issues = emptyIssues();

  const stat = await phase("stat", () => source.stat(ref));
  log.info("source", {
    sizeMb: stat.size === undefined ? "unknown" : +(stat.size / 1e6).toFixed(1),
    resumable: stat.acceptsRanges,
    etag: stat.etag,
  });

  // Pin the version we statted: a feed replaced mid-read should fail loudly,
  // not blend two files into one import.
  const body = await phase("open", () => source.open({ ...ref, etag: ref.etag ?? stat.etag }));

  let bytes = 0;
  let lastBytes = 0;

  let batch: Raw[] = [];
  let rowsSeen = 0;
  /** Start of the current read window. Everything in it is fetch or parse. */
  let loopStart = metrics.now();
  let fetchMs = 0;
  /** When the outstanding read began, or null if none is in flight. */
  let pullStartedAt: number | null = null;

  /**
   * Charge the outstanding read up to `until`, counting only the part that fell
   * inside the current window.
   *
   * The clamp is the whole point. A read stays in flight across a flush, so
   * charging it end to end would bill normalize, validate and sink to `fetch` —
   * and since parse is the remainder, parse would absorb the error twice.
   * Measured on a probe with 200ms of parsing and 150ms of flush work: fetch
   * 138ms / parse 81ms unclamped, against a truth of ~13ms and 200ms.
   */
  const chargeFetch = (until: number) => {
    if (pullStartedAt === null) return;
    fetchMs += until - Math.max(pullStartedAt, loopStart);
    // Whatever comes after this instant belongs to the next window.
    pullStartedAt = until;
  };

  // A pull source rather than a pipeThrough, so the await below is the real
  // answer to "we asked for bytes, how long until they arrived". `pull` is not
  // called while the consumer is busy or full, so backpressure stays out of it.
  const source_ = body.getReader();
  /** The part of the last read not handed downstream yet. See `chunkBytes`. */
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
        // Counted once, where the bytes actually arrived.
        bytes += value.byteLength;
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

  /**
   * Close the read window: whatever wasn't waiting for bytes was parsing.
   * Returns the split so the batch log can show it.
   */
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

    // Normalize and validate are separate timed phases because "where did the
    // run go" is the question the report exists to answer, and coercion and
    // validation fail that question differently. Timed by hand rather than with
    // metrics.phase so this batch's own numbers can reach the debug line.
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
      // `issues.rows` is the only rejection count. A second one in `counts`
      // would be a separate tally of the same fact, free to disagree.
      rows = await validateBatch(schema, inputs, rowsSeen, issues, sampleIssues);
      validateMs = metrics.now() - t;
      metrics.record("validate", validateMs);
    } else {
      rows = inputs as Out[];
    }

    const sinkAt = metrics.now();
    await sink(rows, ctx);
    const sinkMs = metrics.now() - sinkAt;
    metrics.record("sink", sinkMs);

    // Throughput counts rows read, not rows written: a rejected row still cost
    // everything up to the sink. `issues.rows` is the difference.
    metrics.observe(batch.length, bytes - lastBytes);
    rowsSeen += batch.length;
    lastBytes = bytes;
    // The same breakdown the report ends with, per batch: a run whose average
    // looks fine can still be one slow batch in ten, and the average hides it.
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

  // Reader loop rather than `for await`: an explicit cancel on failure is what
  // closes the socket instead of leaking it.
  const reader = parse(counted, ctx).getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (rowsSeen === 0 && batch.length === 0) metrics.markFirstRow();
      batch.push(value);
      if (batch.length >= batchSize) await flush();
    }
    if (batch.length) await flush();
    else closeReadWindow();
  } catch (err) {
    await reader.cancel().catch(() => {});
    log.error("ingest failed", { err, rows: metrics.report().rows });
    throw err;
  }

  const report: RunReport = { ...metrics.report(), issues };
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
