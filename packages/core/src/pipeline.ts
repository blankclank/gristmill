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
   * the schema describes. Hand-written on purpose: schema transforms are the
   * convenient way to coerce and the slow one. See @gristmill/coerce.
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
  const { source, ref, parse, normalize, schema, batchSize = 1000, sampleIssues = 500 } = opts;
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
  let fetchWait = 0;

  // A pull source rather than a pipeThrough, so the await below is the real
  // answer to "we asked for bytes, how long until they arrived". `pull` is not
  // called while the consumer is busy or full, so backpressure and the flush
  // window stay out of this number — which is what separates fetch from parse.
  const source_ = body.getReader();
  const counted = new ReadableStream<Uint8Array>({
    async pull(c) {
      const t = metrics.now();
      const { done, value } = await source_.read();
      fetchWait += metrics.now() - t;
      if (done) return c.close();
      bytes += value.byteLength;
      c.enqueue(value);
    },
    cancel: (reason) => source_.cancel(reason),
  });

  let batch: Raw[] = [];
  let rowsSeen = 0;
  let loopStart = metrics.now();
  let fetchAtLoopStart = 0;

  /** Close the read window: whatever wasn't waiting for bytes was parsing. */
  const closeReadWindow = () => {
    const loopMs = metrics.now() - loopStart;
    const fetchMs = fetchWait - fetchAtLoopStart;
    metrics.record("fetch", fetchMs);
    metrics.record("parse", loopMs - fetchMs);
  };

  const openReadWindow = () => {
    loopStart = metrics.now();
    fetchAtLoopStart = fetchWait;
  };

  const flush = async () => {
    closeReadWindow();

    // Normalize and validate are separate timed phases because "where did the
    // run go" is the question the report exists to answer, and coercion and
    // validation fail that question differently.
    let inputs: unknown[] = batch;
    if (normalize) {
      const stop = metrics.phase("normalize");
      inputs = batch.map(normalize);
      stop();
    }

    let rows: Out[];
    if (schema) {
      const stop = metrics.phase("validate");
      // `issues.rows` is the only rejection count. A second one in `counts`
      // would be a separate tally of the same fact, free to disagree.
      rows = await validateBatch(schema, inputs, rowsSeen, issues, sampleIssues);
      stop();
    } else {
      rows = inputs as Out[];
    }

    const stopSink = metrics.phase("sink");
    await sink(rows, ctx);
    stopSink();

    // Throughput counts rows read, not rows written: a rejected row still cost
    // everything up to the sink. `issues.rows` is the difference.
    metrics.observe(batch.length, bytes - lastBytes);
    rowsSeen += batch.length;
    lastBytes = bytes;
    if (log.enabled("debug")) {
      log.debug("batch", { rows: batch.length, kept: rows.length, mb: +(bytes / 1e6).toFixed(1) });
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
