import type { StandardSchemaV1 } from "@standard-schema/spec";
import { decompressed, type Decompress } from "./decompress.ts";
import { createLogger, noopLogger, type Logger } from "./logger.ts";
import { createMetrics, logReport, type Report } from "./metrics.ts";
import type { SourceReader, SourceRef, SourceStat } from "./ports.ts";
import { emptyIssues, validateBatch, type IssueSummary } from "./validate.ts";

/** Handed to parse and sink. A fresh one per batch, so an async sink cannot read a later batch's numbers. */
export type Ctx = {
  count: (name: string, n?: number) => void;
  log: Logger;
  /**
   * The checkpoint: rows parsed through the end of this batch, across resumes.
   * Hand it back as `startRow`. Rejected rows never reach the sink, so the sink
   * cannot count this itself. Still `startRow` in `parse`.
   */
  rowsRead: number;
  /** The etag `rowsRead` belongs to. A crashing run returns no `RunReport`, and that is the run that needs it. */
  source: SourceStat;
};

export type RunReport = Report & { issues: IssueSummary; source: SourceStat };

type Common<Raw> = {
  source: SourceReader;
  ref: SourceRef;
  /** Bytes in, rows out. One per format; see @gristmill/parsers. */
  parse: (bytes: ReadableStream<Uint8Array>, ctx: Ctx) => ReadableStream<Raw>;
  batchSize?: number;
  /**
   * Cap on the bytes handed to `parse` per read. Default 64 KiB.
   *
   * A source answers with whatever it has — `fetch` coalesces into megabytes —
   * and every stage downstream sizes its working set to one chunk. Capping
   * makes that number ours rather than the server's. Splitting is free: the
   * slices are views on the source's buffer.
   *
   * Modest, and the default is not a cliff. 500k XML rows, one process per
   * size: 16 KiB -> 144 MB, 64 KiB -> 154 MB, 512 KiB -> 170 MB, 4.6 MB ->
   * 170 MB and 12% slower.
   *
   * Must be at least 1: zero hands `parse` an empty slice forever, a hang.
   */
  chunkBytes?: number;
  /**
   * Resume: drop this many parsed rows before the sink. Take it from
   * `ctx.rowsRead`, with `ctx.source.etag` as `ref.etag`.
   *
   * Safe to under-estimate and fatal to over-estimate — a stale checkpoint
   * replays rows, a leading one skips them. So the sink must either commit
   * `rowsRead` in the same transaction as the batch, or tolerate replay. A
   * sink that is neither transactional nor idempotent cannot use this.
   *
   * By row, not by byte offset — a byte offset needs a per-format resync and a
   * seek index gzip has not got, so it would work on three of the source/format
   * pairs we ship. The prefix is re-read and re-parsed; normalize, validate and
   * the sink are what it skips. Roadmap feature 5 has the measurements.
   */
  startRow?: number;
  /**
   * Only for a body no magic can identify. A gzipped one is unzipped whether or
   * not this is set — a provider that ships `.gz` some days and plain others
   * needs no option and no branch — but deflate has no header to read, so it
   * has to be named. Naming a format that isn't there fails the run.
   *
   * For a compressed *object*, not for `Content-Encoding`: `fetch` already
   * undid that one.
   *
   * `chunkBytes` caps the bytes before this, so `parse` sees whatever they
   * inflate to. Counting first is what keeps `mbPerSec` about the network.
   *
   * Decompressing costs the flat RSS the rest of the pipeline holds — see the
   * roadmap's feature 3 for the measurements.
   */
  decompress?: Decompress;
  /**
   * Stop the run: the read is cancelled, closing the socket, and `run` rejects
   * with `signal.reason`.
   *
   * Between batches, never mid-flush — a batch's sink either ran or did not, so
   * the last `ctx.rowsRead` is a `startRow`. Cancelling is not losing your place.
   */
  signal?: AbortSignal;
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
   * Also the faster placement — DESIGN.md, `pnpm bench:coerce`.
   */
  normalize?: (raw: Raw) => unknown;
  /** Any Standard Schema. The pipeline depends on the spec, never a validator. */
  schema: StandardSchemaV1<unknown, Out>;
  sink: (batch: Out[], ctx: Ctx) => void | Promise<void>;
  /** Issues kept for inspection. Counts are always complete. Default 500. */
  sampleIssues?: number;
};

/** No schema, so the sink gets rows exactly as the parser produced them. */
export type RawOptions<Raw> = Common<Raw> & {
  /**
   * No schema, so no normalize: its output would have no type to become.
   * Transform inside `parse`, where the element type follows along.
   */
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

// Overloads rather than a bare union: a union of object types does not give the
// sink's parameter a contextual type, so every caller would have to annotate it.
export async function run<Raw, Out>(opts: PipelineOptions<Raw, Out>): Promise<RunReport> {
  const {
    source, ref, parse, normalize, schema, decompress, signal,
    batchSize = 1000, chunkBytes = 64 * 1024, sampleIssues = 500, startRow = 0,
  } = opts;
  if (!(chunkBytes >= 1)) throw new Error(`chunkBytes must be at least 1, got: ${chunkBytes}`);
  if (!(startRow >= 0)) throw new Error(`startRow must not be negative, got: ${startRow}`);
  // The overloads above already proved sink matches whatever ran last.
  const sink = opts.sink as (batch: unknown[], ctx: Ctx) => void | Promise<void>;
  const log = (opts.logger ?? (opts.quiet ? noopLogger : createLogger())).child({ uri: ref.uri });
  const metrics = createMetrics({ logger: log });
  const count = (name: string, n?: number) => metrics.count(name, n);
  const issues = emptyIssues();

  // A signal already aborted opens nothing: no socket, no report.
  signal?.throwIfAborted();

  // One round trip: the response headers describe the object we are already
  // reading. A `stat()` first would cost an extra HEAD to learn the same thing,
  // and pinning its etag onto a GET issued microseconds later guards nothing —
  // the pin that matters is `ref.etag` from a checkpoint, and open takes it.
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
  /** Start of the current read window. Everything in it is fetch or parse. */
  let loopStart = metrics.now();
  let fetchMs = 0;
  /** When the outstanding read began, or null if none is in flight. */
  let pullStartedAt: number | null = null;

  /**
   * Charge the outstanding read up to `until`, only the part inside the current
   * window. The clamp is the point: a read stays in flight across a flush, so
   * charging it end to end bills the flush to `fetch` — and parse, being the
   * remainder, absorbs the error twice.
   */
  const chargeFetch = (until: number) => {
    if (pullStartedAt === null) return;
    fetchMs += until - Math.max(pullStartedAt, loopStart);
    // Whatever comes after this instant belongs to the next window.
    pullStartedAt = until;
  };

  // A pull source rather than a pipeThrough: `pull` isn't called while the
  // consumer is busy, so the await below times arrival and not backpressure.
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

    // Separate phases: "coercion is slow" and "validation is slow" have
    // different fixes. Timed by hand so this batch's numbers reach the debug line.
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

    // Throughput counts rows read, not rows written: a rejected row still cost
    // everything up to the sink. `issues.rows` is the difference.
    metrics.observe(batch.length, bytes - lastBytes);
    rowsSeen += batch.length;
    lastBytes = bytes;
    // Per batch, because a fine-looking average can be one slow batch in ten.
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

  // Cancel, not a flag: polling never gets a turn while a read is outstanding,
  // and cancelling resolves it. On the body, because the peek below reads before
  // the loop exists.
  const onAbort = () => void source_.cancel(signal?.reason).catch(() => {});
  signal?.addEventListener("abort", onAbort, { once: true });
  // A listener added after the abort never fires, and `open` is long enough to
  // abort inside.
  if (signal?.aborted) onAbort();

  // Reader loop rather than `for await`: an explicit cancel on failure is what
  // closes the socket instead of leaking it.
  let reader: ReadableStreamDefaultReader<Raw> | undefined;
  try {
    // After the counter, so `bytes` stays wire bytes. Unconditional: with no
    // format named this peeks two bytes for gzip's magic and passes anything
    // else straight through, which costs one read and removes an option nobody
    // could set correctly without already knowing what the provider shipped.
    const input = await decompressed(counted, decompress);
    reader = parse(input, { count, log, source: stat, rowsRead: startRow }).getReader();
    for (;;) {
      const { done, value } = await reader.read();
      // Before `done`: that is what a cancelled read reports, and it is
      // indistinguishable from a feed that finished.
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
    // A feed shorter than the checkpoint is a changed feed, and a run that sank
    // nothing looks exactly like one that finished.
    if (toSkip > 0) {
      throw new Error(
        `resume at row ${startRow}, but the feed ended after ${startRow - toSkip} rows`,
      );
    }
    // `rows` counts what reached the sink and `bytes` counts the whole read,
    // so on a resume the two describe different spans. This is the difference.
    if (startRow > 0) metrics.count("rowsSkipped", startRow);
  } catch (err) {
    await reader?.cancel().catch(() => {});
    // A run someone stopped is not a broken feed.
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
