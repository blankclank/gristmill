import { createLogger, noopLogger, type Logger } from "./logger.ts";
import { createMetrics, logReport, type Report } from "./metrics.ts";
import type { SourceReader, SourceRef } from "./ports.ts";

/** Handed to parse and sink so their tallies land in the returned Report. */
export type Ctx = {
  count: (name: string, n?: number) => void;
  log: Logger;
};

export type PipelineOptions<Row> = {
  source: SourceReader;
  ref: SourceRef;
  /** Bytes in, rows out. One per format; see @gristmill/parsers. */
  parse: (bytes: ReadableStream<Uint8Array>, ctx: Ctx) => ReadableStream<Row>;
  /** Where rows go. Called once per batch, inside its own timed phase. */
  sink: (batch: Row[], ctx: Ctx) => void | Promise<void>;
  batchSize?: number;
  logger?: Logger;
  /** Return the report without logging it. */
  quiet?: boolean;
};

/**
 * source -> parse -> batch -> sink, with the instrumentation built in. Callers
 * supply the three moving parts and get logs and metrics without wiring them,
 * because a stage nobody remembered to time is a stage nobody can profile.
 *
 * ponytail: batches on row count only. IDEA.md's "N rows or M ms" matters for
 * trickling sources; a file always has the next row ready. Add the timer when a
 * streaming ingress lands.
 */
export async function run<Row>(opts: PipelineOptions<Row>): Promise<Report> {
  const { source, ref, parse, sink, batchSize = 1000 } = opts;
  const log = (opts.logger ?? (opts.quiet ? noopLogger : createLogger())).child({ uri: ref.uri });
  const metrics = createMetrics({ logger: log });
  const ctx: Ctx = { count: (name, n) => metrics.count(name, n), log };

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
  const counted = body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, c) {
        bytes += chunk.byteLength;
        c.enqueue(chunk);
      },
    }),
  );

  let batch: Row[] = [];
  let stopParse = metrics.phase("parse");

  const flush = async () => {
    stopParse();
    const stopSink = metrics.phase("sink");
    await sink(batch, ctx);
    stopSink();

    metrics.observe(batch.length, bytes - lastBytes);
    lastBytes = bytes;
    if (log.enabled("debug")) log.debug("batch", { rows: batch.length, mb: +(bytes / 1e6).toFixed(1) });
    batch = [];
    stopParse = metrics.phase("parse");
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
    else stopParse();
  } catch (err) {
    await reader.cancel().catch(() => {});
    log.error("ingest failed", { err, rows: metrics.report().rows });
    throw err;
  }

  const report = metrics.report();
  if (!opts.quiet) logReport(log, report);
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
