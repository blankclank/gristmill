import type { Fields, Logger } from "./logger.ts";

export type Phase = string;

export type Report = {
  /** Rows delivered to the sink. On a resume the skipped prefix is in `counts.rowsSkipped`. */
  rows: number;
  /** Bytes read, prefix included — so on a resume this covers more rows than `rows` does. */
  bytes: number;
  ms: number;
  rowsPerSec: number;
  mbPerSec: number;
  /** Streaming health: if this is large, something buffered before yielding. */
  timeToFirstRowMs: number | null;
  peakRssMb: number;
  phases: Record<Phase, { ms: number; pct: number }>;
  counts: Record<string, number>;
};

const rss = () =>
  typeof process !== "undefined" && process.memoryUsage ? process.memoryUsage.rss() : 0;

export type MetricsOptions = {
  /** Monotonic and sub-millisecond. Injectable so tests get a stable clock. */
  now?: () => number;
  progressEveryMs?: number;
  logger?: Logger;
};

export function createMetrics(opts: MetricsOptions = {}) {
  // performance.now(), not Date.now(): whole milliseconds round every sub-ms
  // batch to zero, and a thousand zeroes still sum to zero.
  const now = opts.now ?? (() => performance.now());
  const progressEvery = opts.progressEveryMs ?? 1000;
  const log = opts.logger;

  const start = now();
  const phases: Record<Phase, number> = {};
  const counts: Record<string, number> = {};
  let rows = 0;
  let bytes = 0;
  let firstRowAt: number | null = null;
  let peakRss = rss();
  let lastProgress = start;

  return {
    /** Per batch, never per row — the closure costs. */
    phase(name: Phase): () => void {
      const t = now();
      return () => {
        phases[name] = (phases[name] ?? 0) + (now() - t);
      };
    },

    /** Add to a phase directly, for time measured somewhere a timer can't wrap. */
    record(name: Phase, ms: number) {
      phases[name] = (phases[name] ?? 0) + ms;
    },

    /** So callers time against the same clock the report uses. */
    now,

    count(name: string, n = 1) {
      counts[name] = (counts[name] ?? 0) + n;
    },

    /**
     * Call at the parser, not from `observe` — that runs only once a whole batch
     * has been normalized, validated and sunk.
     */
    markFirstRow() {
      if (firstRowAt === null) firstRowAt = now();
    },

    /** Call once per batch with that batch's row count and byte size. */
    observe(rowCount: number, byteCount = 0) {
      if (firstRowAt === null && rowCount > 0) firstRowAt = now();
      rows += rowCount;
      bytes += byteCount;

      const t = now();
      const r = rss();
      if (r > peakRss) peakRss = r;

      if (log && t - lastProgress >= progressEvery) {
        lastProgress = t;
        const s = (t - start) / 1000;
        log.info("progress", {
          rows,
          mb: +(bytes / 1e6).toFixed(1),
          rowsPerSec: Math.round(rows / s),
          rssMb: +(r / 1e6).toFixed(0),
        });
      }
    },

    report(): Report {
      const ms = now() - start;
      const s = ms / 1000 || 1;
      const total = Object.values(phases).reduce((a, b) => a + b, 0) || 1;
      return {
        rows,
        bytes,
        ms: Math.round(ms), // float clock in, rounded out — the phases still add up
        rowsPerSec: Math.round(rows / s),
        mbPerSec: +(bytes / 1e6 / s).toFixed(1),
        timeToFirstRowMs: firstRowAt === null ? null : Math.round(firstRowAt - start),
        peakRssMb: +(peakRss / 1e6).toFixed(0),
        phases: Object.fromEntries(
          Object.entries(phases).map(([k, v]) => [k, { ms: Math.round(v), pct: Math.round((v / total) * 100) }]),
        ),
        counts,
      };
    },
  };
}

export function logReport(log: Logger, report: Report, fields?: Fields): void {
  log.info("done", {
    ...fields,
    rows: report.rows,
    mb: +(report.bytes / 1e6).toFixed(1),
    ms: report.ms,
    rowsPerSec: report.rowsPerSec,
    mbPerSec: report.mbPerSec,
    ttfrMs: report.timeToFirstRowMs,
    peakRssMb: report.peakRssMb,
    ...report.counts,
  });
  for (const [name, p] of Object.entries(report.phases)) {
    log.info(`phase ${name}`, { ms: p.ms, pct: `${p.pct}%` });
  }
}
