// Structured logger. Zero deps, no runtime imports — `console` and `process.env`
// are globals in both Bun and Node, not `node:*` imports.

export const LEVELS = ["trace", "debug", "info", "warn", "error", "silent"] as const;
export type Level = (typeof LEVELS)[number];

const RANK: Record<Level, number> = { trace: 10, debug: 20, info: 30, warn: 40, error: 50, silent: 99 };

export type Fields = Record<string, unknown>;

export interface Logger {
  readonly level: Level;
  /**
   * Cheap check before building a fields object. The hot path must not pay for
   * logs it won't emit: `if (log.enabled("trace")) log.trace(...)`.
   */
  enabled(level: Level): boolean;
  child(bindings: Fields): Logger;
  trace(msg: string, fields?: Fields): void;
  debug(msg: string, fields?: Fields): void;
  info(msg: string, fields?: Fields): void;
  warn(msg: string, fields?: Fields): void;
  error(msg: string, fields?: Fields): void;
}

export type LoggerOptions = {
  level?: Level;
  /** Human-readable output. Defaults to on when stdout is a TTY. */
  pretty?: boolean;
  bindings?: Fields;
  /** Where lines go. Default stdout — logs are a stream, not a file. */
  sink?: (line: string) => void;
  /** Injectable so tests get stable output. */
  now?: () => Date;
};

const COLOR: Record<Level, string> = {
  trace: "\x1b[90m", debug: "\x1b[36m", info: "\x1b[32m",
  warn: "\x1b[33m", error: "\x1b[31m", silent: "",
};
const DIM = "\x1b[2m";
const RESET = "\x1b[0m";

function render(v: unknown): string {
  if (typeof v === "string") return /[\s"]/.test(v) ? JSON.stringify(v) : v;
  if (v instanceof Error) return JSON.stringify(`${v.name}: ${v.message}`);
  return typeof v === "object" && v !== null ? JSON.stringify(v) : String(v);
}

export function createLogger(opts: LoggerOptions = {}): Logger {
  const env = typeof process !== "undefined" ? process.env : {};
  const level =
    opts.level ??
    (LEVELS.includes(env.LOG_LEVEL as Level) ? (env.LOG_LEVEL as Level) : "info");
  const pretty =
    opts.pretty ??
    (env.LOG_FORMAT ? env.LOG_FORMAT === "pretty" : Boolean((process.stdout as { isTTY?: boolean })?.isTTY));
  const sink = opts.sink ?? ((line: string) => console.log(line));
  const now = opts.now ?? (() => new Date());
  const bindings = opts.bindings ?? {};
  const min = RANK[level];

  const emit = (lvl: Level, msg: string, fields?: Fields) => {
    if (RANK[lvl] < min) return;
    const time = now();
    const all = fields ? { ...bindings, ...fields } : bindings;

    if (!pretty) {
      // Errors don't survive JSON.stringify — flatten them first.
      const safe: Fields = {};
      for (const [k, v] of Object.entries(all)) {
        safe[k] = v instanceof Error ? { name: v.name, message: v.message, stack: v.stack } : v;
      }
      sink(JSON.stringify({ time: time.toISOString(), level: lvl, msg, ...safe }));
      return;
    }

    const parts = Object.entries(all).map(([k, v]) => `${DIM}${k}=${RESET}${render(v)}`);
    const clock = time.toISOString().slice(11, 23);
    sink(`${DIM}${clock}${RESET} ${COLOR[lvl]}${lvl.padEnd(5)}${RESET} ${msg}${parts.length ? "  " + parts.join(" ") : ""}`);
  };

  return {
    level,
    enabled: (l) => RANK[l] >= min,
    child: (extra) => createLogger({ ...opts, level, pretty, sink, now, bindings: { ...bindings, ...extra } }),
    trace: (m, f) => emit("trace", m, f),
    debug: (m, f) => emit("debug", m, f),
    info: (m, f) => emit("info", m, f),
    warn: (m, f) => emit("warn", m, f),
    error: (m, f) => emit("error", m, f),
  };
}

/** Discards everything. For tests and library defaults. */
export const noopLogger: Logger = {
  level: "silent",
  enabled: () => false,
  child: () => noopLogger,
  trace() {}, debug() {}, info() {}, warn() {}, error() {},
};
