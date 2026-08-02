// Interfaces only. No imports, and no `node:` anything.

/** No `kind`: the caller already picked the adapter. The job envelope carries one — DESIGN.md. */
export type SourceRef = {
  uri: string;
  /** Pins the object version: `open()` refuses a feed that changed since it was read. */
  etag?: string;
};

export type SourceStat = {
  /**
   * The object's size, not a ranged slice's; `run()` holds its read to this exactly.
   * Undefined when the source won't say: chunked HTTP, or a decoded `content-encoding`.
   */
  size?: number;
  etag?: string;
  /** False means the source serves whole bodies only — `open(ref, range)` cannot be honoured. */
  acceptsRanges: boolean;
};

export type SourceOpen = {
  stream: ReadableStream<Uint8Array>;
  /** Free: the same headers the body arrived with. Saves `stat()` a round trip. */
  stat: SourceStat;
};

export interface SourceReader {
  /** Metadata without a body, for deciding whether to open at all. `open` brings its own. */
  stat(ref: SourceRef): Promise<SourceStat>;
  /** Throws RangeUnsupported if a range was asked for and the source ignored it. */
  open(ref: SourceRef, range?: { start: number; end?: number }): Promise<SourceOpen>;
}

/** The source ignored a Range request and answered with the whole body. */
export class RangeUnsupported extends Error {
  constructor(uri: string) {
    super(`source ignored Range: ${uri}`);
    this.name = "RangeUnsupported";
  }
}

/** The body ended before the size the source stated. Its own class so a caller can be lenient. */
export class TruncatedRead extends Error {
  constructor(uri: string, bytes: number, size: number) {
    super(`truncated read of ${uri}: ${bytes} of ${size} bytes`);
    this.name = "TruncatedRead";
  }
}

/** The object changed since the etag was pinned. Reading on would splice two versions. */
export class SourceChanged extends Error {
  constructor(uri: string) {
    super(`source changed since etag was pinned: ${uri}`);
    this.name = "SourceChanged";
  }
}

/**
 * The source has nothing new: a conditional request the caller asked for was answered
 * 304. Not a failure — the poller that sent the condition skips the import.
 */
export class NotModified extends Error {
  constructor(uri: string) {
    super(`not modified: ${uri}`);
    this.name = "NotModified";
  }
}

/**
 * The source asked to be tried again rather than failing: 429 or 503. Its own class
 * because a scheduler treats it as "later", and everything else as "broken".
 */
export class Retryable extends Error {
  status: number;
  /** The origin's own figure, when it named one. Absent means the caller's backoff decides. */
  retryAfterMs?: number;

  constructor(uri: string, status: number, retryAfterMs?: number) {
    super(`${uri} -> ${status}, retry later`);
    this.name = "Retryable";
    this.status = status;
    this.retryAfterMs = retryAfterMs;
  }
}
