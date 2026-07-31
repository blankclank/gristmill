// Interfaces only. No imports, and no `node:` anything.

/**
 * What a reader needs to open a source. No `kind`: the caller picked the
 * adapter, so repeating which one at every call site says nothing. `IngestJob`
 * carries it, because a router reading an envelope does have to choose.
 */
export type SourceRef = {
  uri: string;
  /** Pins the object version. Set it from a checkpoint; a resume splices two files without it. */
  etag?: string;
};

export type SourceStat = {
  /** Undefined when the source won't say — chunked HTTP, mainly. */
  size?: number;
  etag?: string;
  /** False means resume is impossible: on failure, restart from zero. */
  acceptsRanges: boolean;
};

export type SourceOpen = {
  stream: ReadableStream<Uint8Array>;
  /** Free: the same headers the body arrived with. Saves `stat()` a round trip. */
  stat: SourceStat;
};

export interface SourceReader {
  /**
   * Metadata without a body, for deciding whether to open at all — the cron
   * poller in DESIGN.md diffing etags against what it already imported. A
   * reader that is about to read wants `open`, which brings its own.
   */
  stat(ref: SourceRef): Promise<SourceStat>;
  /** Throws RangeUnsupported if a range was asked for and the source ignored it. */
  open(ref: SourceRef, range?: { start: number; end?: number }): Promise<SourceOpen>;
}

/** The source ignored a Range request. Caller must restart from zero. */
export class RangeUnsupported extends Error {
  constructor(uri: string) {
    super(`source ignored Range, cannot resume: ${uri}`);
    this.name = "RangeUnsupported";
  }
}

/** The object changed since the etag was pinned. Resuming would splice two files. */
export class SourceChanged extends Error {
  constructor(uri: string) {
    super(`source changed since etag was pinned: ${uri}`);
    this.name = "SourceChanged";
  }
}

export type IngestJob = {
  v: 1;
  jobId: string;
  /** The pointer, never the payload — plus which adapter opens it. */
  source: SourceRef & { kind: "s3" | "file" | "http" };
  format: "csv" | "xml" | "jsonl";
  tenant: string;
  mode: "full" | "delta";
  attempt: number;
};

export interface Lease {
  heartbeat(): Promise<void>;
  ack(): Promise<void>;
  retry(reason: string): Promise<void>;
  deadLetter(reason: string): Promise<void>;
}

export interface JobIngress {
  subscribe(handler: (job: IngestJob, lease: Lease) => Promise<void>): Promise<void>;
}

export type IngestEvent =
  | { type: "ingest.started"; jobId: string }
  | { type: "ingest.progress"; jobId: string; rows: number; bytes: number }
  | { type: "ingest.completed"; jobId: string; rows: number; bytes: number; ms: number }
  | { type: "ingest.failed"; jobId: string; reason: string };

export interface EventPublisher {
  emit(event: IngestEvent): Promise<void>;
}
