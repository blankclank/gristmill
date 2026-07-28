// Interfaces only. No runtime imports, no Bun, no node:*.

export type SourceRef = {
  kind: "s3" | "file" | "http";
  uri: string;
  etag?: string;
};

export type SourceStat = {
  /** Undefined when the source won't say — chunked HTTP, mainly. */
  size?: number;
  etag?: string;
  /** False means resume is impossible: on failure, restart from zero. */
  acceptsRanges: boolean;
};

export interface SourceReader {
  stat(ref: SourceRef): Promise<SourceStat>;
  /** Throws RangeUnsupported if a range was asked for and the source ignored it. */
  open(ref: SourceRef, range?: { start: number; end?: number }): Promise<ReadableStream<Uint8Array>>;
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
  source: SourceRef;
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
