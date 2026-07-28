// Interfaces only. No runtime imports, no Bun, no node:*.

export type SourceRef = {
  kind: "s3" | "file" | "http";
  uri: string;
  etag?: string;
};

export interface SourceReader {
  stat(ref: SourceRef): Promise<{ size: number; etag?: string }>;
  open(ref: SourceRef, range?: { start: number; end?: number }): Promise<ReadableStream<Uint8Array>>;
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
