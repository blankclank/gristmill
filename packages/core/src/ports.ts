// Interfaces only. No imports, and no `node:` anything.

/** No `kind`: the caller already picked the adapter. The job envelope carries one — DESIGN.md. */
export type SourceRef = {
  uri: string;
  /** Pins the object version: `open()` refuses a feed that changed since it was read. */
  etag?: string;
};

export type SourceStat = {
  /** Undefined when the source won't say — chunked HTTP, mainly. */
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

/** The object changed since the etag was pinned. Reading on would splice two versions. */
export class SourceChanged extends Error {
  constructor(uri: string) {
    super(`source changed since etag was pinned: ${uri}`);
    this.name = "SourceChanged";
  }
}
