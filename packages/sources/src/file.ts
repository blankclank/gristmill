import { createReadStream } from "node:fs";
import { stat as fileStat } from "node:fs/promises";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import {
  SourceChanged,
  type SourceOpen,
  type SourceReader,
  type SourceRef,
  type SourceStat,
} from "@gristmill/core";

const pathOf = (uri: string) => (uri.startsWith("file:") ? fileURLToPath(uri) : uri);

async function statOf(path: string): Promise<SourceStat & { size: number }> {
  const s = await fileStat(path);
  // fs.stat is happy with a directory; createReadStream only complains once
  // someone reads it, which is halfway through the run.
  if (!s.isFile()) throw new Error(`not a file: ${path}`);
  // A file has no etag, and without one SourceChanged can never fire.
  return { size: s.size, etag: `${s.size}:${s.mtimeMs}`, acceptsRanges: true };
}

/**
 * SourceReader over the local filesystem. No RangeUnsupported: a file always
 * has ranges, which is what makes this the cheapest place to build resume.
 *
 * ponytail: no directory or glob handling. One path, one feed.
 */
export function fileSource(): SourceReader {
  return {
    stat: (ref: SourceRef) => statOf(pathOf(ref.uri)),

    async open(ref, range): Promise<SourceOpen> {
      const path = pathOf(ref.uri);
      const stat = await statOf(path);

      if (ref.etag !== undefined && ref.etag !== stat.etag) throw new SourceChanged(ref.uri);
      // createReadStream answers this with an empty stream, and a resume reading
      // zero bytes looks exactly like a feed that finished.
      if (range && range.start >= stat.size) {
        throw new Error(`range starts past the end of ${ref.uri}: ${range.start} >= ${stat.size}`);
      }

      // `end` is inclusive here and in an HTTP Range header, so both adapters
      // answer the same offsets with the same bytes.
      const node = createReadStream(path, range && { start: range.start, end: range.end });
      return { stream: Readable.toWeb(node) as ReadableStream<Uint8Array>, stat };
    },
  };
}
