import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { connect } from "@nats-io/transport-node";
import type { Product } from "./product.ts";

export type PublishStats = {
  msgs: number;
  encodeMs: number;
  publishMs: number;
  /** One flush under `ack: false`, every ack summed under `ack: true`. */
  waitMs: number;
};

export type Publisher = AsyncDisposable & {
  /** One stored message per product. Returns how many the server took. */
  publish(batch: Product[]): Promise<number>;
  /** What the stream actually holds, asked of the server rather than counted here. */
  count(): Promise<number>;
  stats(): PublishStats;
};

export type PublisherOptions = {
  servers: string;
  stream: string;
  subject: string;
  /**
   * Default. `false` swaps the ack for one flush per batch — 4x faster, and lossy: the
   * server answers the flush and drops whatever the stream's ingest queue cannot take.
   */
  ack?: boolean;
};

export async function openPublisher(opts: PublisherOptions): Promise<Publisher> {
  const nc = await connect({ servers: opts.servers }).catch((err: unknown) => {
    throw new Error(`no NATS at ${opts.servers} — run \`pnpm queue:up\` first`, { cause: err });
  });

  const jsm = await jetstreamManager(nc);
  // Recreated per run: appending to the last run's stream makes the final count meaningless.
  await jsm.streams.delete(opts.stream).catch(() => {});
  await jsm.streams.add({ name: opts.stream, subjects: [opts.subject] });

  const js = jetstream(nc);
  const encode = (p: Product) => new TextEncoder().encode(JSON.stringify(p));
  const stats: PublishStats = { msgs: 0, encodeMs: 0, publishMs: 0, waitMs: 0 };

  return {
    async publish(batch) {
      // One pass ahead of publishing, not inside it: interleaved, encode and wire are one number.
      const t0 = performance.now();
      const payloads = batch.map(encode);
      const t1 = performance.now();

      if (opts.ack ?? true) {
        // Awaited as a group: 1000 outstanding acks is where the broker pushes back.
        await Promise.all(
          payloads.map(async (body) => {
            const at = performance.now();
            const ack = await js.publish(opts.subject, body);
            stats.waitMs += performance.now() - at;
            return ack;
          }),
        );
      } else {
        // The flush is backpressure against the connection, not against the stream: the
        // server answers it once it has read the messages, while the store lags behind an
        // ingest queue that silently drops on overflow. Measured at 800k rows, ~10% gone.
        for (const body of payloads) nc.publish(opts.subject, body);
        const at = performance.now();
        await nc.flush();
        stats.waitMs += performance.now() - at;
      }

      stats.encodeMs += t1 - t0;
      stats.publishMs += performance.now() - t1;
      stats.msgs += payloads.length;
      return payloads.length;
    },

    // Settled, not read once: a flush is not a store barrier, and the stream appends behind
    // it — at BATCH=4000 an immediate read came back ~2000 short.
    async count() {
      for (let prev = -1, tries = 0; ; tries++) {
        const n = (await jsm.streams.info(opts.stream)).state.messages;
        if (n === prev || tries >= 40) return n;
        prev = n;
        await new Promise((r) => setTimeout(r, 50));
      }
    },

    // The live object, not a copy: it is read once, after the run.
    stats: () => stats,

    // drain, not close: it waits for what is still on the wire, acked or not.
    [Symbol.asyncDispose]: () => nc.drain(),
  };
}
