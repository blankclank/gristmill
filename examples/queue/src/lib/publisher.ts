import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { connect } from "@nats-io/transport-node";
import type { Ctx } from "@gristmill/core";
import type { Product } from "./product.ts";

export type Publisher = AsyncDisposable & {
  /** One stored message per product. Counts and times itself into the run's own report. */
  publish(batch: Product[], ctx: Ctx): Promise<void>;
  /** What the stream actually holds, asked of the server rather than counted here. */
  count(): Promise<number>;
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

  return {
    async publish(batch, { count, time }) {
      // One pass ahead of publishing, not inside it: interleaved, encode and wire are one number.
      const encoded = time("encode");
      const payloads = batch.map(encode);
      encoded();

      // `wait` is one flush under `ack: false`, and every ack summed under `ack: true`.
      const published = time("publish");
      if (opts.ack ?? true) {
        // Awaited as a group: 1000 outstanding acks is where the broker pushes back.
        await Promise.all(
          payloads.map(async (body) => {
            const waited = time("wait");
            const ack = await js.publish(opts.subject, body);
            waited();
            return ack;
          }),
        );
      } else {
        // The flush is backpressure against the connection, not against the stream: the
        // server answers it once it has read the messages, while the store lags behind an
        // ingest queue that silently drops on overflow. Measured at 800k rows, ~10% gone.
        for (const body of payloads) nc.publish(opts.subject, body);
        const waited = time("wait");
        await nc.flush();
        waited();
      }
      published();

      count("published", payloads.length);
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

    // drain, not close: it waits for what is still on the wire, acked or not.
    [Symbol.asyncDispose]: () => nc.drain(),
  };
}
