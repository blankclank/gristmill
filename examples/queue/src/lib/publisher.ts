import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { connect } from "@nats-io/transport-node";
import type { Product } from "./product.ts";

export type Publisher = AsyncDisposable & {
  /** One stored message per product. Returns how many the server acknowledged. */
  publish(batch: Product[]): Promise<number>;
  /** What the stream actually holds, asked of the server rather than counted here. */
  count(): Promise<number>;
};

export type PublisherOptions = {
  servers: string;
  stream: string;
  subject: string;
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
    // Awaited as a group, not one at a time: the batch is the unit `run()` already
    // holds the read against, and 1000 outstanding acks is where the broker pushes back.
    async publish(batch) {
      const acks = await Promise.all(batch.map((p) => js.publish(opts.subject, encode(p))));
      return acks.length;
    },

    count: async () => (await jsm.streams.info(opts.stream)).state.messages,

    // drain, not close: it waits for the acks already in flight.
    [Symbol.asyncDispose]: () => nc.drain(),
  };
}
