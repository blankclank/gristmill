// One Pub/Sub message per product, in the importer's own event envelope.

import { createHash, randomUUID } from "node:crypto";
import { PubSub, type Topic } from "@google-cloud/pubsub";
import type { ImportInformation, Product } from "./product.ts";

/** What the importer files this event under. Kafka topic in `topic`, Pub/Sub topic on the wire. */
const EVENT_TYPE = "ProductProcessedEvent";
const EVENT_TOPIC = "products_processed";
export const PUBSUB_TOPIC = "papi.product-api.feed-import-product";

export type PublishStats = {
  /** Acked with a message id, not merely handed to the client. Counted at the drain. */
  msgs: number;
  encodeMs: number;
  /** What the sink actually waited: time blocked on a full outstanding window. */
  blockedMs: number;
  /** The tail — what was still unacked when the last batch was handed over. */
  drainMs: number;
};

export type Publisher = AsyncDisposable & {
  /** One message per product. Returns how many it handed to the client. */
  publish(batch: Product[]): Promise<number>;
  /** Waits for every outstanding batch. Returns how many the server acked with an id. */
  drain(): Promise<number>;
  /** One published message read back, when `sample` was asked for. */
  sample(): Promise<unknown>;
  stats(): PublishStats;
};

export type PublisherOptions = {
  /** `host:port` of the emulator. A real project would take credentials instead. */
  host: string;
  projectId: string;
  topic: string;
  info: ImportInformation;
  /** Recorded on every event, the way the importer records which reader produced it. */
  feedFormat: string;
  /** Messages the client groups into one request. 1000 is the client's own ceiling. */
  batchSize?: number;
  /** `maxOutstandingMessages`. Measured: 1000 costs 14%, 16000 buys 1% for 50 MB. */
  outstanding?: number;
  /** Read one message back off the first batch, to check the envelope a consumer receives. */
  sample?: boolean;
};

/** Keyed by URL, not by anything the feed supplies: a feed id repeats, a gtin is often absent. */
const urlUniqueId = (url: string) => createHash("sha1").update(url).digest("hex");

const event = (product: Product, opts: PublisherOptions) => ({
  id: randomUUID(),
  type: EVENT_TYPE,
  topic: EVENT_TOPIC,
  createdAt: new Date().toISOString(),
  payload: {
    urlUniqueId: urlUniqueId(product.originalUrl),
    title: product.title,
    description: product.description,
    originalUrl: product.originalUrl,
    imageUrls: product.imageUrls,
    identifiers: product.identifiers,
    stockStatus: product.stockStatus,
    availabilityDate: product.availabilityDate,
    priceCurrency: product.priceCurrency,
    priceAmount: product.priceAmount,
    salePriceAmount: product.salePriceAmount,
    shippingPriceAmount: product.shippingPriceAmount,
    sourceFeedId: product.feedId,
    sourceFeedFormat: opts.feedFormat,
    countryCode: opts.info.countryCode,
    isAdult: product.isAdult,
    attributes: product.attributes,
    brandName: product.brand,
  },
});

export async function openPublisher(opts: PublisherOptions): Promise<Publisher> {
  // apiEndpoint, not PUBSUB_EMULATOR_HOST: an env var outlives the shell that set it.
  const client = new PubSub({ projectId: opts.projectId, apiEndpoint: opts.host });

  let topic: Topic;
  try {
    // Recreated per run: a previous run's backlog would make the count mean nothing.
    await client.topic(opts.topic).delete().catch(() => {});
    await client.createTopic(opts.topic);
    // A publisher setting, not a property of the topic.
    topic = client.topic(opts.topic, {
      batching: { maxMessages: opts.batchSize ?? 1000, maxMilliseconds: 100 },
      flowControlOptions: { maxOutstandingMessages: opts.outstanding ?? 4000 },
    });
  } catch (err) {
    throw new Error(`no Pub/Sub emulator at ${opts.host} — run \`pnpm merchant:up\` first`, {
      cause: err,
    });
  }

  const stats: PublishStats = { msgs: 0, encodeMs: 0, blockedMs: 0, drainMs: 0 };
  // What a subscription filters on.
  const attributes = {
    type: EVENT_TYPE,
    feedId: opts.info.feedId,
    countryCode: opts.info.countryCode,
  };

  // Ships off — `flowControlDefaults` is two undefineds — so nothing bounds the sink without it.
  const flow = topic.flowControlled();

  /**
   * One message read back, to prove the envelope is what a consumer receives rather than only
   * that the server took it. Off the first batch and then deleted: a subscription that outlives
   * the run makes the emulator retain every message, and 198k of them do not fit its heap.
   */
  const readOneBack = async () => {
    const [subscription] = await topic.createSubscription(`${opts.topic}-sample`, {
      flowControl: { maxMessages: 1 },
    });
    try {
      return await new Promise<unknown>((resolve, reject) => {
        const giveUp = setTimeout(() => reject(new Error("no message came back")), 30_000);
        subscription.once("error", reject);
        subscription.once("message", (message) => {
          clearTimeout(giveUp);
          message.ack();
          resolve({ attributes: message.attributes, event: JSON.parse(message.data.toString()) });
        });
      });
    } finally {
      await subscription.close();
      await subscription.delete().catch(() => {});
    }
  };

  let sampled: Promise<unknown> | undefined;

  return {
    async publish(batch) {
      // Ahead of publishing, not inside it: interleaved, encode and wire are one number.
      const t0 = performance.now();
      const payloads = batch.map((p) => Buffer.from(JSON.stringify(event(p, opts))));
      const t1 = performance.now();

      for (const data of payloads) {
        const full = flow.publish({ data, attributes });
        if (full) await full;
      }
      // Started, not awaited: the run must not wait on a subscriber to make progress.
      sampled ??= opts.sample ? readOneBack() : undefined;

      stats.encodeMs += t1 - t0;
      stats.blockedMs += performance.now() - t1;
      return payloads.length;
    },

    sample: () => sampled ?? Promise.resolve(undefined),

    async drain() {
      const at = performance.now();
      // Rejects if any publish failed. Collecting per batch instead costs 76% and saves no RSS.
      const ids = await flow.all();
      await topic.flush();
      stats.drainMs += performance.now() - at;
      stats.msgs += ids.length;
      return stats.msgs;
    },

    stats: () => stats,

    // Only the safety net for a throw before `drain`, so it repeats rather than assumes.
    async [Symbol.asyncDispose]() {
      await flow.all().catch(() => {});
      await client.close();
    },
  };
}
