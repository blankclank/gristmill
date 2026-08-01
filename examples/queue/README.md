# example: queue

A CSV feed imported into NATS JetStream, one message per product.

This is the pipeline's async-sink test with a real broker behind it. `run()` awaits `sink`
inside its read loop and pulls from the source only when the loop asks for more, so a sink
that takes a network round trip per batch holds the feed back. The [sqlite
example](../basic/src/sqlite.ts) cannot show that: `node:sqlite` is synchronous, so it
blocks the loop rather than yielding it. The assertion itself lives in
[pipeline.test.ts](../../packages/core/src/pipeline.test.ts) — "an async sink stops the
source, rather than only the loop".

## Run it

```sh
pnpm queue:up          # docker compose up -d --wait
pnpm example:queue     # ROWS=n for a different size, default 50k
pnpm queue:down
```

On OrbStack, `orb start` first if the daemon is not running — its `docker compose` is
drop-in, so the compose file needs nothing OrbStack-specific.

## Measured

The container idles at 4 MB of RSS off a 41 MB image. The pipeline against it:

| rows | feed | peak RSS | sink share | published = stored |
|---|---|---|---|---|
| 50k | 10.4 MB | 368 MB | 81% | yes |
| 200k | 42.2 MB | 389 MB | 84% | yes |
| 800k | 170.2 MB | 389 MB | 85% | yes |

Flat across a 16x range, which is the point: the sink is 85% of the run and the feed still
never gets ahead of it. The 389 MB floor is Node, zod and the client, not the feed — it is
the same shape as DESIGN's size sweep, where plain sources hold a horizontal line.

## Why NATS and not Kafka or Pub/Sub

Measured, on the one axis that matters here — does the client let the server push back?

| | broker image | client unpacked | native |
|---|---|---|---|
| NATS JetStream | `nats:alpine`, 41 MB | 1.0 MB | no |
| Kafka (KRaft) | `apache/kafka`, ~450 MB, ~1 GB JVM | 14.4 MB | yes, a prebuilt binary per platform |
| Pub/Sub emulator | 116–860 MB, Java | 5.4 MB | no |

Only the NATS row is installed and measured here: `docker image ls` for the image, and five
packages in `node_modules` — `@nats-io/jetstream` and `@nats-io/transport-node` plus three
shared between them. The other two rows are unpacked sizes from `npm view`, so read them as
orders of magnitude and not as a like-for-like install.

- `js.publish()` returns a `PubAck` from the server, so a batch of 1000 is 1000 acks the
  pipeline waits on. That *is* the backpressure.
- `@google-cloud/pubsub` auto-batches in memory, so `publish()` can resolve before the
  server has seen anything — it hides the exact property this example exists to show. Its
  emulator is also not the real service's semantics.
- Kafka is the reasonable choice when the downstream is already Kafka. `kafkajs` has not
  shipped since February 2023; the maintained client is `@confluentinc/kafka-javascript`,
  a librdkafka binding.

## Shape

- [docker-compose.yml](docker-compose.yml) — one container, `-js`, no volume
- [src/queue.ts](src/queue.ts) — the run
- [src/lib/publisher.ts](src/lib/publisher.ts) — the sink
- [src/lib/product.ts](src/lib/product.ts), [src/lib/fixture.ts](src/lib/fixture.ts) — this
  example's own copies, so it reads top to bottom and lifts out whole

## What it does not do

No consumer. The stream's message count is asked of the server at the end, which is enough to say
every row landed.

Consuming, leases and redelivery are not a missing feature here — they are **not this library's
job at all**. gristmill imports a feed; the service around one belongs to whoever calls it, and
that caller already has a queue and a retry policy. [DESIGN's *Where the library
stops*](../../DESIGN.md) has the argument, and the traps a caller does still have to solve.
