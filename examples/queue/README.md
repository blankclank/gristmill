# example: queue

A CSV feed imported into NATS JetStream, one message per product.

This is the pipeline's async-sink test with a real broker behind it. `run()` awaits `sink`
inside its read loop and pulls from the source only when the loop asks for more, so a sink
that takes a network round trip per batch holds the feed back. The [sqlite
example](../basic/src/sqlite.ts) cannot show that: `node:sqlite` is synchronous, so it
blocks the loop rather than yielding it. The assertion itself lives in
[pipeline.spec.ts](../../packages/gristmill/src/pipeline.spec.ts) — "an async sink stops the
source, rather than only the loop".

The ack is not decoration. `ACK=0` swaps it for one `nc.flush()` per batch and runs 4x
faster, and at 800k rows it silently loses about a tenth of the feed —
[Which round trip, and what it costs](#which-round-trip-and-what-it-costs) has the log line
and the numbers.

## Run it

```sh
pnpm queue:up          # docker compose up -d --wait
pnpm example:queue     # ROWS=n for a different size, default 300k
pnpm queue:down
```

`BATCH=n` sets the batch, which is also how many acks are outstanding at once. `ACK=0`
trades those acks for one flush per batch — faster, and lossy. `PUBLISH=0` drops the sink to
a counter, so the run measures the rest of the pipeline with no broker in it.

On OrbStack, `orb start` first if the daemon is not running — its `docker compose` is
drop-in, so the compose file needs nothing OrbStack-specific.

The container runs under 2 CPUs, 512 MB and a 2 GB JetStream file store. A run costs ~0.45
of a core, 38 MB of RSS and ~100 MB of store at 300k rows, so the limits cap a runaway
`ROWS=` without touching the measurements.

## Measured

The container idles at 4 MB of RSS off a 41 MB image. The pipeline against it:

| rows | feed | ms | peak RSS | sink share | published = stored |
|---|---|---|---|---|---|
| 50k | 10.4 MB | 1458 | 396 MB | 81% | yes |
| 200k | 42.2 MB | 5459 | 395 MB | 84% | yes |
| 800k | 170.2 MB | 21941 | 396 MB | 85% | yes |

Flat across a 16x range, which is the point: the sink is 85% of the run and the feed still
never gets ahead of it. The 396 MB floor is Node, zod and the client, not the feed — it is
the same shape as DESIGN's size sweep, where plain sources hold a horizontal line.

### Which round trip, and what it costs

`publish` times encoding apart from the wait through `ctx.time`, so those land in the run's
own `report.timings` and the sink line breaks down under itself. The acks are awaited as a
group, so `wait` sums well past wall clock — divided by the message count it is `meanAckMs`,
and divided by `publish` it is `inFlight`, both on the example's own `ack` line. 300k rows,
`BATCH=1000`, median of three under the container limits above:

| | ms | rows/sec | sink share | peak RSS | delivered |
|---|---|---|---|---|---|
| ack per product (default) | 8032 | 37,353 | 84% | 397 MB | all of it |
| `ACK=0`, flush per batch | 2022 | 148,398 | 45% | 270 MB | **~10% lost at 800k** |
| `PUBLISH=0`, no broker | 1178 | 254,582 | 0% | 282 MB | — |

The default spends 6376 of its 6774 ms sink waiting on 300k `PubAck`s. Encoding —
`JSON.stringify` plus `TextEncoder` — is 398 ms of it either way, so the round trip is the
whole difference, and 4x is what it costs.

**What `ACK=0` actually buys, and what it costs.** `nc.flush()` is backpressure against the
*connection*: it resolves once the server has read everything published before it. The
stream sits behind that, on an ingest queue that drops on overflow. Three runs at 800k, the
example's `stream` line against the broker's own log:

```
"stored": 698409        [WRN] Dropping messages due to excessive stream
"stored": 799208              ingest rate on '$G' > 'PRODUCTS': IPQ len
"stored": 719006              limit reached
```

Not memory pressure — the broker sat at 38 MB of its 512 MB and was never OOM-killed. The
acked path landed all 799,208 in three runs of three. An ack is the only round trip that
reaches the store, which is the whole reason this example pays for one.

Two smaller things `ACK=0` gives up: a message the stream rejects is silent, so `count()` at
the end is the only statement that every row landed; and a flush is not a store barrier, so
the count read ~2000 short at `BATCH=4000` the instant `run()` returned and was whole a
moment later — which is why `count()` settles rather than reading once.

The acked path is not limited by in-flight depth, or by the disk:

| BATCH | sink ms | `meanAckMs` | `inFlight` |
|---|---|---|---|
| 100 | 12037 | 2.98 ms | ~77 |
| 1000 | 6903 | 13.39 ms | ~616 |
| 4000 | 6931 | 47.02 ms | ~2161 |

Past 1000 the throughput stops moving while ack latency grows in step with the queue —
Little's law, and the definition of a saturated server. A memory-storage stream measured
within 1% of the file store in a throwaway probe, so it is the per-message request/reply and
not `fsync`. During a run the broker sits at ~45% of a core while this process sits at
~120%, so the heavier half of that round trip is the client's, and no broker flag moves it.

**If an import needs the throughput, group rows instead of dropping acks.** One acked message
per batch — the array, not the product — runs 300k rows in 2330 ms at 128,739 rows/sec, with
every row delivered. It is 15% slower than `ACK=0` and loses nothing, because 300 acks still
reach the store where 300k flushed messages do not. The cost is a ceiling and a contract:
`BATCH=4000` dies with `'payload' max_payload size exceeded` at NATS' 1 MB default, so
message size becomes batch size times row width, and the consumer has to unpack arrays. This
example keeps one message per product because that is the seam it exists to show.

The number to keep: the pipeline feeds a sink about 250k rows/sec. An ack per product takes
37k of that, an acked message per batch 129k, and a flush per batch 148k of which roughly a
tenth never lands.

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
  pipeline waits on. That *is* the backpressure — and `ACK=0` measures what the client's
  cheaper round trip is worth, which is 4x the throughput and a tenth of the feed.
- `@google-cloud/pubsub` auto-batches in memory, so `publish()` can resolve before the
  server has seen anything — it hides the exact property this example exists to show. Its
  emulator is also not the real service's semantics.
- Kafka is the reasonable choice when the downstream is already Kafka. `kafkajs` has not
  shipped since February 2023; the maintained client is `@confluentinc/kafka-javascript`,
  a librdkafka binding.

## Shape

- [compose.yml](compose.yml) — one container, `-js`, capped, no volume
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
