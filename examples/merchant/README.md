# example: merchant

A Google Merchant XML feed imported the way a real importer imports one, and published to
Cloud Pub/Sub as one event per product.

The other examples are shaped around a feature each. This one is shaped around somebody
else's requirements: the elements a Merchant Center feed actually carries, the synonyms
merchants actually send, the check digits and truncation limits a production importer
actually enforces, and the event envelope its consumers actually receive. It exists to
answer "would this library survive the real thing", and the answer is the numbers below.

Nothing here touches a partner. The feed is
[`gristmill/fixtures`](../../packages/gristmill/src/fixtures) under `ns=g`, which already
speaks this shape — `g:`-prefixed tags, a nested
`<g:shipping>`, a repeated `<g:additional_image_link>`. No captured feed is checked in and
no credentials are needed.

## Run it

```sh
pnpm merchant:up            # the Pub/Sub emulator, waited on until healthy
pnpm example:merchant
pnpm merchant:down
```

`PUBLISH=0` drops the sink to a counter, so the run measures the rest of the pipeline with no
broker in it — and needs no emulator. `OUTSTANDING=n` sets how many messages may be unacked at
once, `BATCH=n` the pipeline's batch, `SAMPLE=0` skips reading one message back. `ROWS` is a
constant in the file, not an env var; edit it.

The first `pnpm merchant:up` pulls **1.4 GB**, against the queue example's 41 MB `nats:alpine`.
Google ships the emulator inside the full `gcloud` CLI and publishes nothing smaller. It pulls
once, and the container then idles around 300 MB of its 1 GB cap.

## The adaptation

The importer this comes from validates with zod and then maps the result. `run()` normalizes
and then validates. That is not a shim to write, it is a seam to move:

- [`src/lib/normalize.ts`](src/lib/normalize.ts) does everything that *reads* a value —
  entity decoding, markup stripping, truncation, price and stock coercion, gender synonyms,
  the sale-price window.
- [`src/lib/product.ts`](src/lib/product.ts) does everything that *judges* one, and coerces
  nothing. Same rows accepted, same rows rejected.

What it costs: the original's rejections named the source element (`g:price`), and these name
the field it failed to become (`priceAmount`). What it buys is that neither half does the
other's job. `ctx.count` gives the element back — see *What the run reports*.

Coercion is [`gristmill/coerce`](../../packages/gristmill/src/coerce), not hand-rolled — the
same call the other two examples make. That is not tidiness. A hand-rolled `"1,234.56 USD"` reads as `1.234`
and a hand-rolled `"1.234,56 EUR"` reads the same, both a thousandfold under, and both pass
`z.number().positive()` and publish silently. `coerceMoney` answers in minor units and knows
that JPY has none.

## Measured

200,000 rows, 272.6 MB of XML, `BATCH=1000`, `OUTSTANDING=4000`, against the emulator under
2 CPUs and 1 GB:

| phase | ms | share |
|---|---|---|
| open | 28 | 0% |
| fetch | 1078 | 14% |
| parse | 1400 | 18% |
| normalize | 1571 | 20% |
| validate | 1682 | 21% |
| sink | 2153 | 27% |

7918 ms, 25,260 rows/sec, peak RSS 473 MB, 198,007 published and acked, 1993 rejected. No
phase dominates, which is the honest shape of a real import: a fifth each to reading the
bytes, reading the values, and judging them.

Two of those numbers are not import cost. `fetch` is the fixture generating 272 MB of XML on
the fly — reading the same feed off disk drops it from 1078 ms to 179 ms and the run to
4692 ms. And `rowsPerSec` flatters the trivial examples: these rows are 1.4 KB against the
basic example's 0.5 KB, so per byte this runs at 58 MB/sec where a feed with four columns
runs at 75.

Against the parser alone — `xmlRows` benches at 123 MB/sec — a full import with someone
else's schema over it lands at about half. The other half is the schema, which is the work.

### What the publish costs

The sink is a real round trip: `publishMessage` resolves with the server's message id.

| | ms | rows/sec | peak RSS |
|---|---|---|---|
| one request in flight | 29850 | 6,700 | 361 MB |
| `OUTSTANDING=1000` | 8152 | 24,532 | 421 MB |
| `OUTSTANDING=4000` (default) | 7191 | 27,814 | 480 MB |
| `OUTSTANDING=16000` | 7083 | 28,236 | 530 MB |
| `PUBLISH=0`, no broker | 5026 | 39,791 | 429 MB |

The first row is the trap. A sink that awaits its whole batch before returning leaves exactly
one request open — the client caps a request at 1000 messages — so 198 round trips run in
series and the import takes **4x as long**. Neither side is busy while that happens: the
emulator sits at 6–15% of two cores and the client at ~37% of one. It is latency, not work.

The fix is the client's own publisher-side flow control, which **ships off** —
`flowControlDefaults` is two `undefined`s, so nothing bounds what a sink hands over until you
set `maxOutstandingMessages`. Set it, and `flow.publish()` returns `null` while there is room
and a promise once there is not; awaiting only that promise is the backpressure. Past 4000
nothing gets faster and the unacked messages just accumulate.

Publishing then costs 37% of wall clock rather than 6x, and every one of the 198,007 messages
is still acked individually.

### Why the numbers here disagree with the queue example

[The queue README](../queue/README.md#why-nats-and-not-kafka-or-pubsub) says
`@google-cloud/pubsub` "auto-batches in memory, so `publish()` can resolve before the server
has seen anything". Measured here, that is not what the current client does:
`topic.publishMessage()` resolves with a server-assigned id, and the table above is what a
server round trip looks like — serialize the requests and throughput falls 4x, which cannot
happen if the client is answering locally.

The queue example's conclusion still stands on its own axis. NATS is 41 MB against 1.4 GB, it
needs no flow-control opt-in to push back, and an emulator is not the real service's
semantics. This example pays that 1.4 GB deliberately, because the point is the importer's
real transport, not the cheapest broker.

## What lands on the topic

`SAMPLE=1` (the default) creates a subscription, reads one message back off the first batch,
and deletes the subscription again — a subscription that outlives the run makes the emulator
retain all 198k messages, which its heap will not take. It prints the envelope a consumer
actually receives:

```
attributes: { type: 'ProductProcessedEvent',
              feedId: 'fixture-googlemerchant-xml', countryCode: 'DK' }
event:      { id, type: 'ProductProcessedEvent', topic: 'products_processed', createdAt,
              payload: { urlUniqueId, title, originalUrl, imageUrls, identifiers,
                         stockStatus, priceAmount, priceCurrency, salePriceAmount,
                         shippingPriceAmount, sourceFeedId, sourceFeedFormat,
                         countryCode, isAdult, attributes, brandName } }
```

The topic is `papi.product-api.feed-import-product` and the payload mirrors the importer's
`ProductProcessedEvent` field for field. `urlUniqueId` is a digest of the URL, standing in for
the importer's own keying rule — a feed id repeats across merchants and a third of rows carry
no gtin.

## What the run reports

An importer files a record of the run, not only the products. Everything one needs is on the
`RunReport` that `run()` returns — `rows`, `bytes` off the wire, `ms`, `peakRssMb`, the six
`phases`, `issues.byPath` and up to 500 sampled rejects with the absolute row number — plus the
two maps this example fills itself.

**`counts`, which is where the source element went.** A rejection says `priceAmount` was
missing. Only a counter in `normalize` can say the feed *sent* a `g:price` and this could not
read it, and only a counter can see a read that lost something and validated anyway. They ride
out on `run()`'s own `done` line — over the 200,000-row fixture:

```
"g:price unreadable": 1681,          "g:sale_price unreadable": 1720,
"g:availability unrecognised": 1588, "g:gender dropped": 1488,
"handed over": 198007
```

The first is a subset of the 1993 rejections — 1681 of them sent a price that would not parse,
and the rest sent none at all. The other three are invisible without it: `salePriceAmount`,
`stockStatus` and the gender attribute are all nullable or defaulted, so 1720 sale prices went
missing without a single rejected row.

**`timings`, which is the sink's own breakdown.** [`publisher.ts`](src/lib/publisher.ts) times
its encode and its blocked-on-outstanding wait through `ctx.time`, so they land in
`report.timings` under the `sink` phase they nest inside rather than in a stats object beside
it. The drain is not there on purpose: it runs after `run()` has returned, so it is the
caller's tail, not a phase.

**A failed import says how far it got, and this file does nothing to get that.** The report
dies with the throw, so `run()` logs `ingest failed` with the rows, the rejections and the
counts it had reached — and the example needs no catch at all. An import that dies on batch
401 says it read 40,000 rows rather than saying nothing.

## Shape

- [compose.yml](compose.yml) — the emulator, one container, healthchecked
- [src/googlemerchant-xml.ts](src/googlemerchant-xml.ts) — the run
- [src/lib/normalize.ts](src/lib/normalize.ts) — reading a row
- [src/lib/product.ts](src/lib/product.ts) — judging one
- [src/lib/publisher.ts](src/lib/publisher.ts) — the sink
- [src/lib/normalize.spec.ts](src/lib/normalize.spec.ts) — the row-reading rules, no docker
  needed

## What it does not do

No consumer beyond the one sampled message. Consuming, leases and redelivery are not this
library's job — [DESIGN's *Where the library stops*](../../DESIGN.md) has the argument.

Only Google Merchant XML. The importer this comes from handles fifteen networks across CSV,
JSON, XML and paginated APIs; this covers one of them properly rather than four of them
partly.

Everything is measured against the emulator, on one machine. Real Cloud Pub/Sub has different
latency, so read `OUTSTANDING=4000` as a method rather than a setting.
