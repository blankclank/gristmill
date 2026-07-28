gristmill/
  packages/
    core/            @gristmill/core          ports + schema, zero runtime imports
    adapter-bun/     @gristmill/adapter-bun   depends on core
    fixtures/        @gristmill/fixtures      feed generator + throttling HTTP server

Later: adapter-node/ (benchmark target), examples/basic, examples/s3-kafka.

Fixture server:
  bun fixtures                        # http://localhost:8787
  curl 'localhost:8787/'              # param reference
  curl 'localhost:8787/feed?rows=1000000&format=xml&bps=2000000&bad=0.001'
