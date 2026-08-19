# Solution

## What was broken

The webhook flow had several correctness and reliability issues. Duplicate deliveries used a check-then-insert flow, so concurrent requests could both pass the check and update the database and statistics. The database also had only a non-unique index on `event_id`.

Ingestion was not atomic: event insertion, call persistence, and account statistics updates could partially succeed. A retry after such a failure could therefore leave the durable state inconsistent.

Recording processing was started with the HTTP request context, which could be cancelled when the request completed. The resulting error was also ignored. Recording work was not recovered after a process restart, and the in-memory statistics cache was both unsynchronized and empty after restart.

## Deduplication strategy

I used PostgreSQL as the source of truth for idempotency. A unique constraint on `event_id` prevents duplicate events at the database level, while event insertion, call persistence, and durable statistics updates are performed in one transaction. Concurrent deliveries therefore resolve at the database level, and a failed transaction can be retried safely.

Redis was not chosen for deduplication because correctness depends on durable uniqueness and transactional consistency, which PostgreSQL already provides for this data.

## Scaling to 10,000 webhooks/second

At substantially higher throughput, I would separate ingestion from downstream recording work using a durable queue and horizontally scaled workers. I would also tune connection pools, reduce database contention through batching or partitioning where appropriate, and use Redis as a cache rather than as the source of truth. The webhook endpoint itself would remain stateless so additional instances could be added horizontally.

