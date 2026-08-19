# SOLUTION.md — Webhook Ingest Bug Fixes

## Summary

The original codebase had **six bugs** spanning data integrity, concurrency,
error handling, and resilience.  Each is documented below with the root cause,
the fix, and the commit that addresses it.

---

## Bug 1: Non-unique `event_id` index allows duplicate events

**Root cause**  
`001_init.sql` creates a plain `CREATE INDEX` on `events(event_id)`, not a
`UNIQUE INDEX`.  The database happily stores the same event_id multiple times.

**Fix** — Commit `2de77b6`  
Migration `002_add_unique_event_id.sql`:
1. Deletes any pre-existing duplicates (keeps the earliest by PK).
2. `DROP INDEX IF EXISTS idx_events_event_id`.
3. `CREATE UNIQUE INDEX idx_events_event_id ON events (event_id)`.

---

## Bug 2: Racy check-then-insert produces duplicate events under concurrency

**Root cause**  
The original `Ingest()` flow was:
```
EventExists(event_id)   → false
InsertEvent(event_id)   → ok
UpsertCall(call_id)     → ok
IncrementAccountStats() → ok
```
Two concurrent deliveries of the same event_id can both pass `EventExists`
before either writes, resulting in double-counted stats and duplicate rows.

Even with the UNIQUE index from Bug 1, the three writes are not atomic — a
failure after `InsertEvent` but before `IncrementAccountStats` leaves the
database in an inconsistent state.

**Fix** — Commit `bb20382`  
New `Store.IngestEvent()` wraps all three writes in **one Postgres
transaction**:
1. `INSERT INTO events … ON CONFLICT (event_id) DO NOTHING`.
2. If `RowsAffected() == 0` → rollback, return `(false, nil)`.
3. `INSERT INTO calls … ON CONFLICT (call_id) DO UPDATE …`.
4. `INSERT INTO account_stats … ON CONFLICT (account_id) DO UPDATE …`.
5. `COMMIT`.

This is fully idempotent: duplicate deliveries are silently ignored, and
partial failures roll back cleanly.

---

## Bug 3: Recording goroutine uses request context → always cancelled

**Root cause**  
```go
go func() {
    if err := s.processRecording(ctx, rec); err != nil {
        // TODO: handle
    }
}()
```
`ctx` is `r.Context()` from the HTTP handler.  The handler returns 200
immediately, which cancels the request context.  The goroutine's
`MarkRecordingProcessed` UPDATE always fails with `context.Canceled`, and the
error is silently swallowed.

**Fix** — Commit `1271f27`
1. Use `context.Background()` in the goroutine.
2. Log errors with structured fields (`call_id`, `recording_url`, `err`).
3. Track goroutines with `sync.WaitGroup` in `Service`.
4. Add `Service.Close()` called from `main.go` after `srv.Shutdown()` and
   before `st.Close()` for graceful shutdown.

---

## Bug 4: No startup recovery for unprocessed recordings

**Root cause**  
If the process is killed while a recording goroutine is in-flight, the call
remains with `recording_processed = FALSE` forever.  No code re-processes
it after restart.

**Fix** — Commit 4 (`20865df`)
1. `Store.UnprocessedRecordings()` — queries calls with a recording URL
   and `recording_processed = FALSE`.
2. `Service.RecoverUnprocessed(ctx)` — iterates the result and kicks off
   async `processRecording` for each.
3. `main.go` calls `svc.RecoverUnprocessed(ctx)` at startup, before the
   HTTP server starts accepting traffic.

---

## Bug 5: `Cache.Record()` is not goroutine-safe (data race)

**Root cause**  
`Cache.Record()` reads and writes `c.m` (the map) and mutates
`AccountStats` fields **without holding the mutex**.  `Cache.Get()` correctly
uses `c.mu.RLock()`, but `Record()` acquires no lock at all.  Under
concurrent webhook handling this is a data race (detectable with `-race`).

**Fix** — Commit 5 (`375798d`)  
Add `c.mu.Lock()` / `defer c.mu.Unlock()` at the top of `Record()`.

---

## Bug 6: Stats cache is empty after restart → endpoint returns zeros

**Root cause**  
The in-memory `Cache` starts empty.  After a process restart, the
`GET /accounts/:id/stats` endpoint returns `{"call_count":0, …}` for
every account until a new webhook delivery populates the cache.

**Fix** — Commit 6 (`ed025d5`)
1. `Cache.Seed(accountID, callCount, totalDurationSec)` — sets a known
   snapshot.
2. `Store.AllAccountStats()` — bulk-reads every account's durable aggregate.
3. `main.go` calls `AllAccountStats` then `Seed` for each account at startup,
   before the HTTP server starts.

---

## Regression Tests — Commit 7 (`3e66065`)

| Test | Package | Validates |
|------|---------|-----------|
| `TestIngestEventIdempotent` | `store` | ON CONFLICT dedup; stats count stays at 1 |
| `TestUnprocessedRecordings` | `store` | Recovery query; disappears after MarkRecordingProcessed |
| `TestAllAccountStats` | `store` | Bulk read for cache warming |
| `TestCacheSeed` | `stats` | Seed sets values; Record accumulates on top |
| `TestCacheRecordConcurrent` | `stats` | 50 goroutines × 100 iterations under `-race` |

---

## Commit Log

```
df71fd0  chore: import assignment baseline
2de77b6  fix(schema): add UNIQUE constraint on events.event_id
bb20382  fix(ingest): atomic idempotent ingestion with transaction
1271f27  fix(ingest): decouple recording processing from request context
20865df  fix(ingest): startup recovery for unprocessed recordings
375798d  fix(stats): acquire mutex in Cache.Record to prevent data race
ed025d5  fix(stats): warm cache from Postgres on startup
3e66065  test: add regression tests for all fixed bugs
bcde2a5  docs: add SOLUTION.md
```
