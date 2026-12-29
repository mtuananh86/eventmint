# EventMint Postgres Production Readiness

This checklist helps decide when an EventMint deployment backed by PostgreSQL
is production-ready, including projector checkpoint persistence.

It is intentionally pragmatic: if all "must-have" items pass, the platform is
typically safe to launch for real workloads.

## 1) Storage Model

### Must-have

- Define a clear `streams` + `events` + `audits` schema:
  - one metadata row per aggregate stream (`streams`)
  - append-only event rows (`events`)
  - audit-only rows (`audits`) for facts that do not change aggregate state
- Keep aggregate optimistic concurrency on `streams.version` only.
- Ensure `events` ordering is stable (`position` ascending within context/event log contract).
- Ensure positions in one log commit in position order. A bare `nextval` does not: 11 can commit before 10, and a reader past 11 never sees 10. The creator and the appender take `pg_advisory_xact_lock` for the log before allocating, and holds it until commit.
- Store enough fields to support replay/projection:
  - `event_id`, `context_id`, `type`, `position`, `occurred_at`, payload, metadata
  - `payload` and `metadata` as `jsonb` JSON, matching kapi event `data` storage
  - aggregate linkage (`stream_id`, `stream_type`) if using ES aggregate layout. The aggregate type on `streams` is `type`

### Recommended indexes

- `events(event_id)` primary key
- `events(context_id, position)` unique, for per-context projector scans
- `events(stream_id, position)` for aggregate loads
- `events(stream_id, type, position)` for type-filtered stream reads
- `audits(audit_id)` primary key. Page reads use `(context_id, audit_id)` and `(stream_id, audit_id)`. Do not index `occurred_at` for paging.
- `streams(stream_id)` primary key. `context_id` is a required `uuid` and is not part of the key. `type` is `not null` and must not be blank
- `projector_checkpoints(projector_id, context_id, shard)` primary key. `projector_id` and `context_id` are `uuid`. `shard` is `varchar`, default `'1'`. `name` is `varchar`. Positions are `bigint`. `created_at` and `updated_at` are `timestamp`. One live runner owns that key.

## 2) Atomic Append Semantics

### Must-have

- In one DB transaction for append:
  1. ensure the `streams` row exists
  2. `update streams set version = version + inserted_count, ... where stream_id = ? and version = expected_version returning version`; no row means conflict
  3. lock the log (`pg_advisory_xact_lock`)
  4. allocate a position per event (sequence, counter table, or a custom `PostgresPositionAllocator`) and insert the event rows in order
  5. optionally `pg_notify` once after the last event
- On version mismatch, return/throw `AggregateOutOfDate`.
- Never partially commit steps above.

### Notes for EventMint behavior

- Domain append correctness is the source of truth.
- Version 1 loads full history. Snapshot maintenance is not part of this release.
- Audit writes are separate from domain appends and do not change `streams.version`.

## 3) Projector Checkpoint Support

### Must-have

- Implement `CheckpointStore` with `(projector_id, context_id, shard)` key. The default shard is `'1'`.
- Persist both:
  - `last_processed_position`
  - `max_processed_position`
- Use atomic upsert/update semantics.
- `save` writes both cursors as given, including rebuild rewind.
- Enforce one active runner per `(projector_id, context_id, shard)`. The supported Postgres deploy today is one live instance per projector and context, and that instance reads the full context log. Distinct shards keep separate checkpoint rows.

### SQL direction (example)

- `INSERT ... ON CONFLICT (...) DO UPDATE`
- Write `last_processed_position` and `max_processed_position` as given.
- Do not apply `GREATEST` to every checkpoint write: rebuild rewind must be able to move `last_processed_position` backward.

## 4) Projection Replay and Live Sync

### Must-have tests

- replay from empty checkpoint to full tail
- replay with mixed handled/unhandled event types
- restart/resume from checkpoint
- live sync after replay
- retry behavior under transient failures
- duplicate delivery/idempotent read-model writes

### Operational expectations

- Projection engine runs are coroutine-based, but context load and checkpoint writes are blocking store calls.
- In coroutine apps, run on IO-friendly executor/dispatcher.

## 5) Failure and Recovery Tests

### Must-have

- crash/failure after a domain append
- aggregate reload still correct after such failure
- audit write failure after a domain append
- transient DB failure during checkpoint save
- process restart with partially processed batches

## 6) Performance and Capacity

### Must-have

- Baseline append throughput and p95/p99 latency
- Baseline projection lag under expected load
- Verify replay duration for worst-case startup

### Recommended

- partitioning/archival plan for high-volume `events`
- configurable batch sizes and poll intervals per projector
- benchmark with production-like payload sizes and metadata

## 7) Observability

### Must-have

- Metrics:
  - append success/failure/conflict counts
  - projection batch durations and lag
  - checkpoint write success/failure
  - audit write success/failure
- Structured logs with aggregate/projector/context identifiers
- Alerts:
  - sustained projection lag
  - repeated append conflicts spikes
  - checkpoint write failures
  - audit write failures above threshold

## 8) Security and Operations

### Must-have

- least-privilege DB roles
- TLS in transit
- secret rotation strategy
- backup + restore drill validated
- migration strategy (forward/backward compatibility expectations). Apply the EventMint SQL scripts first (`V1__eventmint_create_event_log.sql` under `db/eventmint/migration`), then application migrations. See [`docs/postgres-migrations.md`](postgres-migrations.md)

## 9) Go/No-Go Checklist

Ship when all are true:

- [x] append transaction semantics validated by tests (`PostgresEventAppenderTest` on a fake; `PostgresWriteConcurrencyTest` on real Postgres with concurrent writers)
- [x] Postgres `EventStore` adapter (`PostgresEventStoreTest` on real Postgres)
- [x] checkpoint store implemented and tested for replay/live/resume (`PostgresProjectorCheckpointStoreTest`, `PostgresProjectionRunTest`)
- [ ] idempotency strategy documented for projectors/read models
- [ ] failure-path tests pass (including audit-write failure)
- [ ] observability dashboards + alerts in place
- [ ] replay and load tests meet SLO targets
- [ ] runbook exists for lag recovery and DB incident response

## 10) Suggested Next Docs

- `docs/postgres-schema.md`: concrete DDL and indexes
- `docs/postgres-migrations.md`: Flyway and Liquibase setup and run order
- `eventmint-eventlog-postgres/README.md`: shared writers, topology, and schema
- `eventmint-es-postgres/README.md`: Postgres `EventStore`
- `eventmint-cqrs/docs/default-projection-engine.md`: projector catch-up, live sync, and checkpoints
- `docs/load-test-plan.md`: scenarios and success criteria
