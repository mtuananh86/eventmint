# EventMint PostgreSQL schema

V1 always creates `streams`, `events`, and `audits` together, plus `event_log_counters` and `projector_checkpoints`.

| Column | Type |
| --- | --- |
| `stream_id`, `event_id`, `audit_id`, `context_id`, `created_by` | `uuid` |
| `type`, `stream_type`, `shard`, `name` | `varchar` |
| `position`, `version` | `bigint` |
| `created_at`, `updated_at`, `occurred_at` | `timestamp` without time zone, stored as UTC |
| `payload`, `metadata` on `events` and `audits` | `jsonb`, same storage type as kapi event `data` |

`created_by` is nullable on `events` and `audits`.
`audits.stream_id` is optional and references `streams.stream_id` when the fact is about an aggregate.
Audit rows have no `position` and do not change `streams.version`.

The canonical DDL is `eventmint-eventlog-postgres/src/main/resources/db/eventmint/migration/V1__eventmint_create_event_log.sql`.

## streams

```sql
create table if not exists streams (
  stream_id                  uuid        not null primary key,
  context_id                 uuid        not null,
  type                       varchar     not null,
  version                    bigint      not null,
  created_at                 timestamp   not null default current_timestamp,
  updated_at                 timestamp   not null default current_timestamp,
  constraint streams_type_not_blank check (btrim(type) <> '')
);
```

`version` starts at the create event count and increases by the number of appended domain events.

## events

```sql
create table if not exists events (
  event_id        uuid        not null primary key,
  context_id      uuid        not null,
  type            varchar     not null,
  position        bigint      not null,
  occurred_at     timestamp   not null,
  payload         jsonb       not null,
  metadata        jsonb       not null,
  stream_id       uuid        not null,
  stream_type     varchar     not null,
  created_by      uuid        null,
  created_at      timestamp   not null default current_timestamp
);
```

Positions are commit-ordered. Writers take an advisory lock, allocate the next positions, and insert in that order.

## audits

```sql
create table if not exists audits (
  audit_id        uuid        not null primary key,
  context_id      uuid        not null,
  type            varchar     not null,
  occurred_at     timestamp   not null,
  payload         jsonb       not null,
  metadata        jsonb       not null,
  stream_id       uuid        null references streams(stream_id),
  created_by      uuid        null,
  created_at      timestamp   not null default current_timestamp,
  constraint audits_type_not_blank check (btrim(type) <> '')
);
```

Use `audits` for facts that do not change aggregate state, such as login or logout with no state change. `occurred_at` is stored for display. Page reads order by `audit_id`.

```sql
create index if not exists audits_context_id_audit_id_idx
  on audits(context_id, audit_id);

create index if not exists audits_stream_id_audit_id_idx
  on audits(stream_id, audit_id);
```

## projector_checkpoints

Primary key is `(projector_id, context_id, shard)`. The default shard is `'1'`.
`last_processed_position` is the resume cursor. `max_processed_position` is the replay watermark.
