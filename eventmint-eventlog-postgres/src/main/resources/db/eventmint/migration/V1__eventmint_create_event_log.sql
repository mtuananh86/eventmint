-- EventMint event log schema.
-- Flyway versioned script. Run this script before any application script.

create table if not exists streams (
  stream_id                  uuid        not null primary key,
  context_id                 uuid        not null,
  type                       varchar     not null,
  version                    bigint      not null,
  created_at                 timestamp   not null default current_timestamp,
  updated_at                 timestamp   not null default current_timestamp,
  constraint streams_type_not_blank check (btrim(type) <> '')
);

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

create index if not exists events_stream_idx
  on events(stream_id, position);

create index if not exists events_stream_type_idx
  on events(stream_id, type, position);

create unique index if not exists events_context_position_uq
  on events(context_id, position);

create index if not exists events_position_idx
  on events(position);

create sequence if not exists events_position_seq;

create table if not exists event_log_counters (
  log_key        uuid        not null primary key,
  last_position  bigint      not null
);

create table if not exists projector_checkpoints (
  projector_id             uuid        not null,
  context_id               uuid        not null,
  shard                    varchar     not null default '1',
  name                     varchar     not null,
  last_processed_position  bigint      not null,
  max_processed_position   bigint      not null,
  created_at               timestamp   not null default current_timestamp,
  updated_at               timestamp   not null default current_timestamp,
  primary key (projector_id, context_id, shard)
);

-- Audit-only records. These rows are not part of the event log:
-- they have no position, no stream version, and they are not projected.
-- stream_id is optional so login, logout, and similar facts can be stored
-- without writing a domain event.
-- Page reads use audit_id order. occurred_at is stored for display, not paging.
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

create index if not exists audits_context_id_audit_id_idx
  on audits(context_id, audit_id);

create index if not exists audits_stream_id_audit_id_idx
  on audits(stream_id, audit_id);
