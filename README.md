# EventMint

**EventMint** is a small, modular Kotlin framework for event-driven applications. Use only the layers you need: typed events, command handling, event-sourced aggregates, and projectors over an append-only log.

## Modules

| Module | Role | Documentation |
|--------|------|----------------|
| [**eventmint-core**](eventmint-core/README.md) | Events, metadata, in-process dispatch, broker-neutral event bus, config, retry | [docs](eventmint-core/docs/README.md) |
| [**eventmint-domain**](eventmint-domain/README.md) | Aggregate contracts: `AggregateRoot`, `AggregateEvent`, scopes, ids | [docs](eventmint-domain/docs/README.md) |
| [**eventmint-cqrs**](eventmint-cqrs/README.md) | Command bus, command markers, projection engine, checkpoints | [docs](eventmint-cqrs/docs/README.md) |
| [**eventmint-eventlog-postgres**](eventmint-eventlog-postgres/README.md) | Shared Postgres `streams` / `events` / `audits` schema and writers | [README](eventmint-eventlog-postgres/README.md) |
| [**eventmint-cqrs-postgres**](eventmint-cqrs-postgres/README.md) | Postgres checkpoints and `LISTEN`/`NOTIFY` | [README](eventmint-cqrs-postgres/README.md) |
| [**eventmint-es**](eventmint-es/README.md) | Event store, aggregate load/append/create, audit writer | [docs](eventmint-es/docs/README.md) |
| [**eventmint-es-postgres**](eventmint-es-postgres/README.md) | Postgres `EventStore` and audit adapter | [README](eventmint-es-postgres/README.md) |
| [**eventmint-cqrs-es**](eventmint-cqrs-es/README.md) | Buffered aggregate handler on CQRS + ES | [docs](eventmint-cqrs-es/docs/README.md) |

## Repository documentation

- [`docs/architecture.md`](docs/architecture.md) — module map
- [`docs/releasing.md`](docs/releasing.md) — versioning and releases
- [`docs/postgres-schema.md`](docs/postgres-schema.md) — PostgreSQL layout
- [`docs/postgres-migrations.md`](docs/postgres-migrations.md) — Flyway and Liquibase
- [`docs/postgres-production-readiness.md`](docs/postgres-production-readiness.md) — checklist

## Serialization and storage

- EventMint serde is JSON only for event payload, event metadata, and audit payload/metadata. In code, these are `String` values holding JSON text.
- The default JSON library is kotlinx.serialization (`EventJson`). Supply another `EventSerde` or `EventMetadataCodec` to use a different JSON library.
- Postgres stores those JSON bodies as `jsonb`, the same storage type kapi uses for event data.

## Runtime semantics

- Persistence APIs are synchronous. Run them on an I/O dispatcher in coroutine services.
- Event-log projectors are at-least-once. Handlers should be idempotent.
- Domain events change aggregate state and stream version. Facts that do not change state belong in `audits`.
- Version 1 loads full aggregate history. Snapshot loading can be added later through `AggregateLoadStrategy`.

## Choosing Postgres modules

| App | Gradle modules |
|---|---|
| CQRS only | `eventmint-cqrs` + `eventmint-cqrs-postgres` |
| ES only | `eventmint-es` + `eventmint-es-postgres` |
| CQRS + ES | `eventmint-cqrs-es` + `eventmint-cqrs-postgres` + `eventmint-es-postgres` |

## Getting started

1. Open the module README for the layer you need.
2. Follow that module's `docs/README.md` index.
3. Use `docs/architecture.md` for the full stack.

## Using EventMint from another project

GitHub Actions builds every module when a version tag is pushed, and stores the artifacts on the `maven-repo` branch.

```kotlin
repositories {
    mavenCentral()
    maven("https://raw.githubusercontent.com/mtuananh86/eventmint/maven-repo") {
        content { includeGroup("io.eventmint") }
    }
}

dependencies {
    implementation("io.eventmint:eventmint-cqrs-es:0.1.0")
}
```

## Releasing

All modules share the `version` in `gradle.properties`. Set it, commit and push, then run:

```bash
scripts/release
```

See [`docs/releasing.md`](docs/releasing.md) for examples and troubleshooting.

To install the current version in your local Maven repository:

```bash
scripts/publish-local
```
