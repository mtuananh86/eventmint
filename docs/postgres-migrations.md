# EventMint PostgreSQL Migrations

This guide shows how a custom project applies the EventMint event-log schema with Flyway or Liquibase, and how to keep library scripts ahead of application scripts.

The schema itself is documented in [`postgres-schema.md`](postgres-schema.md).

## 1) What EventMint ships

`eventmint-eventlog-postgres` packages versioned SQL scripts and one Liquibase changelog on the classpath:

| Resource | Role |
|---|---|
| `db/eventmint/migration/V1__eventmint_create_event_log.sql` | Flyway versioned script. Creates `streams`, `events`, `audits`, indexes, `events_position_seq`, `event_log_counters`, and `projector_checkpoints` keyed by `(projector_id, context_id, shard)`. The default shard is `'1'`. |
| `db/eventmint/changelog/db.changelog-eventmint.xml` | Liquibase changelog that includes those SQL files in order. |

`PostgresEventLogSchema.MIGRATION_SCRIPT` is the first SQL file name. `PostgresEventLogSchema.MIGRATION_SCRIPTS` lists every script in apply order. `PostgresEventLogSchema.DDL` is those scripts concatenated, for a direct JDBC apply. `PostgresProjectionSchema` remains as a deprecated alias.

The SQL name follows the Flyway convention `V<version>__<description>.sql`.

Run order for every custom project:

1. Apply the EventMint script.
2. Apply any other library scripts.
3. Apply application migrations and any other scripts.

## 2) How each tool chooses order

| Tool | What decides run order |
|---|---|
| Flyway | Version number inside one history table. Location order is ignored. |
| Liquibase | Include order in the master changelog. The SQL file name is ignored. |
| Separate Flyway runs | The order of the `migrate()` calls. |

Keep EventMint SQL in `classpath:db/eventmint/migration`. Flyway's default `classpath:db/migration` would mix EventMint versions with the application's.

## 3) Flyway: separate history table (recommended)

Give EventMint its own history table. EventMint `V1` and an application `V1` can both exist, because they are recorded separately. Run EventMint first, then the application.

EventMint:

```properties
flyway.locations=classpath:db/eventmint/migration
flyway.table=eventmint_schema_history
```

Application, after EventMint has migrated:

```properties
flyway.locations=classpath:db/migration
flyway.table=flyway_schema_history
```

Kotlin helper:

```kotlin
import javax.sql.DataSource
import org.flywaydb.core.Flyway

fun flyway(dataSource: DataSource, location: String, table: String): Flyway =
    Flyway.configure()
        .dataSource(dataSource)
        .locations(location)
        .table(table)
        .load()

fun migrateEventMintThenApp(dataSource: DataSource) {
    flyway(dataSource, "classpath:db/eventmint/migration", "eventmint_schema_history").migrate()
    flyway(dataSource, "classpath:db/migration", "flyway_schema_history").migrate()
}
```

A later EventMint schema change adds the next file in that same location, for example `V2__eventmint_add_....sql`, and a matching Liquibase changeset. Leave published scripts unchanged.

## 4) Flyway: several libraries, then the app

When more than one library ships migrations, give each library its own history table and call `migrate()` in dependency order. The application runs last.

```kotlin
fun migrateAll(dataSource: DataSource) {
    flyway(dataSource, "classpath:db/eventmint/migration", "eventmint_schema_history").migrate()
    flyway(dataSource, "classpath:db/otherlib/migration", "otherlib_schema_history").migrate()
    flyway(dataSource, "classpath:db/migration", "flyway_schema_history").migrate()
}
```

Each library keeps its own `V1`, `V2`, `V3`. The application can also start at `V1`. Run order is the order of those migrate steps.

If one library depends on another, migrate the dependency first.

## 5) Flyway: one shared history table

A shared history works only when every owner uses a distinct version range. Flyway merges all locations and sorts by version.

If the application never uses `V0` and always starts at `V1`, EventMint can ship `V0__eventmint_create_event_log.sql` so it runs first. Later EventMint scripts must stay below `1`, for example `V0.1__eventmint_....sql`.

With several libraries, reserve a range for each owner:

| Owner | Versions |
|---|---|
| EventMint | `0.1`, `0.1.1`, `0.1.2`, … |
| Other library | `0.2`, `0.2.1`, `0.2.2`, … |
| Application | `1`, `2`, `3`, … |

```properties
flyway.locations=classpath:db/eventmint/migration,classpath:db/otherlib/migration,classpath:db/migration
flyway.table=flyway_schema_history
```

Two libraries that both ship `V0` collide. Prefer a separate history table per library unless every library agrees on a reserved range.

The script currently shipped by EventMint is `V1__eventmint_create_event_log.sql`. Use the separate-history setup in sections 3 and 4 with that folder. Rename or copy it to a `V0` / `0.x` range only when the project uses one shared Flyway history and the application starts at `V1`.

## 6) Liquibase

Liquibase runs changesets in master-changelog order. Include EventMint first, then other libraries, then the application.

```xml
<databaseChangeLog
        xmlns="http://www.liquibase.org/xml/ns/dbchangelog"
        xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
        xsi:schemaLocation="http://www.liquibase.org/xml/ns/dbchangelog
        https://www.liquibase.org/xml/ns/dbchangelog/dbchangelog-latest.xsd">

    <include file="db/eventmint/changelog/db.changelog-eventmint.xml"/>
    <include file="db/otherlib/changelog/db.changelog-otherlib.xml"/>
    <!-- application changesets after the library includes -->
</databaseChangeLog>
```

`V0` versus `V1` does not change Liquibase order. Put the EventMint include first.

## 7) Direct JDBC apply

For tests or a project with no migrator, execute every script once before using the adapter:

```kotlin
dataSource.connection.use { connection ->
    connection.createStatement().use { statement ->
        statement.execute(PostgresEventLogSchema.DDL)
    }
}
```

The script uses `IF NOT EXISTS`, so a second apply on the same database is safe.

## 8) Spring Boot

Disable Boot from migrating the application schema before EventMint. Run the library migrate steps first, then let the application migrator run, or call `migrateAll` from a startup bean that runs before the app accepts traffic.

For Flyway, one `Flyway` bean per history table is enough: EventMint, then other libraries, then the application.

For Liquibase, keep a single master changelog and list library includes first.

## 9) Checklist

- EventMint SQL stays in `classpath:db/eventmint/migration`.
- EventMint runs before other libraries and before the application.
- Flyway with several libraries uses one history table per library, or reserved version ranges.
- Liquibase lists library includes before application changesets.
- Published EventMint scripts stay unchanged. A later schema change adds the next versioned file and a matching Liquibase changeset.
