package io.eventmint.eventlog.postgres

import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class PostgresEventLogSchemaTest {
    private val flywayName = Regex("""^V[0-9]+(?:[._][0-9]+)*__[a-z0-9_]+\.sql$""")

    /** Versioned SQL script shipped for Flyway, Liquibase, or a direct apply. */
    @Nested
    inner class MigrationScripts {
        @Test
        fun `script names follow the Flyway versioned convention`() {
            PostgresEventLogSchema.MIGRATION_SCRIPTS.forEach { fileName ->
                assertTrue(
                    flywayName.matches(fileName),
                    "unexpected migration name: $fileName",
                )
            }
        }

        @Test
        fun `scripts load from the classpath and form the schema ddl`() {
            val loaded = PostgresEventLogSchema.MIGRATION_SCRIPTS.map { fileName ->
                val path = "${PostgresEventLogSchema.MIGRATION_LOCATION}/$fileName"
                val stream = PostgresEventLogSchema::class.java.classLoader.getResourceAsStream(path)
                assertNotNull(stream, "missing classpath resource $path")
                stream.bufferedReader().use { it.readText() }.trimEnd() + "\n"
            }
            assertEquals(loaded.joinToString(separator = "\n"), PostgresEventLogSchema.DDL)
            assertTrue(PostgresEventLogSchema.DDL.contains("create table if not exists streams"))
            assertTrue(PostgresEventLogSchema.DDL.contains("create table if not exists events"))
            assertTrue(PostgresEventLogSchema.DDL.contains("create table if not exists audits"))
            assertTrue(PostgresEventLogSchema.DDL.contains("created_by      uuid        null"))
            assertTrue(PostgresEventLogSchema.DDL.contains("create table if not exists event_log_counters"))
            assertTrue(PostgresEventLogSchema.DDL.contains("create table if not exists projector_checkpoints"))
            assertTrue(
                Regex("""stream_type\s+varchar\s+not null""")
                    .containsMatchIn(PostgresEventLogSchema.DDL),
            )
            assertTrue(
                Regex("""shard\s+varchar\s+not null default '1'""")
                    .containsMatchIn(PostgresEventLogSchema.DDL),
            )
            assertTrue(
                Regex("""name\s+varchar\s+not null""")
                    .containsMatchIn(PostgresEventLogSchema.DDL),
            )
            assertTrue(PostgresEventLogSchema.DDL.contains("primary key (projector_id, context_id, shard)"))
        }

        @Test
        fun `liquibase changelog includes every schema script`() {
            val changelog = PostgresEventLogSchema::class.java.classLoader
                .getResourceAsStream(PostgresEventLogSchema.LIQUIBASE_CHANGELOG)
            assertNotNull(changelog, "missing Liquibase changelog")
            val xml = changelog.bufferedReader().use { it.readText() }
            PostgresEventLogSchema.MIGRATION_SCRIPTS.forEach { fileName ->
                assertTrue(xml.contains(fileName), "changelog missing $fileName")
            }
        }
    }
}
