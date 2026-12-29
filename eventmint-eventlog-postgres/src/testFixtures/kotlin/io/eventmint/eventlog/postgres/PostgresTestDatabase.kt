package io.eventmint.eventlog.postgres

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.testcontainers.containers.PostgreSQLContainer
import java.sql.DriverManager
import java.sql.SQLException
import javax.sql.DataSource

/**
 * One real Postgres for adapter tests, started by Testcontainers.
 * Write-concurrency tests and EventStore tests use it; fake JDBC tests do not need Docker.
 *
 * The container is slow to start, so it starts once and is reused across runs when
 * `testcontainers.reuse.enable=true` is set in `~/.testcontainers.properties`; it is then left running after the tests.
 * Each Gradle module uses its own database name from `eventmint.test.database`, so parallel module tests
 * do not drop or truncate each other's tables. The tables are dropped and recreated at startup from the
 * versioned SQL script, so a schema change applies to a reused container too.
 * The pool is created once and never closed, so tests cannot exhaust the server's connection limit.
 * Set `CI_DB_JDBC_URL` to use an existing database instead of a container. That URL's database is replaced
 * with `eventmint.test.database` when the property is set.
 *
 * Data from earlier runs stays in a reused container. Tests use the fixed [TestContext] ids, so they clear the
 * event tables before each test.
 */
object PostgresTestDatabase {
    const val POSTGRES_VERSION = "17.2-alpine"

    private val databaseName: String =
        System.getProperty("eventmint.test.database")?.takeIf { it.isNotBlank() } ?: "eventmint_testing"

    private val container by lazy {
        PostgreSQLContainer("${PostgreSQLContainer.IMAGE}:$POSTGRES_VERSION")
            .withReuse(true)
            .withDatabaseName("eventmint_testing")
            .withUsername("eventmint_test_user")
            .withPassword("a really secret password for test data only")
            .withEnv("TZ", "UTC")
            .also { it.start() }
    }

    /** Pooled connections to the test database, with every [PostgresEventLogSchema.MIGRATION_SCRIPTS] file applied. */
    val dataSource: DataSource by lazy {
        require(DATABASE_NAME.matches(databaseName)) {
            "eventmint.test.database must be a single identifier, got '$databaseName'"
        }
        val config = HikariConfig().apply {
            val ciUrl = System.getenv("CI_DB_JDBC_URL")
            if (ciUrl != null) {
                jdbcUrl = replaceDatabase(ciUrl, databaseName)
                ensureDatabase(ciUrl, username, password, databaseName)
            } else {
                jdbcUrl = replaceDatabase(container.jdbcUrl, databaseName)
                username = container.username
                password = container.password
                ensureDatabase(container.jdbcUrl, container.username, container.password, databaseName)
            }
            maximumPoolSize = 32
            connectionTimeout = 5_000
            initializationFailTimeout = 30_000
        }
        HikariDataSource(config).also { pool ->
            pool.connection.use { connection ->
                connection.createStatement().use { statement ->
                    statement.execute(
                        "drop table if exists events, audits, streams, event_log_counters, " +
                            "projector_checkpoints; " +
                            "drop sequence if exists events_position_seq",
                    )
                    statement.execute(PostgresEventLogSchema.DDL)
                }
            }
        }
    }

    private fun ensureDatabase(
        adminUrl: String,
        username: String?,
        password: String?,
        name: String,
    ) {
        DriverManager.getConnection(adminUrl, username, password).use { connection ->
            connection.createStatement().use { statement ->
                val exists = statement.executeQuery(
                    "SELECT 1 FROM pg_database WHERE datname = '$name'",
                ).use { rows -> rows.next() }
                if (!exists) {
                    try {
                        statement.execute("CREATE DATABASE $name")
                    } catch (error: SQLException) {
                        if (error.sqlState != "42P04") throw error
                    }
                }
            }
        }
    }

    private fun replaceDatabase(jdbcUrl: String, name: String): String {
        val query = jdbcUrl.substringAfter('?', missingDelimiterValue = "")
        val withoutQuery = jdbcUrl.substringBefore('?')
        val prefix = withoutQuery.substringBeforeLast('/')
        return if (query.isEmpty()) "$prefix/$name" else "$prefix/$name?$query"
    }

    private val DATABASE_NAME = Regex("^[A-Za-z_][A-Za-z0-9_]*$")
}
