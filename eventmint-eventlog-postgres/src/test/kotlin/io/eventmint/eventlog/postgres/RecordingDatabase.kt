package io.eventmint.eventlog.postgres

import java.io.PrintWriter
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Instant
import java.util.UUID
import javax.sql.DataSource

/** One statement a writer prepared, with the values bound to it. */
internal class RecordedStatement(
    val sql: String,
) {
    val params = mutableMapOf<Int, Any?>()
    val batches = mutableListOf<Map<Int, Any?>>()
}

/**
 * Fake JDBC that records each prepared statement and answers the creator's and appender's queries.
 * A null [streamVersion] means no `streams` row; the create insert adds one, and fails on an existing row.
 * The guarded stream update returns a row only when [streamVersion] equals the expected version.
 * Allocator queries return consecutive positions starting at [firstPosition].
 */
internal class RecordingDatabase(
    private var streamVersion: Long?,
    firstPosition: Long,
) : DataSource {
    val statements = mutableListOf<RecordedStatement>()
    var commits = 0
    var rolledBack = false
    val committed: Boolean
        get() = commits > 0
    private var nextPosition = firstPosition

    fun single(sql: String): RecordedStatement = statements.single { it.sql == sql }

    fun all(sql: String): List<RecordedStatement> = statements.filter { it.sql == sql }

    private fun newConnection(): Connection {
        var autoCommit = true
        return proxy { method, args ->
            when (method) {
                "prepareStatement" -> {
                    statement(args!![0] as String)
                }

                "getAutoCommit" -> {
                    autoCommit
                }

                "setAutoCommit" -> {
                    autoCommit = args!![0] as Boolean
                    null
                }

                "commit" -> {
                    commits++
                    null
                }

                "rollback" -> {
                    rolledBack = true
                    null
                }

                else -> {
                    null
                }
            }
        }
    }

    private fun statement(sql: String): PreparedStatement {
        val recorded = RecordedStatement(sql).also(statements::add)
        return proxy { method, args ->
            when {
                method.startsWith("set") -> {
                    recorded.params[args!![0] as Int] = args[1]
                    null
                }

                method == "addBatch" -> {
                    recorded.batches += recorded.params.toMap()
                    null
                }

                method == "executeBatch" -> {
                    IntArray(recorded.batches.size.coerceAtLeast(1)) { 1 }
                }

                method == "executeUpdate" -> {
                    when {
                        sql != PostgresEventSql.CREATE_STREAM -> {
                            1
                        }

                        streamVersion != null -> {
                            0
                        }

                        else -> {
                            streamVersion = recorded.params[4] as Long
                            1
                        }
                    }
                }

                method == "execute" -> {
                    true
                }

                method == "executeQuery" -> {
                    result(answerRows(recorded))
                }

                else -> {
                    null
                }
            }
        }
    }

    private fun answerRows(statement: RecordedStatement): List<Long>? {
        val count = statement.params[1] as? Long ?: 0L
        val version = streamVersion
        return when (statement.sql) {
            PostgresEventSql.ADVANCE_STREAM_IF_VERSION -> {
                if (version != null && statement.params[3] == version) listOf(version + count) else null
            }

            PostgresEventSql.ADVANCE_STREAM -> {
                version?.plus(count)?.let(::listOf)
            }

            PostgresEventSql.STREAM_VERSION -> {
                version?.let(::listOf)
            }

            PostgresEventSql.NEXT_SEQUENCE_VALUES -> {
                val batch = statement.params[2] as Int
                List(batch) { nextPosition++ }
            }

            PostgresEventSql.NEXT_COUNTER_VALUES -> {
                val batch = (statement.params[2] as Number).toInt()
                nextPosition += batch - 1
                listOf(nextPosition++)
            }

            else -> {
                listOf(nextPosition++)
            }
        }
    }

    private fun result(values: List<Long>?): ResultSet {
        var index = -1
        return proxy { method, _ ->
            when (method) {
                "next" -> {
                    index++
                    values != null && index < values.size
                }

                "getLong" -> {
                    values!![index]
                }

                else -> {
                    null
                }
            }
        }
    }

    override fun getConnection(): Connection = newConnection()

    override fun getConnection(username: String?, password: String?): Connection = newConnection()

    override fun getLogWriter(): PrintWriter? = null

    override fun setLogWriter(out: PrintWriter?) = Unit

    override fun setLoginTimeout(seconds: Int) = Unit

    override fun getLoginTimeout() = 0

    override fun getParentLogger() = error("unused")

    override fun <T : Any?> unwrap(iface: Class<T>?) = error("unused")

    override fun isWrapperFor(iface: Class<*>?) = false

    private companion object {
        inline fun <reified T> proxy(crossinline answer: (String, Array<Any?>?) -> Any?): T =
            Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args ->
                answer(method.name, args)
            } as T
    }
}

/** Test events for [context], each made by the context's creator at a fixed time. */
internal fun testEvents(context: TestContext, count: Int) = List(count) {
    PostgresNewEvent(
        eventId = UUID.randomUUID().toString(),
        type = context.eventType,
        occurredAt = Instant.parse("2026-01-01T00:00:00Z"),
        payload = """{"n":1}""",
        createdBy = context.createdBy,
    )
}
