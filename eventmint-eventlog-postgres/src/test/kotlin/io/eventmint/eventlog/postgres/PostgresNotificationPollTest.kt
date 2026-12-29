package io.eventmint.eventlog.postgres

import org.postgresql.PGConnection
import java.io.PrintWriter
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.sql.Statement
import javax.sql.DataSource
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class PostgresNotificationPollTest {
    @Test
    fun `LISTEN failure closes the checked-out connection`() {
        val dataSource = ListenDataSource(failListen = true)

        assertFailsWith<SQLException> {
            JdbcPostgresNotificationPoll(dataSource, TestContext.Order.topic)
        }

        assertEquals(1, dataSource.checkouts)
        assertEquals(1, dataSource.closes)
        assertTrue(dataSource.listenAttempted)
    }

    @Test
    fun `close returns the connection once`() {
        val dataSource = ListenDataSource()
        val poll = JdbcPostgresNotificationPoll(dataSource, TestContext.Order.topic)

        poll.close()
        poll.close()

        assertEquals(1, dataSource.checkouts)
        assertEquals(1, dataSource.closes)
        assertEquals(
            listOf("LISTEN ${TestContext.Order.topic.channel}", "UNLISTEN *"),
            dataSource.sql,
        )
    }

    private class ListenDataSource(
        private val failListen: Boolean = false,
    ) : DataSource {
        var checkouts = 0
        var closes = 0
        var listenAttempted = false
        var lastSql: String? = null
        val sql = mutableListOf<String>()

        override fun getConnection(): Connection {
            checkouts++
            var autoCommit = true
            return proxy { method, args ->
                when (method) {
                    "setAutoCommit" -> {
                        autoCommit = args!![0] as Boolean
                        null
                    }

                    "getAutoCommit" -> {
                        autoCommit
                    }

                    "unwrap" -> {
                        proxy<PGConnection> { _, _ -> null }
                    }

                    "createStatement" -> {
                        statement()
                    }

                    "close" -> {
                        closes++
                        null
                    }

                    else -> {
                        null
                    }
                }
            }
        }

        private fun statement(): Statement =
            proxy { method, args ->
                when (method) {
                    "execute" -> {
                        lastSql = args!![0] as String
                        sql += lastSql!!
                        if (lastSql!!.startsWith("LISTEN")) {
                            listenAttempted = true
                            if (failListen) {
                                throw SQLException("LISTEN failed")
                            }
                        }
                        true
                    }

                    "close" -> {
                        null
                    }

                    else -> {
                        null
                    }
                }
            }

        override fun getConnection(username: String?, password: String?): Connection = getConnection()

        override fun getLogWriter(): PrintWriter? = null

        override fun setLogWriter(out: PrintWriter?) = Unit

        override fun setLoginTimeout(seconds: Int) = Unit

        override fun getLoginTimeout() = 0

        override fun getParentLogger() = error("unused")

        override fun <T : Any?> unwrap(iface: Class<T>?) = error("unused")

        override fun isWrapperFor(iface: Class<*>?) = false

        private companion object {
            inline fun <reified T> proxy(crossinline answer: (String, Array<Any?>?) -> Any?): T =
                Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { proxy, method, args ->
                    when (method.name) {
                        "equals" -> proxy === args?.get(0)
                        "hashCode" -> System.identityHashCode(proxy)
                        "toString" -> "fake ${T::class.java.simpleName}"
                        else -> answer(method.name, args)
                    }
                } as T
        }
    }
}
