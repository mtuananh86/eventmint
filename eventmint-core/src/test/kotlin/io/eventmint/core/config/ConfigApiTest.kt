package io.eventmint.core.config

import kotlinx.datetime.Instant
import kotlinx.datetime.LocalDate
import kotlinx.datetime.LocalDateTime
import kotlinx.datetime.LocalTime
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/**
 * Typed config store and the coercion used when values arrive as strings or numbers.
 */
class ConfigApiTest {
    private val host = ConfigKey.ofString("host", "localhost")
    private val port = ConfigKey.ofInt("port")
    private val timeoutMs = ConfigKey.ofLong("timeoutMs")
    private val ratio = ConfigKey.ofDouble("ratio")
    private val enabled = ConfigKey.ofBoolean("enabled")
    private val timeout = ConfigKey.ofDuration("timeout")
    private val started = ConfigKey.ofInstant("started")
    private val day = ConfigKey.ofLocalDate("day")
    private val at = ConfigKey.ofLocalDateTime("at")
    private val clock = ConfigKey.ofLocalTime("clock")
    private val server = ConfigKey.ofConfig("server")
    private val tags = ConfigKey.ofMap("tags")
    private val missing = ConfigKey.ofString("missing")

    @Nested
    inner class ImmutableConfig {
        @Test
        fun `builder group merge and defaults round trip through toMap`() {
            // Nested group() and infix to both store typed values. merge lets the other config win.
            val base = Config.build {
                host to "db.local"
                port to 5432
                group(server) {
                    host to "127.0.0.1"
                    port to 8080
                }
            }
            val overlay = Config.build {
                host to "db.prod"
                timeout to 5.seconds
            }
            val merged = base.merge(overlay).with(enabled, true)

            assertEquals("db.prod", merged[host])
            assertEquals(5432, merged.require(port))
            assertEquals("127.0.0.1", merged.require(server)[host])
            assertEquals(5.seconds, merged[timeout])
            assertTrue(merged.has(enabled))
            assertFalse(merged.has(missing))
            assertEquals("localhost", merged.getOrDefault(missing, "localhost"))
            assertEquals("localhost", Config.empty()[host])
            assertTrue(Config.EMPTY.isEmpty())
            assertEquals(0, Config.empty().size())
            assertEquals(merged, merged)
            assertTrue(merged.toString().startsWith("Config"))

            val raw = merged.toMap()
            assertEquals("db.prod", raw["host"])
            @Suppress("UNCHECKED_CAST")
            val nested = raw["server"] as Map<String, Any>
            assertEquals(8080, nested["port"])

            val rebuilt = Config.fromMap(raw)
            assertEquals(5.seconds, rebuilt[timeout])
            assertEquals("db.prod", rebuilt[host])
        }

        @Test
        fun `require fails when the key is absent and has no default`() {
            assertFailsWith<IllegalStateException> { Config.empty().require(port) }
        }

        @Test
        fun `string and number values coerce to the key type`() {
            // YAML and env maps often store every value as a string or a wider number.
            val config = Config.fromMap(
                mapOf(
                    "port" to "9090",
                    "timeoutMs" to 30,
                    "ratio" to 1,
                    "enabled" to "true",
                    "timeout" to "PT2S",
                    "started" to "2024-01-15T10:30:00Z",
                    "day" to "2024-01-15",
                    "at" to "2024-01-15T10:30:00",
                    "clock" to "10:30:00",
                    "server" to mapOf("host" to "localhost"),
                    "tags" to Config.build { host to "prod" },
                    "host" to 12,
                ),
            )

            assertEquals(9090, config[port])
            assertEquals(30L, config[timeoutMs])
            assertEquals(1.0, config[ratio])
            assertEquals(true, config[enabled])
            assertEquals(2.seconds, config[timeout])
            assertEquals(Instant.parse("2024-01-15T10:30:00Z"), config[started])
            assertEquals(LocalDate.parse("2024-01-15"), config[day])
            assertEquals(LocalDateTime.parse("2024-01-15T10:30:00"), config[at])
            assertEquals(LocalTime.parse("10:30:00"), config[clock])
            assertEquals("localhost", config.require(server)[host])
            assertEquals("prod", config.require(tags)["host"])
            assertEquals("12", config[host])
        }

        @Test
        fun `invalid coercion and unknown key types fail fast`() {
            val badPort = Config.fromMap(mapOf("port" to "nope"))
            assertFailsWith<ClassCastException> { badPort[port] }

            val badBool = Config.fromMap(mapOf("enabled" to "yes"))
            assertFailsWith<ClassCastException> { badBool[enabled] }

            val badDuration = Config.fromMap(mapOf("timeout" to 3))
            assertFailsWith<ClassCastException> { badDuration[timeout] }

            val custom = ConfigKey.of("kind", Kind::class)
            val stored = Config.fromMap(mapOf("kind" to "other"))
            assertFailsWith<ClassCastException> { stored[custom] }
        }

        @Test
        fun `kotlin duration strings and numeric narrowing are accepted`() {
            val config = Config.fromMap(
                mapOf(
                    "timeout" to "30s",
                    "timeoutMs" to "40",
                    "ratio" to "1.5",
                    "port" to 9L,
                ),
            )
            assertEquals(30.seconds, config[timeout])
            assertEquals(40L, config[timeoutMs])
            assertEquals(1.5, config[ratio])
            assertEquals(9, config[port])
        }
    }

    @Nested
    inner class KeysAndSpec {
        @Test
        fun `config keys compare by name and type and keep description copies`() {
            val described = host.withDescription("listen host")
            assertEquals(host, described)
            assertEquals(host.hashCode(), described.hashCode())
            assertTrue(described.hasDefault())
            assertFalse(port.hasDefault())
            assertTrue(described.toString().contains("listen host"))
            assertEquals(ConfigKey.ofFloat("ratio"), ConfigKey.of("ratio", Float::class))
            assertEquals("localhost", host.defaultValue)
        }

        @Test
        fun `config spec and validation results are schema only`() {
            val spec = ConfigSpec(listOf(host, port))
            assertEquals(2, spec.keys.size)
            assertTrue(ConfigSpec.EMPTY.keys.isEmpty())
            assertTrue(ConfigValidationResult.valid().valid)
            val invalid = ConfigValidationResult.invalid(
                listOf(ConfigValidationError("port", "must be positive")),
            )
            assertFalse(invalid.valid)
            assertEquals("port", invalid.errors.single().key)
        }
    }

    private enum class Kind { A, B }
}

/** Float factory used only when a caller builds a [ConfigKey] without a named helper. */
private fun ConfigKey.Companion.ofFloat(name: String): ConfigKey<Float> =
    of(name, Float::class)
