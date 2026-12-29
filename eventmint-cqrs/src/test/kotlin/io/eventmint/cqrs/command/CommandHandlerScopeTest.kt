package io.eventmint.cqrs.command

import io.eventmint.core.auth.AuthContext
import io.eventmint.core.metadata.MetadataKey
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * [buildCommandHandler] shapes, command context accessors, interceptor hooks, and bus error types.
 */
class CommandHandlerScopeTest {
    private data class Ping(
        val value: String,
    ) : Command

    @Nested
    inner class HandlerShapes {
        @Test
        fun `each handle shape reaches the registered function`() = runBlocking {
            val seen = mutableListOf<String>()
            val ctx = CommandContext()

            val commandOnly: (Ping) -> Unit = { cmd -> seen += "cmd:${cmd.value}" }
            val contextFirst: (CommandContext, Ping) -> Unit = { c, cmd -> seen += "ctx:${cmd.value}:${c === ctx}" }
            val commandFirst: (Ping, CommandContext) -> Unit = { cmd, _ -> seen += "legacy:${cmd.value}" }
            val suspendCommand: suspend (Ping) -> Unit = { cmd -> seen += "suspend:${cmd.value}" }
            val suspendContext: suspend (
                CommandContext,
                Ping,
            ) -> Unit = { _, cmd -> seen += "suspend-ctx:${cmd.value}" }
            val suspendLegacy: suspend (Ping, CommandContext) -> Unit = { cmd, _ ->
                seen +=
                    "suspend-legacy:${cmd.value}"
            }
            val suspendResult: suspend (CommandContext, Ping) -> Any? = { _, cmd -> "ok:${cmd.value}" }

            buildCommandHandler<Ping> { handle(commandOnly) }.handle(ctx, Ping("a"))
            buildCommandHandler<Ping> { handle(contextFirst) }.handle(ctx, Ping("b"))
            buildCommandHandler<Ping> { handle(commandFirst) }.handle(ctx, Ping("c"))
            buildCommandHandler<Ping> { handle(suspendCommand) }.handle(ctx, Ping("d"))
            buildCommandHandler<Ping> { handle(suspendContext) }.handle(ctx, Ping("e"))
            buildCommandHandler<Ping> { handle(suspendLegacy) }.handle(ctx, Ping("f"))
            val result = buildCommandHandler<Ping> { handle(suspendResult) }.handle(ctx, Ping("g"))

            assertEquals(
                listOf("cmd:a", "ctx:b:true", "legacy:c", "suspend:d", "suspend-ctx:e", "suspend-legacy:f"),
                seen,
            )
            assertEquals("ok:g", result)
        }

        @Test
        fun `empty or double registration fails at build time`() {
            assertFailsWith<IllegalStateException> {
                buildCommandHandler<Ping> { }
            }
            val ignore: (Ping) -> Unit = { }
            assertFailsWith<IllegalStateException> {
                buildCommandHandler<Ping> {
                    handle(ignore)
                    handle(ignore)
                }
            }
        }
    }

    @Nested
    inner class ContextAndBusErrors {
        @Test
        fun `command context stores typed metadata and requires auth`() {
            val key = MetadataKey.ofString("trace")
            val ctx = CommandContext(auth = AuthContext("user-1"))
            ctx[key] = "abc"
            assertEquals("abc", ctx[key])
            assertEquals("user-1", ctx.requireAuth().principalId)
            assertFailsWith<io.eventmint.core.auth.UnauthorizedException> {
                CommandContext().requireAuth()
            }
        }

        @Test
        fun `missing handler and duplicate registration name the command type`() = runBlocking {
            val bus = buildCommandBus { }
            val missing = assertFailsWith<CommandHandlerNotFoundException> {
                bus.dispatch(CommandContext(), Ping("x"))
            }
            assertTrue(missing.message!!.contains("Ping"))

            val duplicate = assertFailsWith<DuplicateCommandRegistrationException> {
                buildCommandBus {
                    on<Ping>(CommandHandler { _, _ -> })
                    on<Ping>(CommandHandler { _, _ -> })
                }
            }
            assertEquals(Ping::class, duplicate.commandClass)
            assertNull(duplicate.registrationOwner)
        }

        @Test
        fun `interceptor support before after and default onError still propagate`() = runBlocking {
            val trace = mutableListOf<String>()
            val bus = buildCommandBus {
                interceptor(
                    object : CommandInterceptorSupport() {
                        override suspend fun before(context: CommandContext, command: Command) {
                            trace += "before"
                        }

                        override suspend fun after(context: CommandContext, command: Command) {
                            trace += "after"
                        }
                    },
                )
                on<Ping>(CommandHandler { _, _ -> error("boom") })
            }
            assertFailsWith<IllegalStateException> { bus.dispatch(CommandContext(), Ping("x")) }
            assertEquals(listOf("before"), trace)
        }
    }
}
