package io.eventmint.cqrs.command

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

// Shared result type used in HandlerResultPropagation tests
private data class OrderCreatedResult(
    val id: String,
    val total: Int,
)

class CommandBusBuilderTest {
    private data class CreateOrderCommand(
        val id: String,
    ) : Command

    private data class CancelOrderCommand(
        val id: String,
    ) : Command

    @Nested
    inner class DispatchAndInterceptors {
        /** Builder DSL wires handler; dispatch reaches handler with suspend. */
        @Test
        fun `registers and dispatches handler from builder dsl`() = runBlocking {
            val handled = mutableListOf<String>()
            val bus = buildCommandBus {
                on<CreateOrderCommand>(
                    CommandHandler { _, command ->
                        handled += command.id
                    }
                )
            }

            bus.dispatch(CommandContext(), CreateOrderCommand("o-1"))

            assertEquals(listOf("o-1"), handled)
        }

        /** `handle(::method)` infers command type like buildEventHandler / buildCommandHandler. */
        @Test
        fun `registers via handle method reference`() = runBlocking {
            val handled = mutableListOf<String>()
            val registrations = object {
                suspend fun onCreate(ctx: CommandContext, command: CreateOrderCommand) {
                    handled += command.id
                }
            }
            val bus = buildCommandBus {
                handle(registrations::onCreate)
            }

            bus.dispatch(CommandContext(), CreateOrderCommand("o-ref"))

            assertEquals(listOf("o-ref"), handled)
        }

        @Test
        fun `handle with per command interceptors`() = runBlocking {
            val callOrder = mutableListOf<String>()
            val h = object {
                suspend fun onCreate(ctx: CommandContext, command: CreateOrderCommand) {
                    callOrder += "handler"
                }
            }
            val bus = buildCommandBus {
                handle(h::onCreate) {
                    interceptor(
                        CommandInterceptor { context, command, next ->
                            callOrder += "per"
                            next(context, command)
                        },
                    )
                }
            }

            bus.dispatch(CommandContext(), CreateOrderCommand("x"))

            assertEquals(listOf("per", "handler"), callOrder)
        }

        /** Global interceptors wrap per-command interceptors wrap handler. */
        @Test
        fun `applies global then per command interceptors in expected order`() = runBlocking {
            val callOrder = mutableListOf<String>()
            val bus = buildCommandBus {
                interceptor { context, command, next ->
                    callOrder += "global-before"
                    next(context, command)
                    callOrder += "global-after"
                }
                on<CreateOrderCommand>(
                    handler = { _, _ ->
                        callOrder += "handler"
                    },
                ) {
                    interceptor { context, command, next ->
                        callOrder += "per-before"
                        next(context, command)
                        callOrder += "per-after"
                    }
                }
            }

            bus.dispatch(CommandContext(), CreateOrderCommand("o-2"))

            assertEquals(
                listOf("global-before", "per-before", "handler", "per-after", "global-after"),
                callOrder,
            )
        }
    }

    @Nested
    inner class InterceptorContract {
        /**
         * Interceptor that returns normally without calling [next] is a contract violation.
         * The framework must fail fast with a clear [IllegalStateException].
         */
        @Test
        fun `interceptor omitting next is detected and throws`() = runBlocking {
            val bus = buildCommandBus {
                interceptor(
                    CommandInterceptor { _, _, _ ->
                        // returns normally without calling next — contract violation
                    }
                )
                on<CreateOrderCommand>({ _, _ -> })
            }

            assertFailsWith<IllegalStateException> {
                bus.dispatch(CommandContext(), CreateOrderCommand("o-x"))
            }
        }

        /** Interceptor may abort execution by throwing; the exception propagates to the caller. */
        @Test
        fun `interceptor can abort by throwing`() = runBlocking {
            val handled = mutableListOf<String>()
            val bus = buildCommandBus {
                interceptor(
                    CommandInterceptor { _, _, _ ->
                        throw IllegalArgumentException("aborted by interceptor")
                    }
                )
                on<CreateOrderCommand>(CommandHandler { _, cmd -> handled += cmd.id })
            }

            val ex = assertFailsWith<IllegalArgumentException> {
                bus.dispatch(CommandContext(), CreateOrderCommand("o-abort"))
            }
            assertEquals("aborted by interceptor", ex.message)
            assertEquals(emptyList<String>(), handled)
        }

        /**
         * [CommandInterceptorSupport.onError] is called for observation/logging.
         * Normal return from [onError] does not suppress the original exception —
         * the framework always re-throws it.
         */
        @Test
        fun `interceptor support onError rethrows original when returning normally`() = runBlocking {
            val observedErrors = mutableListOf<String>()
            val observingInterceptor = object : CommandInterceptorSupport() {
                override suspend fun onError(
                    context: CommandContext,
                    command: Command,
                    error: Throwable,
                ) {
                    observedErrors += error.message ?: "?"
                    // return normally — original must still propagate
                }
            }
            val bus = buildCommandBus {
                interceptor(observingInterceptor)
                on<CreateOrderCommand>(
                    CommandHandler { _, _ ->
                        throw IllegalStateException("handler failure")
                    }
                )
            }

            val ex = assertFailsWith<IllegalStateException> {
                bus.dispatch(CommandContext(), CreateOrderCommand("o-err"))
            }
            assertEquals("handler failure", ex.message)
            assertEquals(listOf("handler failure"), observedErrors)
        }

        /**
         * Throwing from [CommandInterceptorSupport.onError] replaces the propagated exception —
         * use this for exception translation.
         */
        @Test
        fun `interceptor support onError can translate exception by throwing`() = runBlocking {
            val translatingInterceptor = object : CommandInterceptorSupport() {
                override suspend fun onError(
                    context: CommandContext,
                    command: Command,
                    error: Throwable,
                ): Unit = throw IllegalArgumentException("translated: ${error.message}")
            }
            val bus = buildCommandBus {
                interceptor(translatingInterceptor)
                on<CreateOrderCommand>(
                    CommandHandler { _, _ ->
                        throw IllegalStateException("raw failure")
                    }
                )
            }

            val ex = assertFailsWith<IllegalArgumentException> {
                bus.dispatch(CommandContext(), CreateOrderCommand("o-translate"))
            }
            assertEquals("translated: raw failure", ex.message)
        }

        /** Successful result always comes from the terminal handler, not from the interceptor. */
        @Test
        fun `successful result comes from terminal handler not interceptor`() = runBlocking {
            val handled = mutableListOf<String>()
            val bus = buildCommandBus {
                interceptor { context, command, next ->
                    // enriches context but does not produce the result
                    next(context, command)
                }
                on<CreateOrderCommand>(CommandHandler { _, cmd -> handled += cmd.id })
            }

            bus.dispatch(CommandContext(), CreateOrderCommand("o-result"))

            assertEquals(listOf("o-result"), handled)
        }
    }

    /**
     * [CommandBus.dispatch] returns the handler result as [Any?].
     * Handlers with no meaningful result return [Unit]; callers that don't need the result ignore it.
     */
    @Nested
    inner class HandlerResultPropagation {
        @Test
        fun `dispatch returns typed result from CommandHandler lambda`() = runBlocking {
            val bus = buildCommandBus {
                on<CreateOrderCommand>(
                    CommandHandler { _, cmd ->
                        OrderCreatedResult(id = cmd.id, total = 42)
                    }
                )
            }

            val raw = bus.dispatch(CommandContext(), CreateOrderCommand("o-typed"))

            val result = raw as OrderCreatedResult
            assertEquals("o-typed", result.id)
            assertEquals(42, result.total)
        }

        @Test
        fun `dispatch returns null when handler explicitly returns null`() = runBlocking {
            val bus = buildCommandBus {
                on<CreateOrderCommand>(CommandHandler { _, _ -> null })
            }

            val result = bus.dispatch(CommandContext(), CreateOrderCommand("o-null"))

            assertEquals(null, result)
        }

        @Test
        fun `dispatch returns Unit when handler has no result`() = runBlocking {
            val handled = mutableListOf<String>()
            val bus = buildCommandBus {
                on<CreateOrderCommand>(
                    CommandHandler { _, cmd ->
                        handled += cmd.id
                        // no explicit return — returns Unit
                    }
                )
            }

            val result = bus.dispatch(CommandContext(), CreateOrderCommand("o-unit"))

            assertEquals(listOf("o-unit"), handled)
            @Suppress("USELESS_IS_CHECK")
            assertTrue(result is Unit)
        }

        @Test
        fun `dispatch returns result through global and per command interceptor chain`() = runBlocking {
            val callOrder = mutableListOf<String>()
            val bus = buildCommandBus {
                interceptor { context, command, next ->
                    callOrder += "global-before"
                    next(context, command)
                    callOrder += "global-after"
                }
                on<CreateOrderCommand>(
                    handler = CommandHandler { _, cmd ->
                        callOrder += "handler"
                        OrderCreatedResult(id = cmd.id, total = 99)
                    },
                ) {
                    interceptor { context, command, next ->
                        callOrder += "per-before"
                        next(context, command)
                        callOrder += "per-after"
                    }
                }
            }

            val raw = bus.dispatch(CommandContext(), CreateOrderCommand("o-chain"))

            assertEquals(
                listOf("global-before", "per-before", "handler", "per-after", "global-after"),
                callOrder,
            )
            val result = raw as OrderCreatedResult
            assertEquals("o-chain", result.id)
            assertEquals(99, result.total)
        }

        @Test
        fun `dispatch returns result via on with CommandHandler lambda`() = runBlocking {
            val handlers = object {
                suspend fun onCreate(ctx: CommandContext, cmd: CreateOrderCommand): Any? =
                    OrderCreatedResult(id = cmd.id, total = 7)
            }
            val bus = buildCommandBus {
                on<CreateOrderCommand>(CommandHandler { ctx, cmd -> handlers.onCreate(ctx, cmd) })
            }

            val result = bus.dispatch(CommandContext(), CreateOrderCommand("o-ref")) as OrderCreatedResult

            assertEquals("o-ref", result.id)
            assertEquals(7, result.total)
        }
    }

    @Nested
    inner class RegistrationAndDispatchErrors {
        /** Two on<> for same command type fails at build time. */
        @Test
        fun `duplicate command registration throws on build`() {
            assertFailsWith<DuplicateCommandRegistrationException> {
                buildCommandBus {
                    on<CreateOrderCommand>({ _, _ -> })
                    on<CreateOrderCommand>({ _, _ -> })
                }
            }
        }

        /** Dispatch with no registered handler for that command type throws. */
        @Test
        fun `dispatch throws when no handler registered`() = runBlocking {
            val bus = buildCommandBus {
                on<CreateOrderCommand>({ _, _ -> })
            }

            assertFailsWith<CommandHandlerNotFoundException> {
                bus.dispatch(CommandContext(), CancelOrderCommand("o-9"))
            }
        }
    }
}
