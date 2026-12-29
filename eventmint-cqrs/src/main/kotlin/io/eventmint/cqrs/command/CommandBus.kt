package io.eventmint.cqrs.command

import java.util.concurrent.ConcurrentHashMap
import kotlin.jvm.JvmName
import kotlin.reflect.KClass

// ── Public contract ───────────────────────────────────────────────────────────

/**
 * Routes commands to their registered [CommandHandler] through the interceptor chain.
 *
 * Acts as both the **dispatch entry point** and the **handler registry** — callers
 * need only a single dependency to dispatch and to register new handlers dynamically.
 *
 * The internal [CommandHandlerRegistry] is an implementation detail; callers interact
 * only through this interface.
 *
 * Use [buildCommandBus] to construct a configured instance.
 */
interface CommandBus {
    /**
     * Dispatches [command] through the global + per-command interceptor chain to its handler
     * and returns the handler's result as [Any?].
     *
     * Handlers with no meaningful result return [Unit]; callers that don't need the result
     * can ignore the return value. Callers that need a typed result cast:
     * ```kotlin
     * val result = bus.dispatch(ctx, CreateOrderCommand("o-1")) as OrderCreatedResult
     * ```
     */
    suspend fun dispatch(context: CommandContext, command: Command): Any?

    /**
     * Registers [handler] for [commandClass] with optional per-command [interceptors].
     *
     * Per-command interceptors run inside the global interceptor chain, wrapping only
     * the handler for this specific command type.
     *
     * Prefer the inline reified extension overloads for ergonomic call sites.
     */
    fun <C : Command> register(
        commandClass: KClass<C>,
        handler: CommandHandler<C>,
        interceptors: List<CommandInterceptor> = emptyList(),
    )
}

// ── Registration convenience extensions ──────────────────────────────────────

/** Registers [handler] for command type [C] with no per-command interceptors. */
inline fun <reified C : Command> CommandBus.register(handler: CommandHandler<C>) {
    register(C::class, handler)
}

/**
 * Registers [handler] for command type [C] with per-command interceptors declared
 * in [block] via [CommandRegistrationBuilder].
 *
 * ```
 * bus.register<CreateOrderCommand>(CreateOrderCommandHandler(repo)) {
 *     interceptor(OrderValidationInterceptor())
 *     interceptor(RateLimitInterceptor(perMinute = 10))
 * }
 * ```
 */
inline fun <reified C : Command> CommandBus.register(
    handler: CommandHandler<C>,
    block: CommandRegistrationBuilder.() -> Unit,
) = register(C::class, handler, CommandRegistrationBuilder().apply(block).interceptors())

// ── Registration builder ──────────────────────────────────────────────────────

/**
 * Accumulates per-command interceptors for a single command registration.
 * Used inside [CommandBus.register] and [CommandBusBuildScope.on] blocks.
 */
class CommandRegistrationBuilder {
    private val listInterceptors = mutableListOf<CommandInterceptor>()

    fun interceptor(i: CommandInterceptor): CommandRegistrationBuilder = apply {
        listInterceptors += i
    }

    @PublishedApi
    internal fun interceptors(): List<CommandInterceptor> = listInterceptors.toList()
}

// ── Internal registry ─────────────────────────────────────────────────────────

private data class CommandRegistration(
    val handler: CommandHandler<*>,
    val interceptors: List<CommandInterceptor>,
)

private class CommandHandlerRegistry {
    private val registrations = ConcurrentHashMap<KClass<out Command>, CommandRegistration>()

    fun <C : Command> register(
        commandClass: KClass<C>,
        handler: CommandHandler<C>,
        interceptors: List<CommandInterceptor>,
    ) {
        val previous = registrations.putIfAbsent(
            commandClass,
            CommandRegistration(handler, interceptors)
        )

        check(previous == null) {
            throw DuplicateCommandRegistrationException(commandClass)
        }
    }

    fun resolve(commandClass: KClass<out Command>): CommandRegistration? =
        registrations[commandClass]
}

// ── Default implementation ────────────────────────────────────────────────────

/**
 * Default [CommandBus] implementation (internal — use [buildCommandBus]).
 *
 * Builds a two-layer interceptor pipeline per dispatch:
 * - **Outer** — [globalInterceptors] applied to every command.
 * - **Inner** — per-command interceptors declared at registration time.
 *
 * ```
 * Global[0] → Global[N] → PerCommand[0] → PerCommand[N] → Handler
 * ```
 */
internal class DefaultCommandBus(
    private val globalInterceptors: List<CommandInterceptor> = emptyList(),
) : CommandBus {
    private val registry = CommandHandlerRegistry()

    override fun <C : Command> register(
        commandClass: KClass<C>,
        handler: CommandHandler<C>,
        interceptors: List<CommandInterceptor>,
    ) {
        registry.register(commandClass, handler, interceptors)
    }

    override suspend fun dispatch(context: CommandContext, command: Command): Any? {
        val registration = registry.resolve(command::class)
            ?: throw CommandHandlerNotFoundException(command::class)

        var result: Any? = null
        val terminal: suspend (CommandContext, Command) -> Unit = { ctx, cmd ->
            @Suppress("UNCHECKED_CAST")
            result = (registration.handler as CommandHandler<Command>).handle(ctx, cmd)
        }

        runInterceptorChain(
            globalInterceptors,
            registration.interceptors,
            context,
            command,
            terminal,
        )
        return result
    }
}

// ── Builder DSL ───────────────────────────────────────────────────────────────

/**
 * DSL for [buildCommandBus]: global interceptors and per-command registrations.
 * Implementations are internal; callers use only this interface and [buildCommandBus].
 */
interface CommandBusBuildScope {
    /** Adds a global interceptor applied to every dispatched command. */
    fun interceptor(i: CommandInterceptor): CommandBusBuildScope

    /**
     * Registers [handler] for [commandClass] with optional per-command [interceptors].
     * Prefer the reified [on] extension for typical call sites.
     */
    fun <C : Command> registerCommand(
        commandClass: KClass<C>,
        handler: CommandHandler<C>,
        interceptors: List<CommandInterceptor> = emptyList(),
    ): CommandBusBuildScope
}

/**
 * Registers [handler] for command type [C] with optional per-command interceptors
 * declared in [block].
 */
inline fun <reified C : Command> CommandBusBuildScope.on(
    handler: CommandHandler<C>,
    block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        handler,
        CommandRegistrationBuilder().apply(block).interceptors()
    )

/**
 * Registers a handler from a function or method reference, same shapes as [buildCommandHandler]
 * and the projection **`handle(::onEvent)`** style — type [C] is inferred (no `on<MyCommand>(...)`).
 *
 * Optional [block] adds per-command interceptors, like [on].
 */
inline fun <reified C : Command> CommandBusBuildScope.handle(
    noinline handler: (C) -> Unit,
    noinline block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        { _, cmd -> handler(cmd) },
        CommandRegistrationBuilder().apply(block).interceptors(),
    )

@JvmName("handleBusContextFirst")
inline fun <reified C : Command> CommandBusBuildScope.handle(
    noinline handler: (CommandContext, C) -> Unit,
    noinline block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        { ctx, cmd -> handler(ctx, cmd) },
        CommandRegistrationBuilder().apply(block).interceptors(),
    )

@JvmName("handleBusCommandFirst")
inline fun <reified C : Command> CommandBusBuildScope.handle(
    noinline handler: (C, CommandContext) -> Unit,
    noinline block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        { ctx, cmd -> handler(cmd, ctx) },
        CommandRegistrationBuilder().apply(block).interceptors(),
    )

@JvmName("handleBusSuspendCommandOnly")
inline fun <reified C : Command> CommandBusBuildScope.handle(
    noinline handler: suspend (C) -> Unit,
    noinline block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        { _, cmd -> handler(cmd) },
        CommandRegistrationBuilder().apply(block).interceptors(),
    )

@JvmName("handleBusSuspendContextFirst")
inline fun <reified C : Command> CommandBusBuildScope.handle(
    noinline handler: suspend (CommandContext, C) -> Unit,
    noinline block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        { ctx, cmd -> handler(ctx, cmd) },
        CommandRegistrationBuilder().apply(block).interceptors(),
    )

inline fun <reified C : Command> CommandBusBuildScope.handle(
    noinline handler: suspend (C, CommandContext) -> Unit,
    noinline block: CommandRegistrationBuilder.() -> Unit = {},
): CommandBusBuildScope =
    registerCommand(
        C::class,
        { ctx, cmd -> handler(cmd, ctx) },
        CommandRegistrationBuilder().apply(block).interceptors(),
    )

/**
 * Builds a configured [CommandBus].
 *
 * Handler results are propagated back through [CommandBus.dispatch] as [Any?].
 * Handlers with no meaningful result return [Unit]; callers that don't need the result ignore it.
 *
 * Use `handle(::method)` for void/Unit handlers.  For result-returning handlers use
 * `on<C>(CommandHandler { ctx, cmd -> service.method(ctx, cmd) })` to preserve the return value
 * (using `handle(service::method)` with a `-> Any?` method reference causes overload ambiguity).
 *
 * ```
 * val bus = buildCommandBus {
 *     interceptor(LoggingInterceptor(logger))        // global — all commands
 *
 *     on<CreateOrderCommand>(CreateOrderCommandHandler(repo)) {
 *         interceptor(OrderValidationInterceptor())  // per-command
 *     }
 *
 *     // Result-returning handler — use on<> with explicit CommandHandler lambda:
 *     on<PlaceOrderCommand>(CommandHandler { ctx, cmd -> orderService.place(ctx, cmd) })
 *
 *     // Void handler — handle(::method) shorthand works fine:
 *     handle(::onCancel)
 * }
 *
 * // Capture handler result:
 * val result = bus.dispatch(ctx, PlaceOrderCommand("o-1")) as OrderCreatedResult
 * ```
 */
fun buildCommandBus(block: CommandBusBuildScope.() -> Unit): CommandBus =
    DefaultCommandBusBuilder().apply(block).build()

internal class DefaultCommandBusBuilder : CommandBusBuildScope {
    private val globalInterceptors = mutableListOf<CommandInterceptor>()

    private data class PendingRegistration(
        val commandClass: KClass<out Command>,
        val handler: CommandHandler<*>,
        val interceptors: List<CommandInterceptor>,
    )

    private val registrations = mutableListOf<PendingRegistration>()

    override fun interceptor(i: CommandInterceptor): CommandBusBuildScope = apply {
        globalInterceptors += i
    }

    override fun <C : Command> registerCommand(
        commandClass: KClass<C>,
        handler: CommandHandler<C>,
        interceptors: List<CommandInterceptor>,
    ): CommandBusBuildScope = apply {
        registrations += PendingRegistration(commandClass, handler, interceptors)
    }

    fun build(): CommandBus = DefaultCommandBus(globalInterceptors.toList()).apply {
        registrations.forEach { (cmdClass, handler, interceptors) ->
            @Suppress("UNCHECKED_CAST")
            register(
                cmdClass as KClass<Command>,
                handler as CommandHandler<Command>,
                interceptors,
            )
        }
    }
}
