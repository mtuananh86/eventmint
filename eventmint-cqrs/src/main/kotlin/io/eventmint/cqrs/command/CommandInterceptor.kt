package io.eventmint.cqrs.command

/**
 * Execution decorator for cross-cutting concerns around command dispatch.
 *
 * Interceptors are **not** command handlers and do **not** produce successful command results.
 * They exist for logging, tracing, metrics, authorization, validation guards, retries,
 * transaction boundaries, and context enrichment — **not** for alternate command execution.
 *
 * ## Contract
 *
 * An interceptor must do exactly one of the following:
 *
 * 1. **Continue** — call [next] exactly once (possibly with an enriched [context]) and return.
 * 2. **Abort** — throw an exception without calling [next].
 *
 * Returning normally **without** calling [next] is a **contract violation**.
 * The framework detects this and fails fast with a clear exception.
 * This is unlike Spring MVC `HandlerInterceptor` or Servlet `Filter`, which can complete
 * a response without delegating; EventMint interceptors own neither a response object nor a
 * success-result channel, so silently skipping [next] is always wrong.
 *
 * ## Ordering
 *
 * Interceptors are applied in two layers by the default [CommandBus] from [buildCommandBus]:
 * - **Global interceptors** — outer shell, run for every command.
 * - **Per-command interceptors** — inner shell, run only for the registered command type.
 *
 * ```
 * Global[0] → Global[1] → PerCommand[0] → PerCommand[1] → Handler
 * ```
 *
 * ## Context enrichment
 *
 * The [context] passed to [next] may be a modified copy — interceptors can enrich
 * [CommandContext] (e.g. add tracing metadata) before forwarding downstream.
 *
 * For structured `before / after / onError` hooks, extend [CommandInterceptorSupport].
 */
fun interface CommandInterceptor {
    suspend fun intercept(
        context: CommandContext,
        command: Command,
        next: suspend (CommandContext, Command) -> Unit,
    )
}

/**
 * Template for interceptors that need distinct lifecycle hooks around command execution.
 *
 * Override only the hooks you need — all base implementations are no-ops.
 *
 * ## Contract
 *
 * This class always calls [next] between [before] and [after], so the
 * [CommandInterceptor] continuation contract is automatically satisfied.
 * To abort execution from a hook, throw from [before]; that propagates without calling [next].
 *
 * ## `onError` semantics
 *
 * [onError] is called when [next] (or a downstream interceptor or handler) throws.
 * It is intended for **observation, logging, cleanup, and exception translation** only:
 *
 * - Normal return from [onError] does **not** suppress the original exception —
 *   the framework always re-throws it after [onError] returns.
 * - Throwing a **different** exception from [onError] replaces the propagated exception
 *   (use this for exception translation, e.g. wrapping a persistence error in a domain error).
 * - [onError] itself must **not** call [next]; it runs after the chain has already completed.
 *
 * Example:
 * ```
 * class LoggingInterceptor(private val log: Logger) : CommandInterceptorSupport() {
 *     override suspend fun before(context: CommandContext, command: Command) {
 *         log.info(">> ${command::class.simpleName} correlation=${context.correlationId}")
 *     }
 *     override suspend fun after(context: CommandContext, command: Command) {
 *         log.info("<< ${command::class.simpleName} ok")
 *     }
 *     override suspend fun onError(context: CommandContext, command: Command, error: Throwable) {
 *         log.error("<< ${command::class.simpleName} failed", error)
 *         // return normally — original exception will still propagate
 *     }
 * }
 * ```
 */
abstract class CommandInterceptorSupport : CommandInterceptor {
    final override suspend fun intercept(
        context: CommandContext,
        command: Command,
        next: suspend (CommandContext, Command) -> Unit,
    ) {
        before(context, command)
        try {
            next(context, command)
            after(context, command)
        } catch (e: Throwable) {
            onError(context, command, e)
            throw e
        }
    }

    open suspend fun before(context: CommandContext, command: Command) {}

    open suspend fun after(context: CommandContext, command: Command) {}

    /**
     * Called when [next] or a downstream interceptor/handler throws.
     *
     * Override for logging, cleanup, or to translate the exception by throwing a replacement.
     * Normal return does **not** suppress [error] — the framework always re-throws it.
     */
    open suspend fun onError(context: CommandContext, command: Command, error: Throwable) {}
}
