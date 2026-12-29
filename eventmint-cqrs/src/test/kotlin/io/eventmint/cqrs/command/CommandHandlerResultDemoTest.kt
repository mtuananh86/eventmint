/**
 * Demonstrates how to collect typed results from [CommandHandler] and [CommandBus.dispatch].
 *
 * Four patterns are shown:
 * 1. [CommandHandler] lambda that returns a typed result.
 * 2. [CommandHandler] class with a meaningful return type.
 * 3. [buildCommandBus] / `handle(::method)` with a result-returning method reference.
 * 4. Handlers with no meaningful result — [Unit] return ignored by the caller.
 */
package io.eventmint.cqrs.command

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

// ---------------------------------------------------------------------------
// Shared command DTOs and result types
// ---------------------------------------------------------------------------

private data class PlaceOrderCommand(
    val customerId: String,
    val itemCount: Int,
) : Command

private data class CancelOrderCommand(
    val orderId: String,
    val reason: String,
) : Command

private data class NotifyCustomerCommand(
    val customerId: String,
    val message: String,
) : Command

private data class OrderPlacedResult(
    val orderId: String,
    val customerId: String,
    val totalItems: Int,
)

private data class OrderCancelledResult(
    val orderId: String,
    val reason: String,
)

// ---------------------------------------------------------------------------
// Demo
// ---------------------------------------------------------------------------

class CommandHandlerResultDemoTest {
    private val ctx = CommandContext()

    // ═══════════════════════════════════════════════════════════════════════
    // Pattern 1 — CommandHandler lambda returning a typed result
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * A [CommandHandler] lambda whose last expression is a domain result object.
     * [CommandBus.dispatch] returns it as [Any?]; the caller casts to the expected type.
     */
    @Nested
    inner class LambdaHandlerWithResult {
        @Test
        fun `CommandHandler lambda returns typed OrderPlacedResult via dispatch`() = runBlocking {
            val bus = buildCommandBus {
                on<PlaceOrderCommand>(
                    CommandHandler { _, cmd ->
                        // perform work …
                        val generatedId = "ord-${cmd.customerId}-1"
                        OrderPlacedResult(
                            orderId = generatedId,
                            customerId = cmd.customerId,
                            totalItems = cmd.itemCount,
                        )
                    }
                )
            }

            val raw = bus.dispatch(ctx, PlaceOrderCommand(customerId = "cust-42", itemCount = 3))

            val result = raw as OrderPlacedResult
            assertEquals("cust-42", result.customerId)
            assertEquals(3, result.totalItems)
        }

        @Test
        fun `CommandHandler lambda can return null to signal no result`() = runBlocking {
            val bus = buildCommandBus {
                on<PlaceOrderCommand>(CommandHandler { _, _ -> null })
            }

            val result = bus.dispatch(ctx, PlaceOrderCommand("cust-0", 0))

            assertNull(result)
        }
    }

    // ═══════════════════════════════════════════════════════════════════════
    // Pattern 2 — CommandHandler class implementing the interface
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * A named class implementing [CommandHandler] whose [handle] method returns a typed result.
     * The result propagates unchanged through the bus.
     */
    @Nested
    inner class ClassHandlerWithResult {
        private inner class PlaceOrderHandler : CommandHandler<PlaceOrderCommand> {
            override suspend fun handle(context: CommandContext, command: PlaceOrderCommand): Any? =
                OrderPlacedResult(
                    orderId = "ord-class-${command.customerId}",
                    customerId = command.customerId,
                    totalItems = command.itemCount,
                )
        }

        private inner class CancelOrderHandler : CommandHandler<CancelOrderCommand> {
            override suspend fun handle(context: CommandContext, command: CancelOrderCommand): Any? =
                OrderCancelledResult(
                    orderId = command.orderId,
                    reason = command.reason,
                )
        }

        @Test
        fun `class CommandHandler returns typed result via dispatch`() = runBlocking {
            val bus = buildCommandBus {
                on<PlaceOrderCommand>(PlaceOrderHandler())
                on<CancelOrderCommand>(CancelOrderHandler())
            }

            val placed = bus.dispatch(ctx, PlaceOrderCommand("cust-99", 5)) as OrderPlacedResult
            assertEquals("cust-99", placed.customerId)
            assertEquals(5, placed.totalItems)

            val cancelled = bus.dispatch(ctx, CancelOrderCommand("ord-1", "customer request"))
                as OrderCancelledResult
            assertEquals("ord-1", cancelled.orderId)
            assertEquals("customer request", cancelled.reason)
        }
    }

    // ═══════════════════════════════════════════════════════════════════════
    // Pattern 3 — handle(::method) with a result-returning method reference
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Result-returning method references are registered via `on<C>(CommandHandler { ctx, cmd -> svc.method(ctx, cmd) })`.
     *
     * Using `handle(svc::method)` with a `-> Any?` return type causes overload ambiguity with the
     * `-> Unit` `handle` overloads (Kotlin unit coercion makes both applicable). The explicit
     * `CommandHandler { }` SAM form avoids this and correctly propagates the return value.
     */
    @Nested
    inner class MethodReferenceWithResult {
        private inner class OrderService {
            suspend fun place(ctx: CommandContext, cmd: PlaceOrderCommand): Any? =
                OrderPlacedResult(
                    orderId = "ord-ref-${cmd.customerId}",
                    customerId = cmd.customerId,
                    totalItems = cmd.itemCount,
                )

            suspend fun cancel(ctx: CommandContext, cmd: CancelOrderCommand): Any? =
                OrderCancelledResult(orderId = cmd.orderId, reason = cmd.reason)
        }

        @Test
        fun `on with CommandHandler lambda propagates result via dispatch`() = runBlocking {
            val svc = OrderService()
            val bus = buildCommandBus {
                on<PlaceOrderCommand>(CommandHandler { ctx, cmd -> svc.place(ctx, cmd) })
                on<CancelOrderCommand>(CommandHandler { ctx, cmd -> svc.cancel(ctx, cmd) })
            }

            val placed = bus.dispatch(ctx, PlaceOrderCommand("cust-ref", 2)) as OrderPlacedResult
            assertEquals("cust-ref", placed.customerId)

            val cancelled = bus.dispatch(ctx, CancelOrderCommand("ord-ref", "duplicate")) as OrderCancelledResult
            assertEquals("duplicate", cancelled.reason)
        }
    }

    // ═══════════════════════════════════════════════════════════════════════
    // Pattern 4 — Handler with no result; caller ignores return value
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Handlers with no meaningful result return [Unit]; the caller simply ignores
     * [CommandBus.dispatch]'s return value, exactly as before.
     */
    @Nested
    inner class HandlerWithNoResult {
        @Test
        fun `dispatch can be called without capturing the return value for Unit handlers`() = runBlocking {
            val notified = mutableListOf<String>()
            val bus = buildCommandBus {
                on<NotifyCustomerCommand>(
                    CommandHandler { _, cmd ->
                        notified += "${cmd.customerId}:${cmd.message}"
                        // no return statement — returns Unit implicitly
                    }
                )
            }

            // No result needed — just call dispatch like before
            bus.dispatch(ctx, NotifyCustomerCommand("cust-1", "Your order shipped"))
            bus.dispatch(ctx, NotifyCustomerCommand("cust-2", "Your order arrived"))

            assertEquals(
                listOf("cust-1:Your order shipped", "cust-2:Your order arrived"),
                notified,
            )
        }
    }

    // ═══════════════════════════════════════════════════════════════════════
    // Pattern 5 — Collecting results from multiple sequential dispatches
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Because each [CommandBus.dispatch] returns [Any?], you can collect results from a
     * sequence of independent dispatches without touching [CommandContext].
     */
    @Nested
    inner class CollectingMultipleResults {
        @Test
        fun `collect results from multiple independent dispatches`() = runBlocking {
            val bus = buildCommandBus {
                on<PlaceOrderCommand>(
                    CommandHandler { _, cmd ->
                        OrderPlacedResult("ord-${cmd.customerId}", cmd.customerId, cmd.itemCount)
                    }
                )
                on<CancelOrderCommand>(
                    CommandHandler { _, cmd ->
                        OrderCancelledResult(cmd.orderId, cmd.reason)
                    }
                )
            }

            val placed = bus.dispatch(ctx, PlaceOrderCommand("cust-A", 1)) as OrderPlacedResult
            val cancelled = bus.dispatch(ctx, CancelOrderCommand(placed.orderId, "wrong address"))
                as OrderCancelledResult

            assertEquals(placed.orderId, cancelled.orderId)
            assertEquals("wrong address", cancelled.reason)
        }
    }
}
