/**
 * Counter aggregate: root, events, [CounterDefinition], and handler type wiring.
 * Command-style extensions for tests live in [io.eventmint.cqes.testing.domain.counter.CounterAggregateHandlerTest].
 *
 * Events: [CounterCreated], [CounterIncremented] (top-level, implement [CounterEvent]).
 */
package io.eventmint.cqes.testing.domain.counter

import io.eventmint.core.context.ContextId
import io.eventmint.core.types.ids.Identifier
import io.eventmint.domain.aggregate.AggregateEvent
import io.eventmint.domain.aggregate.AggregateRoot
import io.eventmint.domain.types.AggregateType
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant

internal data class CounterId(
    override val value: String,
) : Identifier

internal data class Counter(
    val id: CounterId,
    val value: Int,
) : AggregateRoot

internal sealed interface CounterEvent : AggregateEvent

internal data class CounterCreated(
    val counterId: CounterId,
    override val occurredAt: Instant = Clock.System.now(),
) : CounterEvent

internal data class CounterIncremented(
    val delta: Int,
    override val occurredAt: Instant = Clock.System.now(),
) : CounterEvent

internal object CounterAggregateType : AggregateType {
    override fun name(): String = "TestCounter"
}

internal val CounterDefinition = AggregateDefinition(
    contextId = ContextId("cqes-test-counter"),
    type = CounterAggregateType,
    eventCodec = CounterEventCodec,
    create = { e ->
        val c = e as CounterCreated
        Counter(id = c.counterId, value = 0)
    },
    update = { root, e ->
        when (e) {
            is CounterIncremented -> root.copy(value = root.value + e.delta)
            else -> root
        }
    },
)
