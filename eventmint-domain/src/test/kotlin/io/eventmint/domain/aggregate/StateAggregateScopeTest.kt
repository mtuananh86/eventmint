package io.eventmint.domain.aggregate

import io.eventmint.core.types.ids.Identifier
import kotlin.test.Test
import kotlin.test.assertEquals

private data class SampleId(
    override val value: String,
) : Identifier

private data class SampleRoot(
    val name: String,
) : AggregateRoot

private fun <AR : AggregateRoot, ID : Identifier> BaseAggregateScope<AR, ID>.decisionKey(): String =
    "${id.value}@$version"

class StateAggregateScopeTest {
    @Test
    fun `marker scope exposes base members and accepts base extensions`() {
        val scope = SampleStateScope(SampleId("order-1"), SampleRoot("open"), version = 4L)

        assertEquals("order-1", scope.id.value)
        assertEquals(4L, scope.version)
        assertEquals("open", scope.root.name)
        assertEquals("order-1@4", scope.decisionKey())
    }

    @Test
    fun `unpersisted state scope reports version 0`() {
        val scope = SampleStateScope(SampleId("order-2"), SampleRoot("draft"), version = 0L)

        assertEquals(0L, scope.version)
        assertEquals("order-2@0", scope.decisionKey())
    }
}

private class SampleStateScope(
    override val id: SampleId,
    override val root: SampleRoot,
    override val version: Long,
) : StateAggregateScope<SampleRoot, SampleId>
