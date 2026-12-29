package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.ProjectorDeployment
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.cqrs.projection.source.CheckpointedEventSourceRegistry
import io.eventmint.cqrs.types.ids.EventSourceId
import io.eventmint.eventlog.postgres.PostgresEventRow
import javax.sql.DataSource

/**
 * [EventLogTopology.PerContext] resolves `events` filtered by that context.
 * [EventLogTopology.Global] resolves the same table as one position sequence for every context.
 *
 * @param dataSource Connections handed to each resolved source.
 * @param topology [EventLogTopology.PerContext] keeps [io.eventmint.core.context.ContextId] on the source. [EventLogTopology.Global] clears it.
 * @param decode Maps each `events` row to the domain event.
 */
class PostgresCheckpointedEventSourceRegistry(
    private val dataSource: DataSource,
    override val topology: EventLogTopology,
    private val decode: (PostgresEventRow) -> Event,
) : CheckpointedEventSourceRegistry {
    /**
     * Source for [contextId] with the default single-shard deployment.
     *
     * Per-context topology filters `events` by that id and names the source with it.
     * Global topology returns one source id, `global`, for every context id.
     *
     * @param contextId Context being bound. Ignored as a filter when [topology] is [EventLogTopology.Global].
     */
    override fun resolve(contextId: ContextId): CheckpointedEventSource =
        resolve(contextId, ProjectorDeployment.SINGLE)

    /**
     * Source for [contextId] and [deployment].
     *
     * @param contextId Context being bound. Ignored as a filter when [topology] is [EventLogTopology.Global].
     * @param deployment Runner shard and shard count. Default is [ProjectorDeployment.SINGLE].
     */
    fun resolve(
        contextId: ContextId,
        deployment: ProjectorDeployment,
    ): CheckpointedEventSource {
        val scope = if (topology == EventLogTopology.PerContext) contextId else null
        val sourceId = if (topology == EventLogTopology.PerContext) {
            EventSourceId(contextId.value)
        } else {
            EventSourceId("global")
        }
        return PostgresCheckpointedEventSource(
            dataSource = dataSource,
            contextId = scope,
            id = sourceId,
            decode = decode,
            deployment = deployment,
        )
    }
}
