package io.eventmint.cqrs.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.Event
import io.eventmint.core.event.EventLogTopology
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.NotificationTopic
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.cqrs.projection.ProjectionDriver
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorDeployment
import io.eventmint.cqrs.projection.ProjectorShards
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier
import io.eventmint.cqrs.projection.checkpoint.EventLogCheckpointState
import io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore
import io.eventmint.cqrs.projection.engine.DefaultProjectionEngine
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import io.eventmint.eventlog.postgres.PostgresCounterTableAllocator
import io.eventmint.eventlog.postgres.PostgresEventAppender
import io.eventmint.eventlog.postgres.PostgresEventLogSchema
import io.eventmint.eventlog.postgres.PostgresEventRow
import io.eventmint.eventlog.postgres.PostgresPositionAllocator
import io.eventmint.eventlog.postgres.PostgresSequenceAllocator
import io.eventmint.eventlog.postgres.PostgresStreamCreator
import javax.sql.DataSource
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Postgres [ProjectionDriver] for a `bigint` position log.
 *
 * Cursors are `Long`. [source] reads `events` by the `position` column.
 * [notifier] decodes `LISTEN`/`NOTIFY` payloads as decimal `Long` positions.
 * [checkpointStore] saves an [EventLogCheckpointState] of `Long` cursors.
 * [eventLogEngine] wires those three into [DefaultProjectionEngine] and takes a session advisory lock
 * for `(projectorId, contextId, shard)` while that engine runs. The shard comes from
 * [ProjectorDeployment]. The default shard is `1`.
 * The supported Postgres deploy today is one live instance per projector and context.
 * That instance reads the full context log. Distinct shards keep separate checkpoint rows.
 * If the process crashes, restart it; the next run resumes from the saved checkpoint.
 *
 * Apply every script in [PostgresEventLogSchema.MIGRATION_SCRIPTS] before use. Pass [decode] so each `events` row becomes
 * the domain event your projector handles.
 *
 * [logTopology] is how [appender] orders writes, and it limits how the log can be read:
 *
 * | Log written as | PerContext readers | Global readers |
 * |---|---|---|
 * | [EventLogTopology.Global] (one lock for every append) | Safe | Safe |
 * | [EventLogTopology.PerContext] (one lock per context) | Safe | Rejected |
 *
 * Per-context locks do not order commits across contexts, so a global reader could pass a position
 * that commits later. With [PostgresCounterTableAllocator], per-context positions also repeat across contexts.
 *
 * Writers live in `eventmint-eventlog-postgres`. This driver still exposes [creator] and [appender]
 * so a CQRS-only app can write the same log the projectors read.
 *
 * @param dataSource Connections for the log, checkpoints, appends, and `LISTEN`.
 * @param logTopology Write ordering of the log. [EventLogTopology.Global] serializes every append and allows both read topologies.
 * @param decode Maps an `events` row to the domain event projectors handle.
 */
class PostgresProjectionDriver(
    private val dataSource: DataSource,
    val logTopology: EventLogTopology = EventLogTopology.PerContext,
    private val decode: (PostgresEventRow) -> Event,
) : ProjectionDriver<EventLogCheckpointState> {
    /**
     * Sources over `events` for [topology].
     *
     * @param topology [EventLogTopology.PerContext] filters by context. [EventLogTopology.Global] uses one position sequence.
     * @throws IllegalArgumentException When [topology] is [EventLogTopology.Global] and [logTopology] is [EventLogTopology.PerContext].
     */
    fun registry(topology: EventLogTopology): PostgresCheckpointedEventSourceRegistry {
        require(topology == EventLogTopology.PerContext || logTopology == EventLogTopology.Global) {
            "Global readers need a log written with EventLogTopology.Global; this log orders commits per context only"
        }
        return PostgresCheckpointedEventSourceRegistry(
            dataSource = dataSource,
            topology = topology,
            decode = decode,
        )
    }

    /**
     * Log for [contextId] under [topology]. Cursors are `Long`.
     *
     * @param contextId Context being bound. Global topology returns the shared log for every id.
     * @param topology Per-context filter or one shared sequence.
     */
    override fun source(
        contextId: ContextId,
        topology: EventLogTopology,
    ): CheckpointedEventSource =
        source(contextId, topology, ProjectorDeployment.SINGLE)

    /**
     * Log for [contextId] under [topology], filtered to [deployment].
     *
     * @param contextId Context being bound. Global topology returns the shared log for every id.
     * @param topology Per-context filter or one shared sequence.
     * @param deployment Runner shard and shard count. Default is [ProjectorDeployment.SINGLE].
     */
    fun source(
        contextId: ContextId,
        topology: EventLogTopology,
        deployment: ProjectorDeployment,
    ): CheckpointedEventSource =
        registry(topology).resolve(contextId, deployment)

    /**
     * `projector_checkpoints` store of [EventLogCheckpointState].
     * A missing row is created by [DefaultProjectionEngine] on first run.
     */
    override fun checkpointStore(): ProjectorCheckpointStore<EventLogCheckpointState> =
        PostgresProjectorCheckpointStore(dataSource)

    /**
     * Append path that adds events to an existing stream in one transaction and assigns positions
     * under the [logTopology] lock.
     *
     * @param allocator Source of the next position. Default is the `events_position_seq` sequence.
     */
    fun appender(
        allocator: PostgresPositionAllocator = PostgresSequenceAllocator(),
    ): PostgresEventAppender = PostgresEventAppender(dataSource, logTopology, allocator)

    /**
     * Create path that starts a new stream with its first events in one transaction and assigns positions
     * under the [logTopology] lock.
     *
     * @param allocator Source of the next position. Default is the `events_position_seq` sequence.
     *   Use the same allocator as [appender].
     */
    fun creator(
        allocator: PostgresPositionAllocator = PostgresSequenceAllocator(),
    ): PostgresStreamCreator = PostgresStreamCreator(dataSource, logTopology, allocator)

    /**
     * `LISTEN`/`NOTIFY` hints decoded as decimal `Long` positions.
     * Building the notifier does not check out a connection. `LISTEN` starts when the live loop collects the flow.
     *
     * @param topic Channel. Must be a single SQL identifier.
     * @param pollTimeout How long one poll waits before the loop asks again.
     */
    fun listenNotifier(
        topic: NotificationTopic,
        pollTimeout: Duration = 1.seconds,
    ): PostgresListenNotifier =
        postgresListenNotifier(
            dataSource = dataSource,
            topic = topic,
            pollTimeout = pollTimeout,
        )

    /**
     * @param topic Channel whose payload is a decimal long cursor.
     */
    override fun notifier(topic: NotificationTopic): CheckpointNotifier =
        listenNotifier(topic)

    /**
     * [DefaultProjectionEngine] for one context on this database.
     *
     * The default deploy is one live instance per `(projectorId, contextId, shard)`. The default shard is `1`.
     * If that process crashes, restart it. Distinct shards may run together.
     * The source comes from [source]. Checkpoints come from [checkpointStore] and start from
     * [EventLogCheckpointState.factory]. [topic] installs [notifier]. A null topic leaves the live loop on polling.
     *
     * @param projector Handler the engine calls for every non-empty batch.
     * @param contextId Context whose log and checkpoint row this engine uses. Global topology still keys the checkpoint by this id.
     * @param topology [EventLogTopology.PerContext] filters `events` by [contextId]. [EventLogTopology.Global] reads one shared sequence.
     *   Defaults to [logTopology]. Global needs a log written with [EventLogTopology.Global].
     * @param topic Notify channel whose payload is a decimal long cursor. Null means poll only.
     *   Catch-up does not `LISTEN`. Live sync opens a dedicated `LISTEN` connection and closes it when live sync ends.
     *   That connection is separate from the run-lock connection.
     * @param pollInterval How long the live loop waits for a hint before reading the tail.
     * @param notifierPollTimeout How long one `LISTEN` poll waits. Used only when [topic] is set.
     * @param maxRetries Extra attempts for one bounded drain. `0` runs the drain once.
     * @param retryDelay Delay before each retry.
     * @param metadata Passed through to each replay read.
     * @param deployment Runner shard and shard count. Default is [ProjectorDeployment.SINGLE].
     */
    fun eventLogEngine(
        projector: Projector,
        contextId: ContextId,
        topology: EventLogTopology = logTopology,
        topic: NotificationTopic? = null,
        pollInterval: Duration = 5.seconds,
        notifierPollTimeout: Duration = 1.seconds,
        maxRetries: Int = 0,
        retryDelay: Duration? = 1.seconds,
        metadata: EventMetadata = EmptyEventMetadata,
        deployment: ProjectorDeployment = ProjectorDeployment.SINGLE,
    ): DefaultProjectionEngine<EventLogCheckpointState> {
        ProjectorShards.requirePostgresAssignment(deployment)
        val runLock = PostgresProjectorRunLock(
            dataSource = dataSource,
            projectorId = projector.definition.id,
            contextId = projector.definition.contextId,
            shard = deployment.shard,
        )
        return DefaultProjectionEngine(
            projector = projector,
            source = source(contextId, topology, deployment),
            checkpoints = PostgresProjectorCheckpointStore(dataSource),
            initialState = EventLogCheckpointState.factory(),
            notifier = topic?.let { listenNotifier(it, notifierPollTimeout) },
            pollInterval = pollInterval,
            maxRetries = maxRetries,
            retryDelay = retryDelay,
            metadata = metadata,
            runGuard = runLock,
            shard = deployment.shard,
        )
    }
}
