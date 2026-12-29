package io.eventmint.cqrs.projection.engine

import io.eventmint.core.event.EmptyEventMetadata
import io.eventmint.core.event.EventMetadata
import io.eventmint.core.event.ProjectedEvent
import io.eventmint.core.retry.RetryExecutor
import io.eventmint.core.retry.RetrySpec
import io.eventmint.core.retry.SimpleRetryExecutor
import io.eventmint.cqrs.projection.Projector
import io.eventmint.cqrs.projection.ProjectorShard
import io.eventmint.cqrs.projection.checkpoint.CheckpointNotifier
import io.eventmint.cqrs.projection.checkpoint.CheckpointState
import io.eventmint.cqrs.projection.checkpoint.CheckpointStateFactory
import io.eventmint.cqrs.projection.checkpoint.ProjectorCheckpointStore
import io.eventmint.cqrs.projection.source.CheckpointedEventSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicBoolean
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

private val logger = Logger.getLogger(DefaultProjectionEngine::class.java.name)

/**
 * Default [ProjectionEngine] with event-log support: catch-up and live sync for one ordered log
 * and one checkpoint row.
 *
 * [replay] and [rebuild] catch up to a snapshotted tail and return.
 * The caller starts [liveSync] separately to follow later writes.
 *
 * The default supports one live runner per `(projectorId, contextId, shard)`. The default shard is
 * [io.eventmint.cqrs.projection.ProjectorShard.ONE]. Distinct shards keep separate checkpoint rows.
 * If that process crashes, restart the instance; the next run resumes from the saved checkpoint.
 *
 * [replayTo] pages [source] up to the barrier, calls [Projector.project] for non-empty batches,
 * saves the checkpoint, and gap-skips when the selector leaves holes.
 * [follow] waits on [notifier] or [pollInterval], then drains to the current [source] tail.
 * Hints only wake the loop. An idle poll does not call [Projector.project]. A failed notifier falls back to polling.
 *
 * Rebuild rewinds the state to `0` through [CheckpointState.rewindTo] and persists that rewind
 * before the first batch. Replay labels come from [CheckpointState.isReplay] on the state captured
 * at the start of each batch. Each drain retries up to [maxRetries] times and resumes from the last
 * saved checkpoint.
 *
 * A missing checkpoint row is created before the first drain by [initialState], from `0` and the tail
 * at that moment. When [runGuard] is set, run methods hold that ownership for the whole call.
 * After [runGuard] reports a lost run, the engine does not save another checkpoint.
 *
 * One engine instance runs at most one run method at a time. A second concurrent call fails with
 * [ProjectionEngineAlreadyRunningException].
 */
class DefaultProjectionEngine<S : CheckpointState<S>>(
    private val projector: Projector,
    private val source: CheckpointedEventSource,
    private val checkpoints: ProjectorCheckpointStore<S>,
    private val initialState: CheckpointStateFactory<S>,
    val notifier: CheckpointNotifier? = null,
    private val pollInterval: Duration = 5.seconds,
    private val maxRetries: Int = 0,
    private val retryDelay: Duration? = 1.seconds,
    private val metadata: EventMetadata = EmptyEventMetadata,
    private val retryExecutor: RetryExecutor = SimpleRetryExecutor,
    private val runGuard: ProjectionRunGuard? = null,
    private val shard: ProjectorShard = ProjectorShard.ONE,
) : ProjectionEngine {
    private val definition = projector.definition
    private val stop = AtomicBoolean(false)
    private val running = AtomicBoolean(false)
    private val ownershipLost = AtomicBoolean(false)

    /** Cooperative stop. The in-flight batch finishes, then the current run returns. */
    fun stop() {
        stop.set(true)
    }

    suspend fun tail(): Long = source.lastCursor(definition)

    suspend fun loadState(rebuild: Boolean, tail: Long): S {
        val stored = checkpoints.load(definition.id, definition.contextId, shard)
            ?: initialState.create(0L, tail).also { save(it) }
        if (!rebuild) {
            return stored
        }
        val rewound = stored.rewindTo(0L)
        save(rewound)
        return rewound
    }

    suspend fun replayTo(barrier: Long, state: S): S {
        val progress = Progress(state)
        replayUntil(barrier, progress)
        return progress.state
    }

    suspend fun follow(state: S) {
        syncLive(Progress(state))
    }

    override suspend fun replay() {
        withSingleRun {
            withRunOwnership {
                stop.set(false)
                val tail = tail()
                replayTo(tail, loadState(rebuild = false, tail = tail))
                ensureOwnershipHeld()
            }
        }
    }

    override suspend fun rebuild() {
        withSingleRun {
            withRunOwnership {
                stop.set(false)
                val tail = tail()
                replayTo(tail, loadState(rebuild = true, tail = tail))
                ensureOwnershipHeld()
            }
        }
    }

    override suspend fun liveSync() {
        withSingleRun {
            withRunOwnership {
                stop.set(false)
                follow(loadState(rebuild = false, tail = tail()))
                ensureOwnershipHeld()
            }
        }
    }

    private suspend fun withSingleRun(block: suspend () -> Unit) {
        if (!running.compareAndSet(false, true)) {
            throw ProjectionEngineAlreadyRunningException(
                "Projection engine is already running for projector=${definition.id}, " +
                    "contextId=${definition.contextId}, shard=$shard",
            )
        }
        try {
            block()
        } finally {
            running.set(false)
        }
    }

    private suspend fun withRunOwnership(block: suspend () -> Unit) {
        val guard = runGuard ?: return block()
        ownershipLost.set(false)
        guard.hold(
            onLost = {
                ownershipLost.set(true)
                stop()
            },
        ) {
            block()
            ensureOwnershipHeld()
        }
    }

    private fun ensureOwnershipHeld() {
        if (ownershipLost.get()) {
            throw ProjectionRunOwnershipLostException(
                "Projection run ownership was lost for projector=${definition.id}, " +
                    "contextId=${definition.contextId}, shard=$shard",
            )
        }
    }

    private class Progress<S>(
        var state: S,
    )

    private suspend fun replayUntil(barrier: Long, progress: Progress<S>) {
        if (maxRetries == 0) {
            processAllBatches(progress, barrier)
        } else {
            retryExecutor.executeAsync(retrySpec()) {
                processAllBatches(progress, barrier)
            }
        }
    }

    private suspend fun syncLive(progress: Progress<S>) {
        coroutineScope {
            val wakeChannel = Channel<Unit>(capacity = Channel.CONFLATED)
            val notificationsJob = launch {
                try {
                    val hints = notifier ?: return@launch
                    hints.notifications().collect {
                        wakeChannel.trySend(Unit)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (t: Throwable) {
                    logger.log(
                        Level.WARNING,
                        "Notification stream failed for projector=${definition.id}, " +
                            "contextId=${definition.contextId}, shard=$shard. " +
                            "Falling back to polling-only mode.",
                        t,
                    )
                }
            }
            try {
                while (!stop.get() && isActive) {
                    withTimeoutOrNull(pollInterval) { wakeChannel.receive() }
                    val barrier = tail()
                    if (barrier > progress.state.resumeAfter) {
                        replayUntil(barrier, progress)
                    }
                }
            } finally {
                notificationsJob.cancel()
                wakeChannel.close()
            }
        }
    }

    private suspend fun processAllBatches(progress: Progress<S>, barrier: Long) {
        source.replay(
            definition,
            progress.state.resumeAfter,
            barrier,
            metadata,
        ).use { stream ->
            while (!stop.get()) {
                val batch = stream.receive() ?: break
                if (batch.isEmpty()) {
                    continue
                }
                projectBatch(progress, batch)
            }
        }
        if (!stop.get() && progress.state.resumeAfter < barrier) {
            ensureOwnershipHeld()
            persistAdvance(progress, barrier)
        }
    }

    private suspend fun projectBatch(
        progress: Progress<S>,
        batch: List<ProjectedEvent>,
    ) {
        projector.project(classifyBatch(batch, progress.state))
        ensureOwnershipHeld()
        persistAdvance(progress, batch.last().position)
    }

    private fun classifyBatch(
        batch: List<ProjectedEvent>,
        batchStart: S,
    ): List<ProjectedEvent> =
        batch.map { delivery ->
            delivery.copy(replay = batchStart.isReplay(delivery.position))
        }

    private suspend fun persistAdvance(progress: Progress<S>, cursor: Long) {
        val saved = progress.state.advanceTo(cursor)
        save(saved)
        progress.state = saved
    }

    private suspend fun save(checkpoint: S) {
        ensureOwnershipHeld()
        checkpoints.save(
            definition.id,
            definition.contextId,
            checkpoint,
            definition.name,
            shard,
        )
    }

    private fun retrySpec(): RetrySpec =
        RetrySpec(
            maxAttempts = maxRetries + 1,
            shouldRetry = { error, _ -> error !is ProjectionRunOwnershipLostException },
            nextDelay = { _, _ -> retryDelay },
        )
}
