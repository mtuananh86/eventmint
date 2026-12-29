package io.eventmint.cqrs.projection

/**
 * Shard or partition identity for one projector runner.
 *
 * The checkpoint and run lock key is `(projectorId, contextId, shard)`.
 * The default is [ONE] (`"1"`): one live instance per projector and context.
 * A Kafka adapter may store the partition number as the shard value, including `"0"`.
 *
 * @param value Non-blank shard or partition label. A number or a string qualifier is allowed.
 */
data class ProjectorShard(
    val value: String,
) {
    init {
        require(value.isNotBlank()) { "ProjectorShard must not be blank" }
    }

    override fun toString(): String = value

    companion object {
        /** Default shard for a single-instance projector. */
        val ONE: ProjectorShard = ProjectorShard("1")
    }
}

/**
 * Deployment slot for one projector runner.
 *
 * [shard] is the checkpoint and lock identity for this process.
 * [shardCount] is how many shards share one projector and context in this deploy.
 * The defaults are shard `1` and shard count `1`: one Postgres instance reads the whole context log.
 * Postgres `shardCount` above `1` splits handler work and checkpoint rows by stream hash.
 * Each of those shards still pages the shared log.
 *
 * These values belong to the runner, not to [ProjectorDefinition].
 */
data class ProjectorDeployment(
    val shard: ProjectorShard = ProjectorShard.ONE,
    val shardCount: Int = 1,
) {
    init {
        require(shardCount >= 1) { "shardCount must be >= 1, got $shardCount" }
    }

    companion object {
        /** Default single-instance deployment. */
        val SINGLE: ProjectorDeployment = ProjectorDeployment()
    }
}

/**
 * Built-in assignment of an event-log stream to a numeric shard.
 *
 * When [ProjectorDeployment.shardCount] is 1, every event belongs to the deployed shard
 * and the runner reads the whole log.
 * When it is greater than 1, shards are `"1"` through the count, and a stream stays on one shard.
 */
object ProjectorShards {
    /**
     * @param streamId Stream or aggregate id that owns the event.
     * @param shardCount Number of shards. `1` returns [ProjectorShard.ONE].
     * @return Shard for [streamId].
     */
    fun shardOf(streamId: String, shardCount: Int): ProjectorShard {
        require(shardCount >= 1) { "shardCount must be >= 1, got $shardCount" }
        if (shardCount == 1) return ProjectorShard.ONE
        val index = Math.floorMod(streamId.hashCode(), shardCount) + 1
        return ProjectorShard(index.toString())
    }

    /**
     * Whether [streamId] belongs to [deployment]'s shard.
     *
     * A single-shard deployment accepts every stream. A multi-shard deployment accepts streams
     * assigned to [ProjectorDeployment.shard].
     */
    fun accepts(streamId: String, deployment: ProjectorDeployment): Boolean {
        if (deployment.shardCount == 1) return true
        return shardOf(streamId, deployment.shardCount) == deployment.shard
    }

    /**
     * Checks that a multi-shard Postgres runner uses a numeric shard in `1..shardCount`.
     *
     * A single-shard deployment may use the default shard or another label, and still reads the whole log.
     * A Kafka adapter that binds one partition does not use this check.
     */
    fun requirePostgresAssignment(deployment: ProjectorDeployment) {
        if (deployment.shardCount == 1) return
        val shardNumber = deployment.shard.value.toIntOrNull()
        require(shardNumber != null && shardNumber in 1..deployment.shardCount) {
            "Postgres shardCount ${deployment.shardCount} requires shard 1..${deployment.shardCount}, " +
                "got ${deployment.shard}"
        }
    }
}
