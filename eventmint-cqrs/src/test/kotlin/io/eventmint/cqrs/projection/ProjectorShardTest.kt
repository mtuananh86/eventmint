package io.eventmint.cqrs.projection

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ProjectorShardTest {
    @Test
    fun `default deployment uses shard 1 and one shard`() {
        assertEquals(ProjectorShard.ONE, ProjectorDeployment.SINGLE.shard)
        assertEquals(1, ProjectorDeployment.SINGLE.shardCount)
        assertTrue(ProjectorShards.accepts("any-stream", ProjectorDeployment.SINGLE))
    }

    @Test
    fun `blank shard is rejected`() {
        assertFailsWith<IllegalArgumentException> { ProjectorShard("  ") }
    }

    @Test
    fun `shardCount below 1 is rejected`() {
        assertFailsWith<IllegalArgumentException> {
            ProjectorDeployment(shardCount = 0)
        }
    }

    @Test
    fun `multi-shard assignment keeps one stream on one shard`() {
        val streamId = "11111111-1111-1111-1111-111111111111"
        val shard = ProjectorShards.shardOf(streamId, shardCount = 4)
        val deployment = ProjectorDeployment(shard = shard, shardCount = 4)
        val other = (1..4).map { ProjectorShard(it.toString()) }.first { it != shard }

        assertTrue(shard.value.toInt() in 1..4)
        assertTrue(ProjectorShards.accepts(streamId, deployment))
        assertFalse(ProjectorShards.accepts(streamId, deployment.copy(shard = other)))
    }

    @Test
    fun `postgres multi-shard runners require a numeric shard in range`() {
        val deployment = ProjectorDeployment(
            shard = ProjectorShard("0"),
            shardCount = 2,
        )

        assertFailsWith<IllegalArgumentException> {
            ProjectorShards.requirePostgresAssignment(deployment)
        }
    }
}
