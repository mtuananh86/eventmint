package io.eventmint.cqes.testing.domain.business

import io.eventmint.cqes.testing.domain.business.BusinessDefinition
import io.eventmint.cqes.testing.domain.business.BusinessId
import io.eventmint.cqes.testing.domain.business.CreateBusiness
import io.eventmint.cqes.testing.domain.business.RenameBusiness
import io.eventmint.cqes.testing.domain.business.UpdateBusinessBio
import io.eventmint.cqes.testing.domain.business.businessHandler
import io.eventmint.cqes.testing.domain.business.createBusiness
import io.eventmint.cqes.testing.domain.business.rename
import io.eventmint.cqes.testing.domain.business.updateBio
import io.eventmint.cqes.testing.domain.business.updateLogo
import io.eventmint.cqes.testing.support.inMemoryAggregateStore
import io.eventmint.cqrs.command.CommandContext
import io.eventmint.domain.types.ids.toAggregateId
import org.junit.jupiter.api.Nested
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/**
 * Business-context flows using [AggregateHandler] block API
 * (single flush per block).
 */
class BusinessAggregateHandlerTest {
    private val testCtx = CommandContext()

    @Nested
    inner class CreateUpdateFlows {
        @Test
        fun `create business then rename in separate update blocks`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)

            val id = BusinessId.randomId()
            h.create(id) {
                createBusiness(testCtx, name = "Cafe Blue")
            }

            h.update(id) {
                rename(testCtx, name = "Cafe Azure")
            }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertEquals("Cafe Azure", loaded.root.name)
            assertEquals(2L, loaded.version)
        }

        @Test
        fun `single update block batches rename bio and logo`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)

            val id = BusinessId.randomId()
            h.create(id) {
                createBusiness(testCtx, name = "Shop")
            }

            h.update(id) {
                rename(testCtx, name = "Shop Plus")
                updateBio(testCtx, bio = "We sell things")
                updateLogo(testCtx, logoImageId = "logo-1")
            }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertEquals("Shop Plus", loaded.root.name)
            assertEquals("We sell things", loaded.root.bio)
            assertEquals("logo-1", loaded.root.logoImageId)
            assertEquals(4L, loaded.version)
        }

        @Test
        fun `separate update blocks each append`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)

            val id = BusinessId.randomId()
            h.create(id) {
                createBusiness(testCtx, name = "Acme")
            }

            h.update(id) { rename(testCtx, name = "Acme Co") }
            h.update(id) { updateBio(testCtx, bio = "Hello") }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertEquals("Acme Co", loaded.root.name)
            assertEquals("Hello", loaded.root.bio)
            assertEquals(3L, loaded.version)
        }
    }

    @Nested
    inner class NamePolicy {
        @Test
        fun `name policy rejects blank name on create`() {
            val h = businessHandler(inMemoryAggregateStore())

            val id = BusinessId.randomId()
            assertFailsWith<IllegalArgumentException> {
                h.create(id) {
                    createBusiness(testCtx, name = "   ")
                }
            }
        }
    }

    @Nested
    inner class NoOpAndMultiBlock {
        @Test
        fun `no-op when rename to same name does not emit`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)

            val id = BusinessId.randomId()
            h.create(id) {
                createBusiness(testCtx, name = "Same")
            }

            h.update(id) {
                rename(testCtx, name = "Same")
            }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertEquals(1L, loaded.version)
        }

        @Test
        fun `single block chains rename and bio`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)

            val id = BusinessId.randomId()
            h.create(id) {
                createBusiness(testCtx, name = "Fluent")
            }

            h.update(id) {
                rename(testCtx, name = "Fluent Inc")
                updateBio(testCtx, bio = "Chained")
            }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertEquals("Fluent Inc", loaded.root.name)
            assertEquals("Chained", loaded.root.bio)
            assertEquals(3L, loaded.version)
        }

        @Test
        fun `clear logo when blank string normalized to null`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)

            val id = BusinessId.randomId()
            h.create(id) {
                createBusiness(testCtx, name = "LogoTest")
            }

            h.update(id) {
                updateLogo(testCtx, logoImageId = "x")
            }
            h.update(id) {
                updateLogo(testCtx, logoImageId = "   ")
            }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertNull(loaded.root.logoImageId)
        }
    }

    @Nested
    inner class CommandDtoAdapters {
        @Test
        fun `command DTO adapters delegate to domain scope API`() {
            val store = inMemoryAggregateStore()
            val h = businessHandler(store)
            val id = BusinessId.randomId()

            h.create(id) {
                createBusiness(testCtx, CreateBusiness(name = "Adapter Shop"))
            }
            h.update(id) {
                rename(testCtx, RenameBusiness(name = "Adapter Shop Plus"))
                updateBio(testCtx, UpdateBusinessBio(bio = "via DTO"))
            }

            val loaded = store.load(BusinessDefinition, id.toAggregateId())
            assertEquals("Adapter Shop Plus", loaded.root.name)
            assertEquals("via DTO", loaded.root.bio)
            assertEquals(3L, loaded.version)
        }
    }
}
