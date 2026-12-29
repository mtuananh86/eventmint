package io.eventmint.cqes.aggregate

import io.eventmint.core.audit.EncodedAudit
import io.eventmint.core.types.ids.AuditId
import io.eventmint.domain.types.ids.AggregateId
import io.eventmint.es.aggregate.AggregateDefinition
import kotlinx.datetime.Instant

/**
 * Writes one aggregate audit through [auditWrite].
 *
 * Core [io.eventmint.core.audit.AuditStore.write] accepts [EncodedAudit] only.
 * Adapter columns such as stream and creator are attached by [auditWrite], not by the core store contract.
 */
internal fun writeImmediateAudit(
    auditWrite: ((EncodedAudit, AggregateId, String?) -> Unit)?,
    definition: AggregateDefinition<*, *>,
    aggregateId: AggregateId,
    type: String,
    payload: String,
    metadata: String,
    occurredAt: Instant,
    createdBy: String?,
) {
    val write = checkNotNull(auditWrite) { "audit() requires an audit writer on the aggregate handler" }
    write(
        encodedAudit(
            definition = definition,
            type = type,
            payload = payload,
            metadata = metadata,
            occurredAt = occurredAt,
        ),
        aggregateId,
        createdBy,
    )
}

internal fun encodedAudit(
    definition: AggregateDefinition<*, *>,
    type: String,
    payload: String,
    metadata: String,
    occurredAt: Instant,
): EncodedAudit =
    EncodedAudit(
        contextId = definition.contextId,
        id = AuditId.randomId(),
        type = type,
        occurredAt = occurredAt,
        payload = payload,
        metadata = metadata,
    )

internal data class PendingAudit(
    val audit: EncodedAudit,
    val createdBy: String?,
)
