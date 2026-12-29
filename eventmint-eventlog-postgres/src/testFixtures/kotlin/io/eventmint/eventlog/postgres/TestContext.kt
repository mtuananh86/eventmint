package io.eventmint.eventlog.postgres

import io.eventmint.core.context.ContextId
import io.eventmint.core.event.NotificationTopic

/**
 * Business contexts shared by the Postgres tests. Each id is a fixed `uuid`, as `context_id` columns and
 * per-context log keys require. Stream ids stay random per test; only the contexts are fixed.
 *
 * @param id Context id written to `context_id`.
 * @param streamType Aggregate type of the streams in this context.
 * @param eventType A typical event in this context.
 * @param topic Notify channel for this context.
 * @param createdBy Creator who makes the events in tests of this context. Stored in `events.created_by`.
 */
enum class TestContext(
    val id: ContextId,
    val streamType: String,
    val eventType: String,
    val topic: NotificationTopic,
    val createdBy: String,
) {
    Order(
        ContextId("0a7c3e10-5d2b-4f6a-9c81-3e5f7a9b1c01"),
        "Order",
        "OrderPlaced",
        NotificationTopic("order_events"),
        "a1c0ffee-0001-4a00-8b00-000000000001",
    ),
    Product(
        ContextId("1b8d4f21-6e3c-4a7b-8d92-4f6a8bac2d02"),
        "Product",
        "ProductListed",
        NotificationTopic("product_events"),
        "a1c0ffee-0002-4a00-8b00-000000000002",
    ),
    Customer(
        ContextId("2c9e5a32-7f4d-4b8c-9ea3-5a7b9cbd3e03"),
        "Customer",
        "CustomerRegistered",
        NotificationTopic("customer_events"),
        "a1c0ffee-0003-4a00-8b00-000000000003",
    ),
    Business(
        ContextId("3daf6b43-8a5e-4c9d-8fb4-6b8cadce4f04"),
        "Business",
        "BusinessOnboarded",
        NotificationTopic("business_events"),
        "a1c0ffee-0004-4a00-8b00-000000000004",
    ),
    Payment(
        ContextId("4eb07c54-9b6f-4dae-9ac5-7c9dbedf5a05"),
        "Payment",
        "PaymentCaptured",
        NotificationTopic("payment_events"),
        "a1c0ffee-0005-4a00-8b00-000000000005",
    ),
    Inventory(
        ContextId("5fc18d65-ac7a-4ebf-8bd6-8daecfea6b06"),
        "StockItem",
        "StockReserved",
        NotificationTopic("inventory_events"),
        "a1c0ffee-0006-4a00-8b00-000000000006",
    ),
}
