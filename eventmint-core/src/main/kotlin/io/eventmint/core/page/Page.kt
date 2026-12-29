package io.eventmint.core.page

/**
 * One page of a cursor read.
 *
 * [nextCursor] is null when no later row exists. Pass it as exclusive `after` to fetch the next page.
 */
data class Page<T, C>(
    val items: List<T>,
    val nextCursor: C?,
)

/**
 * Builds a page from a fetch of up to [limit] + 1 rows.
 *
 * The extra row is the lookahead that decides [Page.nextCursor].
 */
fun <T, C> pageFromLookahead(
    rows: List<T>,
    limit: Int,
    cursorOf: (T) -> C,
): Page<T, C> {
    require(limit > 0) { "limit must be greater than 0" }
    val hasMore = rows.size > limit
    val items = if (hasMore) rows.take(limit) else rows
    val next = if (hasMore) cursorOf(items.last()) else null
    return Page(items = items, nextCursor = next)
}
