package io.eventmint.core.util

import io.eventmint.core.util.StringWithProps

/**
 * Helper version for when you have some pre-structured data to share with
 * hand-picked context.
 *
 * @see withProps
 */
fun String.withProps(
    iter: Iterable<Pair<String, *>> = emptyList(),
): StringWithProps = withProps(iter.asSequence())

/**
 * Helper version for when you have some pre-structured data to share with
 * hand-picked context.
 *
 * @see withProps
 */
fun String.withProps(
    vararg attrs: Pair<String, *>,
    iter: Iterable<Pair<String, *>> = emptyList(),
): StringWithProps = withProps(sequenceOf(attrs.asIterable(), iter).flatten())

/**
 * Combines a string and attributes to make a semi-structured representation.
 */
fun String.withProps(attrs: Sequence<Pair<String, *>>): StringWithProps =
    StringWithProps(this, attrs)
