package io.eventmint.core.util

data class StringWithProps(
    val s: String,
    val props: Sequence<Pair<String, *>>,
) {
    override fun toString(): String =
        props.joinToString(prefix = "$s|", separator = "|", postfix = "|") { (name, value) ->
            "$name:$value"
        }
}
