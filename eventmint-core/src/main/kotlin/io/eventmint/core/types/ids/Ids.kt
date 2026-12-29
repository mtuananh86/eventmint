package io.eventmint.core.types.ids

object Ids {
    fun normalize(raw: String): String =
        raw.trim().also { require(it.isNotEmpty()) { "Id must not be blank" } }
}
