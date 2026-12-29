package io.eventmint.core.event

object EventTypeResolver {
    fun typeOf(clazz: Class<*>): String {
        val annotation = clazz.getAnnotation(EventType::class.java)
            ?: error("Missing @EventType on ${clazz.name}")
        return annotation.value
    }

    fun typeOf(event: Any): String = typeOf(event::class.java)
}
