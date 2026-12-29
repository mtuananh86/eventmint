plugins {
    kotlin("jvm")
    `java-library`
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    api(project(":eventmint-core"))
    testImplementation(kotlin("test"))
}

tasks.test {
    useJUnitPlatform()
}
