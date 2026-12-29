plugins {
    kotlin("jvm")
    `java-library`
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    api(project(":eventmint-cqrs"))
    api(project(":eventmint-eventlog-postgres"))

    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.10.2")
    testImplementation(testFixtures(project(":eventmint-eventlog-postgres")))
}

tasks.test {
    useJUnitPlatform()
    systemProperty("eventmint.test.database", "eventmint_cqrs_testing")
}
