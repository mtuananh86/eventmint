plugins {
    kotlin("jvm")
    `java-library`
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    api(project(":eventmint-es"))
    api(project(":eventmint-eventlog-postgres"))

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testImplementation(testFixtures(project(":eventmint-eventlog-postgres")))
}

tasks.test {
    useJUnitPlatform()
    systemProperty("eventmint.test.database", "eventmint_es_testing")
}
