plugins {
    kotlin("jvm")
    `java-library`
    `java-test-fixtures`
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    api(project(":eventmint-core"))

    api("org.postgresql:postgresql:42.7.5")

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.4")
    testImplementation("org.testcontainers:postgresql:1.21.3")
    testImplementation("com.zaxxer:HikariCP:7.0.2")

    testFixturesApi(project(":eventmint-core"))
    testFixturesApi("org.postgresql:postgresql:42.7.5")
    testFixturesApi("org.testcontainers:postgresql:1.21.3")
    testFixturesApi("com.zaxxer:HikariCP:7.0.2")
}

tasks.test {
    useJUnitPlatform()
    systemProperty("eventmint.test.database", "eventmint_eventlog_testing")
}
