plugins {
    kotlin("jvm") version "2.2.21" apply false
    jacoco
}

// Every module shares the version declared in gradle.properties.
val eventmintVersion = providers.gradleProperty("version").get()

allprojects {
    group = "io.eventmint"
    version = eventmintVersion

    repositories {
        mavenCentral()
    }
}

subprojects {
    afterEvaluate {
        check(version.toString() == eventmintVersion) {
            "$path must use the shared version $eventmintVersion from gradle.properties, but uses $version"
        }
    }

    pluginManager.withPlugin("org.jetbrains.kotlin.jvm") {
        apply(plugin = "jacoco")
        apply(plugin = "maven-publish")

        extensions.configure<JavaPluginExtension> {
            withSourcesJar()
        }

        extensions.configure<PublishingExtension> {
            publications {
                create<MavenPublication>("maven") {
                    from(components["java"])
                    // Test fixtures are only for EventMint's own tests.
                    val java = components["java"] as AdhocComponentWithVariants
                    pluginManager.withPlugin("java-test-fixtures") {
                        java.withVariantsFromConfiguration(configurations["testFixturesApiElements"]) { skip() }
                        java.withVariantsFromConfiguration(configurations["testFixturesRuntimeElements"]) { skip() }
                    }
                }
            }
            repositories {
                maven {
                    name = "release"
                    url = uri(providers.gradleProperty("releaseRepo").getOrElse(rootProject.file("build/repo").path))
                }
            }
        }

        tasks.withType<Test>().configureEach {
            extensions.configure<JacocoTaskExtension> {
                isIncludeNoLocationClasses = true
                excludes = listOf("jdk.internal.*")
            }
            finalizedBy(tasks.named("jacocoTestReport"))
        }

        tasks.named<JacocoReport>("jacocoTestReport") {
            dependsOn(tasks.named("test"))
            reports {
                xml.required.set(true)
                html.required.set(true)
            }
        }
    }
}
