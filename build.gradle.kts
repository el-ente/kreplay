plugins {
    application
    alias(libs.plugins.spotless)
}

group = "io.kreplay"
version = "0.1.0-SNAPSHOT"

allprojects {
    repositories { mavenCentral() }
}

java {
    toolchain { languageVersion = JavaLanguageVersion.of(21) }
}

dependencies {
    implementation(libs.kafka.clients)
    implementation(libs.picocli)
    implementation(libs.slf4j.api)
    implementation(libs.hdrhistogram)
    runtimeOnly(libs.logback.classic)
}

application {
    mainClass = "io.kreplay.Main"
    // Low-pause GC keeps JVM pauses out of the replay timeline.
    applicationDefaultJvmArgs = listOf("-XX:+UseZGC", "-XX:+ZGenerational")
}

testing {
    suites {
        val test by getting(JvmTestSuite::class) {
            useJUnitJupiter(libs.versions.junit)
            dependencies {
                implementation(libs.assertj)
                implementation("org.junit.jupiter:junit-jupiter-params")
            }
        }
        register<JvmTestSuite>("integrationTest") {
            useJUnitJupiter(libs.versions.junit)
            dependencies {
                implementation(project())
                implementation(libs.kafka.clients)
                implementation(libs.picocli)
                implementation(libs.assertj)
                implementation(libs.testcontainers.kafka)
                implementation(libs.testcontainers.junit)
                runtimeOnly(libs.logback.classic)
            }
            targets.all {
                testTask.configure { shouldRunAfter(test) }
            }
        }
    }
}

tasks.named("check") { dependsOn(testing.suites.named("integrationTest")) }

tasks.withType<Test>().configureEach {
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("-Xlint:all,-try", "-Werror"))
}

spotless {
    java {
        target("src/**/*.java", "bench/src/**/*.java")
        googleJavaFormat(libs.versions.googleJavaFormat.get())
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
    kotlinGradle {
        target("*.gradle.kts", "bench/*.gradle.kts")
        trimTrailingWhitespace()
        endWithNewline()
    }
}
