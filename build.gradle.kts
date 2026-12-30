plugins {
    application
    alias(libs.plugins.spotless)
}

group = "io.kreplay"
version = (findProperty("releaseVersion") as String?) ?: "0.1.0-SNAPSHOT"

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
    // Needed by SASL/OAUTHBEARER (OIDC and unsecured tokens); kafka-clients leaves them out.
    runtimeOnly(libs.jackson.databind)
    runtimeOnly(libs.jose4j)
}

application {
    mainClass = "io.kreplay.Main"
    // Low-pause GC keeps JVM pauses out of the replay timeline.
    applicationDefaultJvmArgs = listOf("-XX:+UseZGC", "-XX:+ZGenerational")
}

tasks.jar {
    manifest {
        attributes(
            "Implementation-Title" to "kreplay",
            "Implementation-Version" to project.version,
        )
    }
}

// Let users add JARs (vendor SASL login modules, custom serdes) without rebuilding: everything in
// the distribution's ext/ directory and anything in KREPLAY_CLASSPATH joins the classpath.
tasks.named<CreateStartScripts>("startScripts") {
    doLast {
        unixScript.writeText(
            unixScript.readText().replaceFirst(
                Regex("(?m)^CLASSPATH=(.*)$"),
                "CLASSPATH=$1:\\\$APP_HOME/ext/*\\\${KREPLAY_CLASSPATH:+:\\\$KREPLAY_CLASSPATH}",
            ),
        )
        windowsScript.writeText(
            windowsScript.readText().replaceFirst(
                Regex("(?m)^set CLASSPATH=(.*)$"),
                "set CLASSPATH=$1;%APP_HOME%\\\\ext\\\\*;%KREPLAY_CLASSPATH%",
            ),
        )
    }
}

// Ship the agent skill and its installer with the distribution.
distributions {
    main {
        contents {
            from("skill") { into("skill") }
            from("install.sh") { filePermissions { unix("rwxr-xr-x") } }
        }
    }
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
            dependencies {
                implementation("org.junit.jupiter:junit-jupiter-params")
            }
            targets.all {
                testTask.configure {
                    shouldRunAfter(test)
                    // Read through ${env:...} by the security integration test.
                    environment("KREPLAY_IT_SCRAM_PASSWORD", "alice-secret")
                }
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
