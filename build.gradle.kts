plugins {
    application
    alias(libs.plugins.spotless)
    alias(libs.plugins.shadow)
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
            unixScript.readText()
                .replaceFirst(
                    Regex("(?m)^CLASSPATH=(.*)$"),
                    "CLASSPATH=$1:\\\$APP_HOME/ext/*\\\${KREPLAY_CLASSPATH:+:\\\$KREPLAY_CLASSPATH}",
                )
                // The platform archives bundle a Java runtime in runtime/; prefer it to any other Java.
                .replaceFirst(
                    Regex("(?m)^# Determine the Java command to use to start the JVM\\.$"),
                    "if [ -x \"\\\$APP_HOME/runtime/bin/java\" ]; then JAVA_HOME=\\\$APP_HOME/runtime; fi\n\n$0",
                ),
        )
        // Windows is not supported by the launcher; the all-in-one JAR runs there with Java 21.
        windowsScript.delete()
    }
}

// Single JAR with every dependency, for machines that already have Java 21.
tasks.shadowJar {
    archiveFileName = "kreplay-${project.version}-all.jar"
    archiveClassifier = ""
    mergeServiceFiles()
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "module-info.class")
    manifest { attributes("Main-Class" to application.mainClass.get()) }
}

// A trimmed Java runtime for the platform the build runs on, made with jlink. The platform
// archives bundle it, so they need no Java installed. Cross-platform runtimes are built on
// runners of each platform (see .github/workflows/release.yml).
val runtimeModules =
    listOf(
        "java.base", "java.desktop", "java.logging", "java.management", "java.naming",
        "java.net.http", "java.security.jgss", "java.security.sasl", "java.sql", "java.xml",
        "jdk.charsets", "jdk.crypto.cryptoki", "jdk.crypto.ec", "jdk.jfr", "jdk.management",
        "jdk.naming.dns", "jdk.security.auth", "jdk.security.jgss", "jdk.unsupported", "jdk.zipfs",
    )

val platform: String = run {
    val os = System.getProperty("os.name").lowercase()
    val osName =
        when {
            os.contains("linux") -> "linux"
            os.contains("mac") -> "macos"
            else -> os.replace(Regex("[^a-z0-9]"), "")
        }
    val arch =
        when (val a = System.getProperty("os.arch")) {
            "amd64", "x86_64" -> "x64"
            "aarch64", "arm64" -> "aarch64"
            else -> a
        }
    "$osName-$arch"
}

val jlinkRuntime by tasks.registering(Exec::class) {
    description = "Builds a trimmed Java runtime for this platform with jlink."
    val launcher = javaToolchains.launcherFor { languageVersion = JavaLanguageVersion.of(21) }
    val output = layout.buildDirectory.dir("jlink/runtime")
    inputs.property("modules", runtimeModules)
    outputs.dir(output)
    doFirst { delete(output) }
    executable =
        launcher.get().metadata.installationPath.file("bin/jlink").asFile.absolutePath
    args(
        "--add-modules", runtimeModules.joinToString(","),
        "--strip-debug", "--no-header-files", "--no-man-pages", "--compress", "zip-6",
        "--output", output.get().asFile.absolutePath,
    )
}

val platformDistTar by tasks.registering(Tar::class) {
    description = "Packages kreplay with its own Java runtime for this platform."
    group = "distribution"
    archiveFileName = "kreplay-${project.version}-$platform.tar.gz"
    destinationDirectory = layout.buildDirectory.dir("distributions")
    compression = Compression.GZIP
    val root = "kreplay-${project.version}-$platform"
    into(root) {
        with(distributions["main"].contents)
        into("runtime") { from(jlinkRuntime) }
    }
}

// The shadow plugin's own distributions duplicate the ones above.
listOf("shadowDistZip", "shadowDistTar", "startShadowScripts", "installShadowDist").forEach {
    tasks.named(it) { enabled = false }
}

// The agent skill and its installer, for people who use the all-in-one JAR.
val skillTar by tasks.registering(Tar::class) {
    description = "Packages the agent skill and its installer."
    group = "distribution"
    archiveFileName = "kreplay-${project.version}-skill.tar.gz"
    destinationDirectory = layout.buildDirectory.dir("distributions")
    compression = Compression.GZIP
    into("kreplay-${project.version}-skill") {
        from("skill") { into("skill") }
        from("install.sh") { filePermissions { unix("rwxr-xr-x") } }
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

// Unpacks the platform archive and runs the security integration tests against its launcher and
// bundled runtime, in separate processes, to check the archive as users receive it.
val unpackPlatformDist by tasks.registering(Sync::class) {
    from(platformDistTar.map { tarTree(it.archiveFile) })
    into(layout.buildDirectory.dir("platform-dist"))
}

val platformDistTest by tasks.registering(Test::class) {
    description = "Runs the security integration tests against the platform archive."
    group = "verification"
    val suite = testing.suites.named<JvmTestSuite>("integrationTest").get()
    testClassesDirs = suite.sources.output.classesDirs
    classpath = suite.sources.runtimeClasspath
    useJUnitPlatform()
    filter { includeTestsMatching("io.kreplay.SecurityModesIT") }
    dependsOn(unpackPlatformDist)
    val launcher =
        layout.buildDirectory.file(
            "platform-dist/kreplay-${project.version}-$platform/bin/kreplay"
        )
    doFirst { systemProperty("kreplay.binary", launcher.get().asFile.absolutePath) }
    environment("KREPLAY_IT_SCRAM_PASSWORD", "alice-secret")
    // The bundled runtime must work on its own: hide any Java the machine has.
    environment("JAVA_HOME", "")
}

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
