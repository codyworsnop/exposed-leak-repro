plugins {
    kotlin("jvm") version "2.3.20"
}

group = "com.figure.r2dbc"
version = "0.0.1"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.jetbrains.exposed:exposed-core:1.3.0")
    implementation("org.jetbrains.exposed:exposed-r2dbc:1.3.0")
    implementation("io.r2dbc:r2dbc-pool:1.0.2.RELEASE")
    implementation("org.postgresql:r2dbc-postgresql:1.0.7.RELEASE")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor:1.11.0")
    implementation("ch.qos.logback:logback-classic:1.5.6")
    testImplementation("io.kotest:kotest-runner-junit5:5.9.1")
    testImplementation("io.kotest:kotest-assertions-core:5.9.1")
    testImplementation("org.testcontainers:postgresql:1.21.3")
}

tasks.test {
    useJUnitPlatform()
    forkEvery = 1
    systemProperty("kotest.framework.parallelism", "1")
    systemProperty("kotest.framework.timeout", "300000")

    val orbstackSocket = System.getProperty("user.home") + "/.orbstack/run/docker.sock"
    if (file(orbstackSocket).exists()) {
        environment("DOCKER_HOST", "unix://$orbstackSocket")
        environment("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "/var/run/docker.sock")
    }
    systemProperty("api.version", "1.41")

    testLogging {
        events("passed", "failed", "skipped")
        showStandardStreams = true
    }
}

kotlin {
    jvmToolchain(21)
}
