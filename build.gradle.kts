plugins {
    base
    alias(libs.plugins.protobuf) apply false
}

val catalog = libs
val services = listOf("manager", "crawler", "indexer", "search")

subprojects {
    apply(plugin = "java-library")

    extensions.configure<JavaPluginExtension> {
        toolchain.languageVersion = JavaLanguageVersion.of(25)
    }

    // Contract tests: real implementations against real files, brokers and indexes.
    val sourceSets = extensions.getByType<SourceSetContainer>()
    val integration = sourceSets.create("integrationTest") {
        compileClasspath += sourceSets["main"].output
        runtimeClasspath += sourceSets["main"].output
    }
    configurations["integrationTestImplementation"].extendsFrom(configurations["testImplementation"])
    configurations["integrationTestRuntimeOnly"].extendsFrom(configurations["testRuntimeOnly"])

    dependencies {
        "testImplementation"(platform(catalog.junit.bom))
        "testImplementation"(catalog.junit.jupiter)
        "testImplementation"(catalog.mockito.core)
        "testImplementation"(catalog.assertj.core)
        "testRuntimeOnly"(catalog.junit.launcher)
    }

    // Mockito must be loaded as an agent; recent JDKs warn about attaching it at run time.
    val mockitoAgent = configurations.create("mockitoAgent") { isTransitive = false }
    dependencies { mockitoAgent(catalog.mockito.core) }

    tasks.register<Test>("integrationTest") {
        group = "verification"
        description = "Runs contract tests against real implementations."
        testClassesDirs = integration.output.classesDirs
        classpath = integration.runtimeClasspath
    }
    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        val agent = mockitoAgent.elements.map { files -> files.map { "-javaagent:$it" } }
        jvmArgumentProviders.add(CommandLineArgumentProvider { agent.get() })
        testLogging { events("failed", "skipped") }
    }
    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        if (project.name != "proto") options.compilerArgs.addAll(listOf("-Xlint:all,-processing,-serial,-classfile", "-Werror"))
    }

    if (name in services) {
        apply(plugin = "application")
        apply(plugin = "java-test-fixtures")
        extensions.configure<JavaApplication> {
            mainClass = "newssearch.${project.name}.Main"
        }
        dependencies {
            "implementation"(project(":common"))
            "testFixturesImplementation"(project(":common"))
            "testImplementation"(testFixtures(project(":common")))
        }
    }
}

// ---------- bundled binaries ----------

val installKafka = tasks.register<InstallBinary>("installKafka") {
    url = "https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz"
    sha256 = "5d46df16e8dbd228fed83c3e6fc4306916cf3d9156184a7fc2462e9ad9711a7d"
    folder = "kafka_2.13-4.4.0"
}
val installPrometheus = tasks.register<InstallBinary>("installPrometheus") {
    url = "https://github.com/prometheus/prometheus/releases/download/v3.17.0/prometheus-3.17.0.windows-amd64.zip"
    sha256 = "855e5b8faef5b332da9ee49dd18cb14eaa8e215cdccf0a7e54c3f24cec39f3d9"
    folder = "prometheus-3.17.0.windows-amd64"
}
val installGrafana = tasks.register<InstallBinary>("installGrafana") {
    url = "https://dl.grafana.com/grafana/release/13.4.1/grafana_13.4.1_50820429376_windows_amd64.tar.gz"
    sha256 = "01e7d5df278d1da4d50d26c22dc32d384723cdde177685500e3e2d8fe56a5dbc"
    folder = "grafana-13.4.1"
}
tasks.withType<InstallBinary>().configureEach { rootDir = layout.projectDirectory.asFile }

tasks.register("setup") {
    group = "application"
    description = "Verifies and unpacks Kafka, Prometheus and Grafana."
    dependsOn(installKafka, installPrometheus, installGrafana)
}
