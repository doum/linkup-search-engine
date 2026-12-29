dependencies { implementation(project(":common")) }

// Every component runs in the background, so tasks return once it is ready.
fun JavaExec.launcher(vararg arguments: String) {
    group = "stack"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass = "newssearch.launcher.Main"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
    workingDir = rootDir
    args(*arguments)
}

val crawlers = providers.gradleProperty("crawlers").getOrElse("1")

// Component name -> what has to be installed before it can start.
val components = mapOf(
    "kafka" to ":installKafka",
    "prometheus" to ":installPrometheus",
    "grafana" to ":installGrafana",
    "manager" to ":manager:installDist",
    "crawler" to ":crawler:installDist",
    "indexer" to ":indexer:installDist",
    "search" to ":search:installDist",
)

val down = tasks.register<JavaExec>("down") {
    description = "Stops everything."
    launcher("stop", "all")
}
tasks.register<JavaExec>("up") {
    description = "Starts everything that isn't running. -Pcrawlers=N for more crawlers."
    launcher("start", "all", crawlers)
    dependsOn(components.values)
    mustRunAfter(down)
}
tasks.register<JavaExec>("status") {
    description = "Shows what is running and healthy."
    launcher("status")
    mustRunAfter(down)
}

components.forEach { (component, installation) ->
    val title = component.replaceFirstChar { it.uppercase() }
    val stop = tasks.register<JavaExec>("stop$title") {
        description = if (component == "crawler") "Stops all crawlers." else "Stops $title."
        launcher("stop", component)
    }
    tasks.register<JavaExec>("start$title") {
        description = "Starts $title" + if (component == "crawler") ". -Pcrawlers=N for several." else "."
        launcher("start", component, crawlers)
        dependsOn(installation)
        // Makes "gradlew stopSearch startSearch" a restart, and lets services find Kafka.
        mustRunAfter(stop, down)
        if (component != "kafka") mustRunAfter("startKafka")
    }
}
