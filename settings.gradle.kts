rootProject.name = "linkup"

dependencyResolutionManagement {
    repositories { mavenCentral() }
}

include("proto", "common", "index-schema", "manager", "crawler", "indexer", "search", "launcher")
