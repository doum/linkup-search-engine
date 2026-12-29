dependencies {
    implementation(project(":index-schema"))
    implementation(libs.lucene.queries)
    implementation(libs.lucene.queryparser)
    "integrationTestImplementation"(project(":indexer"))
}

tasks.register<JavaExec>("evaluateRanking") {
    group = "verification"
    description = "Compares the current ranking with plain BM25 by nDCG@10."
    classpath = sourceSets["integrationTest"].runtimeClasspath
    mainClass = "newssearch.search.RankingEvaluation"
    javaLauncher = javaToolchains.launcherFor(java.toolchain)
}
