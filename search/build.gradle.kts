dependencies {
    implementation(project(":index-schema"))
    implementation(libs.lucene.queries)
    implementation(libs.lucene.queryparser)
    "integrationTestImplementation"(project(":indexer"))
}
