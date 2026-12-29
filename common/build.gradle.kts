plugins { `java-test-fixtures` }

dependencies {
    api(project(":proto"))
    api(libs.kafka.clients)
    api(libs.javalin)
    api(libs.jackson.databind)
    api(libs.micrometer.prometheus)
    implementation(libs.aws.s3) {
        // Only the small JDK-based HTTP client is used.
        exclude(group = "software.amazon.awssdk", module = "netty-nio-client")
        exclude(group = "software.amazon.awssdk", module = "apache-client")
        exclude(group = "software.amazon.awssdk", module = "apache5-client")
    }
    implementation(libs.aws.http)
    runtimeOnly(libs.logback)

    testFixturesImplementation(platform(libs.junit.bom))
    testFixturesImplementation(libs.junit.jupiter)
    testFixturesImplementation(libs.assertj.core)
    "integrationTestImplementation"(testFixtures(project(":common")))
}
