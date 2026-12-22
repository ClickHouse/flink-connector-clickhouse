plugins {
    `maven-publish`
    java
    signing
    id("com.gradleup.nmcp.aggregation") version "1.6.2"
    id("com.gradleup.shadow") version "9.6.1"
}

val versionFile by extra("version.txt")
val sinkVersion by extra(getProjectVersion())
val flinkVersion by extra("1.18.0")
// Overridable so CI (nightly-java-client.yml) can swap in a locally built client:
//   ./gradlew test -Pclickhouse_client_v2_version=X.Y.Z-SNAPSHOT
val clickhouseVersion by extra(providers.gradleProperty("clickhouse_client_v2_version").getOrElse("0.11.1"))
val junitVersion by extra("5.8.2")
val lz4Version by extra("1.12.0")

fun isVersionFileExists(): Boolean = file(versionFile).exists()

fun getVersionFromFile(): String = file(versionFile).readText().trim()

fun getProjectVersion(): String {
    if (!isVersionFileExists())
        throw IllegalStateException("Cannot find %s".format(versionFile))
    return getVersionFromFile()
}

allprojects {
    group = "org.apache.flink"
    version = sinkVersion

    repositories {
        mavenCentral()
    }
}

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "maven-publish")
    apply(plugin = "jacoco")

    configurations.all {
        resolutionStrategy.dependencySubstitution {
            // org.lz4 ended at 1.8.0 (1.8.1 only relocates to the at.yawk.lz4 fork, where the CVE fixes live).
            substitute(module("org.lz4:lz4-java")).using(module("at.yawk.lz4:lz4-java:$lz4Version"))
        }
    }

    java {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(11))
        }
    }

    dependencies {
        // Use JUnit Jupiter for testing.
//        testImplementation(libs.junit.jupiter)
        testImplementation("org.junit.jupiter:junit-jupiter:$junitVersion")
        testImplementation("org.junit.jupiter:junit-jupiter-engine:$junitVersion")
    }

    tasks.test {
        useJUnitPlatform()

        include("**/*Test.class", "**/*Tests.class", "**/*Spec.class")
        testLogging {
            events("passed", "failed", "skipped")
            //showStandardStreams = true - , "standardOut", "standardError"
            // CI uploads no test reports, so the log is all there is: print each cause's message
            // (for a ServerException, the server's "Code: NN. DB::Exception ... (queryId= ...)").
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
    }

    // Coverage for Codecov: <module>:jacocoTestReport -> build/reports/jacoco/test/jacocoTestReport.xml
    configure<JacocoPluginExtension> {
        toolVersion = "0.8.15"
    }

    // Calcite 1.29 (Flink 1.17) asserts on JaCoCo's synthetic $jacocoInit in its metadata handlers, so only our own classes get probes.
    tasks.withType<Test>().configureEach {
        extensions.configure<JacocoTaskExtension> {
            includes = listOf("org.apache.flink.connector.clickhouse.*", "com.clickhouse.config.*", "com.clickhouse.utils.*")
        }
    }

    tasks.withType<JacocoReport>().configureEach {
        reports.xml.required.set(true)
    }

    tasks.compileJava {
        options.encoding = "UTF-8"
    }

    tasks.compileTestJava {
        options.encoding = "UTF-8"
    }

    tasks.withType<ScalaCompile> {
        scalaCompileOptions.apply {
            encoding = "UTF-8"
            isDeprecation = true
            additionalParameters = listOf("-feature", "-unchecked")
        }
    }


    tasks.register<JavaExec>("runScalaTests") {
        group = "verification"
        mainClass.set("org.scalatest.tools.Runner")
        classpath = sourceSets["test"].runtimeClasspath
        args = listOf(
            "-R", "build/classes/scala/test",
            "-oD", // show durations
            "-s", "org.apache.flink.connector.clickhouse.test.scala.ClickHouseSinkTests"
        )
    }
}

// One Central Portal deployment for both published modules: ./gradlew publishAggregationToCentralPortal
nmcpAggregation {
    centralPortal {
        username = System.getenv("NMCP_USERNAME")
        password = System.getenv("NMCP_PASSWORD")
        publishingType = "USER_MANAGED"
    }
}

dependencies {
    nmcpAggregation(project(":flink-connector-clickhouse-1.17"))
    nmcpAggregation(project(":flink-connector-clickhouse-2.0.0"))
    nmcpAggregation(project(":flink-connector-clickhouse-token"))
}
