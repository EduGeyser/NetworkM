/*
 * Copyright 2023 CloudburstMC
 *
 * CloudburstMC licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

plugins {
    base
    `jacoco-report-aggregation`
    alias(libs.plugins.nmcp.aggregation)
    `maven-publish`
}

allprojects {
    repositories {
        mavenCentral()
        // Local webrtc-java builds under test; last and filtered, so a stale local artifact never shadows Central.
        mavenLocal {
            content {
                includeGroupAndSubgroups("io.github.sendablemetatype")
                includeGroup("io.github.xandev641.libdatachannel")
            }
        }
    }
}

val networkVersion = System.getenv("NETWORK_PUBLISH_VERSION")?.trim()?.takeIf { it.isNotEmpty() }
        ?: rootProject.property("version") as String
val networkGroup = providers.gradleProperty("networkGroup").getOrElse("io.github.sendablemetatype.netty")
val jacocoVersion = libs.versions.jacoco.get()
val newestJavaVersion = providers.gradleProperty("newestJavaVersion").map(String::toInt).get()
// The oldest Java the artifacts run on, set by hand; CI tests on it next to the newest
val minimumJavaVersion = 25
val testJavaVersion = providers.gradleProperty("testJavaVersion").map(String::toInt).orElse(newestJavaVersion)
val networkRepository = providers.gradleProperty("networkRepository")
        .orElse(providers.environmentVariable("GITHUB_REPOSITORY"))
val networkRepositoryUrl = networkRepository.map { "https://github.com/$it" }

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "com.gradleup.nmcp")
    apply(plugin = "maven-publish")
    apply(plugin = "signing")
    apply(plugin = "jacoco")

    group = networkGroup
    version = networkVersion

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(newestJavaVersion))
        }
        withJavadocJar()
        withSourcesJar()
    }

    val javaToolchains = extensions.getByType<JavaToolchainService>()

    configure<JacocoPluginExtension> {
        toolVersion = jacocoVersion
    }

    configure<PublishingExtension> {
        publications {
            create<MavenPublication>("maven") {
                artifactId = "netty-${project.name}"

                from(components["java"])

                pom {
                    description.set(providers.provider { project.description })
                    name.set(project.name)
                    url.set(networkRepositoryUrl)
                    inceptionYear.set("2018")
                    licenses {
                        license {
                            name.set("The Apache License, Version 2.0")
                            url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                        }
                    }
                    developers {
                        developer {
                            name.set("CloudburstMC Team")
                            organization.set("CloudburstMC")
                            organizationUrl.set("https://github.com/CloudburstMC")
                        }
                        developer {
                            name.set("Kas-tle")
                            organization.set("Kas-tle")
                            organizationUrl.set("https://github.com/Kas-tle")
                        }
                    }
                    scm {
                        connection.set(networkRepositoryUrl.map { "scm:git:$it.git" })
                        developerConnection.set(networkRepository.map { "scm:git:ssh://git@github.com/$it.git" })
                        url.set(networkRepositoryUrl)
                    }
                    ciManagement {
                        system.set("GitHub Actions")
                        url.set(networkRepositoryUrl.map { "$it/actions" })
                    }
                    issueManagement {
                        system.set("GitHub Issues")
                        url.set(networkRepositoryUrl.map { "$it/issues" })
                    }
                }
            }
        }
    }

    configure<SigningExtension> {
        if (System.getenv("PGP_SECRET") != null && System.getenv("PGP_PASSPHRASE") != null) {
            useInMemoryPgpKeys(System.getenv("PGP_SECRET"), System.getenv("PGP_PASSPHRASE"))
            sign(project.extensions.getByType(PublishingExtension::class).publications["maven"])
        }
    }

    tasks {
        named<Jar>("sourcesJar") {
            // Package renames can leave empty directories in local checkouts.
            includeEmptyDirs = false
        }
        withType<JavaCompile>().configureEach {
            options.encoding = "UTF-8"
            options.release.set(minimumJavaVersion)
            options.compilerArgs.add("-Xlint:deprecation,removal")
        }
        withType<Javadoc>().configureEach {
            (options as StandardJavadocDocletOptions).apply {
                encoding = "UTF-8"
                addStringOption("-release", minimumJavaVersion.toString())
            }
        }
        withType<JavaExec>().configureEach {
            javaLauncher.set(javaToolchains.launcherFor {
                languageVersion.set(JavaLanguageVersion.of(newestJavaVersion))
            })
        }
        withType<Test>().configureEach {
            javaLauncher.set(javaToolchains.launcherFor {
                languageVersion.set(testJavaVersion.map(JavaLanguageVersion::of))
            })
            minHeapSize = "512m"
            maxHeapSize = "1024m"
            jvmArgs = listOf("-XX:MaxMetaspaceSize=512m")
            // Track every buffer, so a leak logs where the buffer was allocated and last touched
            systemProperty("io.netty.leakDetection.level", "paranoid")
            useJUnitPlatform()
        }
        // The report covers this task alone, so it never pulls another test task into a build.
        named<Test>("test") {
            finalizedBy(named("jacocoTestReport"))
        }
    }
}

val nmcpTaskLibraries = listOf(
    libs.nmcp.task.okhttp,
    libs.nmcp.task.okio,
    libs.nmcp.task.xmlutil.core,
    libs.nmcp.task.xmlutil.serialization,
    libs.nmcp.task.kotlin.stdlib,
    libs.nmcp.task.annotations,
)

// Keep publisher upgrades out of the transport artifacts and Gradle's own classpath.
allprojects {
    configurations.named("nmcpTasks") {
        nmcpTaskLibraries.forEach {
            dependencyConstraints.add(project.dependencies.constraints.create(it.get()))
        }
    }
}

val publishedModules = listOf(":transport-common", ":transport-raknet", ":transport-nethernet", ":nethernet-nxs")

dependencies {
    publishedModules.forEach {
        nmcpAggregation(project(it))
        jacocoAggregation(project(it))
    }
}

jacoco {
    toolVersion = jacocoVersion
}

// Coverage of every module's `test` task in one report; it depends on those tasks only.
reporting {
    reports {
        register<JacocoCoverageReport>("testCodeCoverageReport") {
            testSuiteName.set("test")
        }
    }
}

tasks.check {
    dependsOn(tasks.named("testCodeCoverageReport"))
}

nmcpAggregation {
    centralPortal {
        username.set(System.getenv("MAVEN_CENTRAL_USERNAME"))
        password.set(System.getenv("MAVEN_CENTRAL_PASSWORD"))

        publishingType.set("AUTOMATIC")
    }
}
