plugins {
    java
    id("com.diffplug.spotless")
}

repositories {
    mavenCentral()
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

dependencies {
    testImplementation(platform("org.junit:junit-bom:5.13.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed", "skipped") // prints each test
        setExceptionFormat("full") // and why it failed, such as the harness seed
    }
}

// `./gradlew build` fails on unformatted code; `./gradlew spotlessApply` fixes it.
spotless {
    java {
        removeUnusedImports()
        palantirJavaFormat("2.103.0")
    }
}
