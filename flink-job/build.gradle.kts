plugins {
    kotlin("jvm") version "1.9.25"
    id("com.github.johnrengelman.shadow") version "8.1.1"
}

group = "com.zzusp"
version = "0.0.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(17)
    }
}

configurations {
    compileOnly {
        extendsFrom(configurations.annotationProcessor.get())
    }
}

repositories {
    mavenLocal()
    maven { url = uri("https://maven.aliyun.com/repository/public/") }
    mavenCentral()
}

dependencies {
    ext {
        set("flink-java", "1.20.2")
        set("postgres-cdc", "3.4.0")
        set("postgresql", "42.7.4")
        set("opensearch", "2.19.3")
        set("commons-lang3", "3.17.0")
        set("fastjson2", "2.0.44")
        set("r2dbc-postgresql", "1.0.7.RELEASE")
        set("r2dbc-pool", "1.0.2.RELEASE")
    }

    implementation("org.postgresql:postgresql:${ext.get("postgresql")}")

    implementation("org.apache.commons:commons-lang3:${ext.get("commons-lang3")}")
    implementation("com.alibaba.fastjson2:fastjson2:${ext.get("fastjson2")}")
    // flink-java
    implementation("org.apache.flink:flink-java:${ext.get("flink-java")}")
    implementation("org.apache.flink:flink-streaming-java:${ext.get("flink-java")}")
    implementation("org.apache.flink:flink-runtime:${ext.get("flink-java")}")
    implementation("org.apache.flink:flink-connector-base:${ext.get("flink-java")}")
    implementation("org.apache.flink:flink-table-api-java-bridge:${ext.get("flink-java")}")
    // flink-json
    implementation("org.apache.flink:flink-json:${ext.get("flink-java")}")
    // flink-sql-connector-postgres-cdc
    implementation("org.apache.flink:flink-sql-connector-postgres-cdc:${ext.get("postgres-cdc")}")
    // flink-connector-opensearch-base
    implementation("org.apache.flink:flink-connector-opensearch-base:2.0.0-1.19") {
        exclude("org.opensearch:opensearch")
        exclude("org.opensearch.client:opensearch-rest-high-level-client")
    }
    implementation("org.opensearch:opensearch:${ext.get("opensearch")}")
    implementation("org.opensearch.client:opensearch-rest-high-level-client:${ext.get("opensearch")}")
    // r2dbc-postgresql
    implementation("org.postgresql:r2dbc-postgresql:${ext.get("r2dbc-postgresql")}")
    implementation("io.r2dbc:r2dbc-pool:${ext.get("r2dbc-pool")}")

}

kotlin {
    compilerOptions {
        freeCompilerArgs.addAll("-Xjsr305=strict")
    }
}

tasks.withType<JavaCompile> {
    options.encoding = "UTF-8"
}
tasks.withType<JavaExec> {
    systemProperty("file.encoding", "utf-8")
}
tasks.withType<Test> {
    useJUnitPlatform()
}

// 配置 shadow jar
tasks.withType<com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar> {
    mergeServiceFiles()
    archiveClassifier.set("")
    isZip64 = true
    // 如果你有主类，取消注释并修改下面这行
    manifest {
        attributes["Main-Class"] = "com.zzusp.flink.PgCdcJob"
    }

}
