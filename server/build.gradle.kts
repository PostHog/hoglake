import org.gradle.api.tasks.StopExecutionException
import java.lang.reflect.Modifier
import java.net.URLClassLoader

plugins {
    kotlin("jvm") version "2.5.0"
    application
    id("org.jlleitschuh.gradle.ktlint") version "15.0.1"
}

group = "com.posthog.hoglake"
version = "1.4.12"

// Pin the ktlint ENGINE separately from the Gradle plugin: plugin 15
// defaults to a newer ktlint whose style flags ~11k existing lines
// (chain wrapping, one-parameter-per-line). Moving the engine, and
// reformatting the tree, is its own change.
ktlint {
    version.set("1.0.1")
}

repositories {
    mavenCentral()
}

val ktorVersion = "3.6.3"
val jdbiVersion = "3.55.0"
// Current stable, looked up on Maven Central rather than recalled (the
// 11.8.2 this replaced was 16 months old). Anything before ~11.10 warns
// "PostgreSQL 18.6 is newer than this version of Flyway ... latest
// supported is 17" on every migration run, which is what forced the bump;
// going to the head of the line rather than the minimum that silences it
// is the dependency convention in AGENTS.md.
//
// The jump off 11.x is NOT drop-in: `.configuration(mapOf(...))` no
// longer accepts the postgresql namespace, so Database.flywayConfig sets
// the transactional lock through the typed configuration extension. See
// the comment there — losing that setting HANGS every migration rather
// than failing it.
val flywayVersion = "13.15.0"
// >= 1.21.1: older versions pin Docker API 1.32, which OrbStack's Docker 29 rejects.
val testcontainersVersion = "1.21.4"
val awsSdkVersion = "2.61.4"

dependencies {
    // Background loops (BackgroundLoops.kt): explicit pin of the
    // kotlinx-coroutines line ktor already carries transitively.
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")

    // HTTP server
    implementation("io.ktor:ktor-server-core:$ktorVersion")
    implementation("io.ktor:ktor-server-netty:$ktorVersion")
    implementation("io.ktor:ktor-server-content-negotiation:$ktorVersion")
    implementation("io.ktor:ktor-serialization-jackson:$ktorVersion")
    implementation("io.ktor:ktor-server-status-pages:$ktorVersion")
    implementation("io.ktor:ktor-server-call-logging:$ktorVersion")
    implementation("io.ktor:ktor-server-compression:$ktorVersion")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.23.1")
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.23.1")

    // Persistence
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.jdbi:jdbi3-core:$jdbiVersion")
    implementation("org.jdbi:jdbi3-kotlin:$jdbiVersion")
    implementation("org.jdbi:jdbi3-postgres:$jdbiVersion")
    implementation("org.flywaydb:flyway-core:$flywayVersion")
    implementation("org.flywaydb:flyway-database-postgresql:$flywayVersion")

    // Object store. Both S3 clients (ObjectStore, RemovalStore) leave the
    // credentials provider unset when HOGLAKE_S3_ACCESS_KEY/_SECRET_KEY are
    // blank, which is the in-cluster case: the SDK then walks
    // DefaultCredentialsProvider, whose third link is
    // WebIdentityTokenFileCredentialsProvider — IRSA.
    //
    // `sts` is a RUNTIME requirement of that link, not an optional extra, and
    // nothing in the code imports it. WebIdentityTokenFileCredentialsProvider's
    // constructor calls WebIdentityCredentialsUtils.factory(), which
    // reflectively loads
    // software.amazon.awssdk.services.sts.internal.StsWebIdentityCredentialsProviderFactory
    // (that string is a literal in the auth module's bytecode) to build the
    // StsClient that calls AssumeRoleWithWebIdentity. Without this artifact the
    // load fails, the SDK logs "To use web identity tokens, the 'sts' service
    // module must be on the class path", the constructor SWALLOWS the
    // IllegalStateException into a `loadException` field, and the failure only
    // reappears at resolveCredentials() — so the server simply has no
    // credentials in EKS while looking healthy. Observed in gigahog dev.
    // AwsCredentialsClasspathTest is the regression.
    //
    // Pinned to awsSdkVersion deliberately: the v2 SDK ships every module from
    // one release train (s3 and sts have identical version lists on Maven
    // Central) and the modules share internal APIs, so they move in lockstep.
    // No BOM is used anywhere in this build; the shared `val` is the pin.
    // No HTTP client module is implied: the factory builds a SYNCHRONOUS
    // StsClient, and the `services` parent pom already gives both s3 and sts a
    // runtime apache5-client, so this adds a jar, not a transport.
    implementation("software.amazon.awssdk:s3:$awsSdkVersion")
    runtimeOnly("software.amazon.awssdk:sts:$awsSdkVersion")

    // parquet-java is THE parquet library (decision 2026-09-05: Hardwood is
    // out entirely — field ids are a contract, and parquet-java reads AND
    // writes them): the hydrator's footer reads and the compaction rewrite
    // writer both live on it. hadoop-client-api is the shaded,
    // dependency-free jar; the wider Hadoop dependency tree must not leak
    // into the codebase.
    implementation("org.apache.parquet:parquet-hadoop:1.18.2")
    implementation("org.apache.hadoop:hadoop-client-api:3.5.0")
    runtimeOnly("org.apache.hadoop:hadoop-client-runtime:3.5.0")

    // Deletion vectors: hoglake DVs are Iceberg v3 puffin `deletion-vector-v1`
    // blobs — a portable 64-bit roaring bitmap of deleted row positions.
    // Compaction applies DVs at rewrite time (PuffinDeletionVector.kt), and
    // the Java RoaringBitmap serialize/deserialize format IS the portable
    // interoperable format the spec requires.
    implementation("org.roaringbitmap:RoaringBitmap:1.6.32")

    // Logging + observability
    implementation("ch.qos.logback:logback-classic:1.6.10")
    implementation("io.github.oshai:kotlin-logging-jvm:8.0.7")
    implementation("net.logstash.logback:logstash-logback-encoder:8.1")
    implementation("io.ktor:ktor-server-metrics-micrometer:$ktorVersion")
    implementation("io.micrometer:micrometer-registry-prometheus:1.18.1")

    // Tests
    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:6.1.3")
    testImplementation("org.junit.platform:junit-platform-launcher")
    testImplementation("org.assertj:assertj-core:3.27.7")
    testImplementation("org.testcontainers:testcontainers:$testcontainersVersion")
    testImplementation("org.testcontainers:postgresql:$testcontainersVersion")
    testImplementation("org.testcontainers:minio:$testcontainersVersion")
    testImplementation("org.testcontainers:junit-jupiter:$testcontainersVersion")
    testImplementation("io.ktor:ktor-server-test-host:$ktorVersion")
    testImplementation("io.ktor:ktor-client-content-negotiation:$ktorVersion")
    testImplementation("org.awaitility:awaitility:4.4.1")
    testImplementation("io.kotest:kotest-property:6.3.0")
    // OpenAPI 3.0 response validation (testing/OpenApiResponseAssertions.kt).
    testImplementation("com.networknt:json-schema-validator:3.0.9")
    // The spec is read with Jackson 2, as the server is; the validator brings only Jackson 3's YAML.
    testImplementation("com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.23.1")

    // Coverage-guided fuzzing (docs/fuzzing.md layer 4): jazzer-junit @FuzzTest
    // targets in src/test/kotlin/com/posthog/hoglake/fuzz. Inside the normal
    // :test run they replay the committed corpus deterministically
    // (regression mode); the `fuzz` task reruns the same targets under
    // libFuzzer with a time budget (see the fuzzing tasks below).
    testImplementation("com.code-intelligence:jazzer-junit:0.30.0")
}

kotlin {
    jvmToolchain(25)
}

application {
    mainClass.set("com.posthog.hoglake.MainKt")

    // HEAP SIZING, and it belongs HERE rather than in the Dockerfile or
    // the chart: these become DEFAULT_JVM_OPTS in the generated
    // `bin/hoglake-server` start script, which is what the image's
    // ENTRYPOINT runs, so every environment gets them — image, compose
    // stack, `just server run` — from one place, and `JAVA_OPTS` /
    // `HOGLAKE_SERVER_OPTS` still override at run time without a rebuild.
    // Nothing set any JVM flag anywhere before this (no ENV JAVA_OPTS, no
    // chart env, no applicationDefaultJvmArgs), which is the whole bug:
    // with no flag the JVM takes its container DEFAULT of 25%, so the
    // 4 GiB maintenance pod ran compaction — the one component whose job
    // is materializing row groups in memory — on ~1 GiB of heap, and
    // OOM'd every sweep (hoglake#118).
    //
    // 70% and not more, because a meaningful part of this process's
    // memory is NOT heap and MaxRAMPercentage does not know about any of
    // it: zstd-jni's compressor and decompressor contexts (compaction's
    // default output codec) are native allocations, the S3 client's
    // buffers are direct, parquet's own allocations sit beside the heap,
    // and then the fixed JVM overheads — metaspace and code cache for a
    // Kotlin/Ktor/JDBI server (~300 MiB), ~50 thread stacks, GC bookkeeping
    // proportional to heap. That lands around 700-900 MiB on the 4 GiB
    // pod; 70% leaves ~1.2 GiB for it, a comfortable margin on the
    // estimate. 75% is the usual container recommendation and is the
    // number to move to once the off-heap side is measured rather than
    // estimated; 100% is wrong for the reasons above and 25% is how we
    // got here.
    //
    // Deliberately NOT -XX:+HeapDumpOnOutOfMemoryError: compaction now
    // CATCHES an OutOfMemoryError at the group boundary and carries on
    // (CompactionService), and the dump hook fires on the throw, not on
    // an uncaught one — so a contained, counted skip would write a
    // multi-gigabyte dump into the pod's ephemeral disk every sweep.
    // kotlin-logging 8 prints "kotlin-logging: initializing... active
    // logger factory: ..." to STDOUT from a static initializer, before
    // logback configures anything. stdout is this service's log
    // transport — logback.xml sends both the pattern console stream and
    // the audit LogstashEncoder's JSON to ConsoleAppender — so the
    // banner lands in the middle of a stream a downstream consumer
    // parses, once per process start, as neither a pattern line nor a
    // JSON object. No test can see it; only the collector can.
    // --enable-native-access: zstd-jni (every compaction rewrite) and
    // snappy-java load native code through System.loadLibrary from the
    // unnamed module. JDK 25 warns once per process (JEP 472) and a later
    // release blocks the call; under --illegal-native-access=deny the
    // zstd initializer throws and the compactor cannot write. Granting
    // it here, where the image ENTRYPOINT and `just server run` already
    // pick their flags up, keeps that flip from landing in production.
    applicationDefaultJvmArgs =
        listOf(
            "-XX:MaxRAMPercentage=70.0",
            "-Dkotlin-logging.logStartupMessage=false",
            "--enable-native-access=ALL-UNNAMED",
        )
}

val isUnitOnly = project.hasProperty("unitOnly")
val isIntegrationOnly = project.hasProperty("integrationOnly")
if (isUnitOnly && isIntegrationOnly) {
    throw GradleException("Cannot combine -PunitOnly and -PintegrationOnly")
}

val testShardSpec: Pair<Int, Int>? =
    if (project.hasProperty("testShard")) {
        val raw = (project.findProperty("testShard") as String?).orEmpty()
        val match =
            Regex("""^([1-9][0-9]*)/([1-9][0-9]*)$""").matchEntire(raw)
                ?: throw GradleException(
                    "Invalid -PtestShard='$raw': expected '<index>/<total>' " +
                        "with 1 <= index <= total (e.g. -PtestShard=1/4)",
                )
        val index = match.groupValues[1].toInt()
        val total = match.groupValues[2].toInt()
        if (index > total) {
            throw GradleException("Invalid -PtestShard='$raw': shard index $index exceeds total shards $total")
        }
        index to total
    } else {
        null
    }

val testShardDryRunPath: String? =
    (project.findProperty("testShardDryRun") as String?)?.takeIf { it.isNotBlank() }

fun isJunitTestableAnnotation(
    annotation: Annotation,
    visited: MutableSet<Class<*>> = mutableSetOf(),
): Boolean {
    val type = annotation.annotationClass.java
    if (!visited.add(type)) return false
    if (type.name == "org.junit.platform.commons.annotation.Testable") return true
    return type.annotations.any { isJunitTestableAnnotation(it, visited) }
}

fun extractJunitTags(annotations: Array<Annotation>): Set<String> {
    val tags = linkedSetOf<String>()
    for (ann in annotations) {
        val type = ann.annotationClass.java
        when (type.name) {
            "org.junit.jupiter.api.Tag" -> {
                tags.add(type.getMethod("value").invoke(ann) as String)
            }
            "org.junit.jupiter.api.Tags" -> {
                @Suppress("UNCHECKED_CAST")
                val nested = type.getMethod("value").invoke(ann) as Array<Annotation>
                tags.addAll(extractJunitTags(nested))
            }
        }
    }
    return tags
}

fun countTestableMethodsAndTags(cls: Class<*>): Pair<Int, Set<String>> {
    var count = 0
    val methodTags = linkedSetOf<String>()
    var cur: Class<*>? = cls
    while (cur != null && cur != Any::class.java) {
        for (method in cur.declaredMethods) {
            val annotations = method.annotations
            if (annotations.any { isJunitTestableAnnotation(it) }) {
                count++
                methodTags.addAll(extractJunitTags(annotations))
            }
        }
        for (nested in cur.declaredClasses) {
            val isNested = nested.annotations.any { it.annotationClass.java.name == "org.junit.jupiter.api.Nested" }
            if (isNested) {
                val (nestedCount, nestedTags) = countTestableMethodsAndTags(nested)
                count += nestedCount
                methodTags.addAll(nestedTags)
                methodTags.addAll(extractJunitTags(nested.annotations))
            }
        }
        cur = cur.superclass
    }
    return count to methodTags
}

fun collectClassHierarchyTags(cls: Class<*>): Set<String> {
    val tags = linkedSetOf<String>()
    var cur: Class<*>? = cls
    while (cur != null && cur != Any::class.java) {
        tags.addAll(extractJunitTags(cur.declaredAnnotations))
        cur = cur.superclass
    }
    return tags
}

fun globMatches(
    pattern: String,
    value: String,
): Boolean {
    val regex = "^" + pattern.split('*').joinToString(".*") { Regex.escape(it) } + "$"
    return Regex(regex).matches(value)
}

fun matchesGradleTestPattern(
    fqcn: String,
    pattern: String,
): Boolean {
    if (globMatches(pattern, fqcn)) return true
    val simpleName = fqcn.substringAfterLast('.')
    if ('.' !in pattern) {
        return globMatches(pattern, simpleName) || globMatches(pattern.substringBefore('$'), simpleName)
    }
    // Strip a trailing method segment (e.g. `com.example.FooTest.bar` or
    // Gradle's simple-name `FooTest.*accepted*` / `Outer$Inner.bar`).
    val classPart = pattern.substringBeforeLast('.')
    if (globMatches(classPart, fqcn)) return true
    if ('.' !in classPart) {
        if (globMatches(classPart, simpleName)) return true
        if ('$' in classPart && globMatches(classPart.substringBefore('$'), simpleName)) return true
    }
    // Handle nested class + method patterns:
    // - Simple name: `OuterTest.InnerNested.*` (first char uppercase)
    // - FQN: `com.example.OuterTest.InnerNested.*` (segment before method starts uppercase)
    if (pattern.firstOrNull()?.isUpperCase() == true) {
        val leading = pattern.substringBefore('.').substringBefore('$')
        if (globMatches(leading, simpleName)) return true
    }
    if ('.' in classPart) {
        val lastClassSegment = classPart.substringAfterLast('.')
        if (lastClassSegment.firstOrNull()?.isUpperCase() == true) {
            if (globMatches(classPart.substringBeforeLast('.'), fqcn)) return true
        }
    }
    return false
}

fun extractCliTestPatterns(requests: List<TaskExecutionRequest>): List<String> {
    val patterns = mutableListOf<String>()
    for (req in requests) {
        val args = req.args
        var i = 0
        while (i < args.size) {
            val arg = args[i]
            when {
                arg == "--tests" && i + 1 < args.size -> {
                    patterns.add(args[i + 1])
                    i += 2
                }
                arg.startsWith("--tests=") -> {
                    patterns.add(arg.removePrefix("--tests="))
                    i += 1
                }
                else -> i += 1
            }
        }
    }
    return patterns
}

data class TestShardCandidate(
    val fqcn: String,
    val weight: Int,
)

fun computeShardWeight(
    fqcn: String,
    testCount: Int,
    hogliteBinarySet: Boolean,
): Int {
    val simpleName = fqcn.substringAfterLast('.')
    if (!hogliteBinarySet && fqcn.startsWith("com.posthog.hoglake.hoglite.")) {
        // Without HOGLITE_BINARY, Hoglite-only classes skip immediately and
        // dual-backend parity classes run only their Postgres half. Down-weight
        // them so skipped methods do not skew LPT across server-integration shards.
        return if ("Parity" in simpleName) maxOf(1, testCount / 2) else 1
    }
    val isHeavyIntegration =
        simpleName.endsWith("Measurement") ||
            simpleName.endsWith("ScaleIntegrationTest") ||
            simpleName.endsWith("CostIntegrationTest") ||
            simpleName.endsWith("PropertyTest") ||
            simpleName.endsWith("TortureTest")
    return if (isHeavyIntegration) maxOf(testCount, 60) else testCount
}

fun partitionTestShard(
    candidates: List<TestShardCandidate>,
    shardIndex: Int,
    shardTotal: Int,
): List<TestShardCandidate> {
    // Reject impossible shard totals before allocating shard arrays/buckets
    // (e.g. a typo like `-PtestShard=1/1000000000` must fail fast, not OOM).
    if (candidates.isEmpty() || shardTotal > candidates.size) {
        throw GradleException(
            "testShard $shardIndex/$shardTotal cannot partition ${candidates.size} candidate test classes " +
                "(total shards $shardTotal exceeds candidate count ${candidates.size})",
        )
    }
    // Deterministic Longest Processing Time first (LPT) partition keyed on
    // compiler-independent testable method count, tie-broken by FQCN. Every
    // runner on the same commit produces the exact same disjoint partition.
    val ordered =
        candidates.sortedWith(
            compareByDescending<TestShardCandidate> { it.weight }.thenBy { it.fqcn },
        )
    val weights = IntArray(shardTotal)
    val counts = IntArray(shardTotal)
    val buckets = Array(shardTotal) { mutableListOf<TestShardCandidate>() }
    for (candidate in ordered) {
        var target = 0
        for (i in 1 until shardTotal) {
            if (weights[i] < weights[target] ||
                (weights[i] == weights[target] && counts[i] < counts[target])
            ) {
                target = i
            }
        }
        buckets[target].add(candidate)
        weights[target] += candidate.weight
        counts[target] += 1
    }
    return buckets[shardIndex - 1]
}

tasks.test {
    // Integration tests need Docker (Testcontainers). `gradle :test
    // -PunitOnly` excludes them by TAG, through the JUnit Platform's own
    // tag filter: every Docker-backed class carries @Tag("integration"),
    // and IntegrationTagGateTest reds when one does not. The filename
    // exclude below is belt and braces for the same set. (An earlier
    // form set a `junit.jupiter.tags.exclude` system property, which is
    // not a JUnit configuration parameter; it filtered nothing, and
    // -PunitOnly ran every tagged class that lacked the name, #181.)
    //
    // `-PintegrationOnly` is the exact complement (`includeTags("integration")`).
    // TestShardingGateTest verifies on the compiled test classpath that
    // `unitOnly ∪ integrationOnly == all tests` and `unitOnly ∩ integrationOnly == ∅`.
    useJUnitPlatform {
        if (isUnitOnly) excludeTags("integration")
        if (isIntegrationOnly) includeTags("integration")
    }
    inputs.property("unitOnly", isUnitOnly)
    inputs.property("integrationOnly", isIntegrationOnly)
    inputs.property("testShard", testShardSpec?.let { "${it.first}/${it.second}" } ?: "")
    // Rehearse a Postgres major-version move against the whole suite:
    // `./gradlew :test -PpgImage=postgres:19`. Unset, the harness pins
    // the version production runs.
    (project.findProperty("pgImage") as String?)?.let { systemProperty("pgImage", it) }
    // `just server contract-vectors`: regenerate oauth/contract-vectors.json
    // (ContractVectorsGenerator), which every other run only checks.
    if (project.hasProperty("updateContractVectors")) systemProperty("hoglake.updateContractVectors", "true")
    val hogliteBinary = providers.environmentVariable("HOGLITE_BINARY").orNull.orEmpty()
    val hogliteBinarySet = hogliteBinary.isNotEmpty()
    if (isUnitOnly) {
        exclude("**/*IntegrationTest*")
    }
    if (testShardDryRunPath != null) {
        // Redirect task outputs outside `build/` so nested dry-run checks inside
        // TestShardingGateTest never wipe the outer `:test` run's results/reports.
        val dryRunDir = file(testShardDryRunPath).parentFile.resolve("gradle-dry-run-outputs")
        binaryResultsDirectory.set(dryRunDir.resolve("binary"))
        reports.junitXml.outputLocation.set(dryRunDir.resolve("xml"))
        reports.html.outputLocation.set(dryRunDir.resolve("html"))
        outputs.upToDateWhen { false }
    }
    if (testShardSpec != null) {
        val (shardIndex, shardTotal) = testShardSpec
        val cliPatterns = extractCliTestPatterns(gradle.startParameter.taskRequests)
        doFirst {
            val activePatterns = (cliPatterns + filter.includePatterns).distinct()
            val urls = classpath.files.map { it.toURI().toURL() }.toTypedArray()
            val candidates =
                URLClassLoader(urls, ClassLoader.getPlatformClassLoader()).use { loader ->
                    val found = mutableListOf<TestShardCandidate>()
                    val seen = mutableSetOf<String>()
                    for (rootDir in testClassesDirs.files) {
                        if (!rootDir.isDirectory) continue
                        val rootPath = rootDir.toPath()
                        rootDir.walkTopDown()
                            .filter { it.isFile && it.name.endsWith(".class") && '$' !in it.name }
                            .sortedBy { rootPath.relativize(it.toPath()).toString() }
                            .forEach { classFile ->
                                val rel = rootPath.relativize(classFile.toPath()).toString()
                                val fqcn = rel.removeSuffix(".class").replace(File.separatorChar, '.')
                                if (!seen.add(fqcn)) return@forEach
                                val cls = Class.forName(fqcn, false, loader)
                                if (cls.isInterface || cls.isEnum || cls.isAnnotation ||
                                    Modifier.isAbstract(cls.modifiers)
                                ) {
                                    return@forEach
                                }
                                val (testCount, methodTags) = countTestableMethodsAndTags(cls)
                                if (testCount == 0) return@forEach
                                val classTags = collectClassHierarchyTags(cls)
                                val hasIntegrationTag = "integration" in classTags || "integration" in methodTags
                                val isPureIntegrationClass = "integration" in classTags
                                if (isUnitOnly && (isPureIntegrationClass || "IntegrationTest" in fqcn)) {
                                    return@forEach
                                }
                                if (isIntegrationOnly && !hasIntegrationTag) {
                                    return@forEach
                                }
                                if (activePatterns.isNotEmpty() &&
                                    activePatterns.none { matchesGradleTestPattern(fqcn, it) }
                                ) {
                                    return@forEach
                                }
                                found.add(
                                    TestShardCandidate(
                                        fqcn = fqcn,
                                        weight = computeShardWeight(fqcn, testCount, hogliteBinarySet),
                                    ),
                                )
                            }
                    }
                    found
                }
            val selected = partitionTestShard(candidates, shardIndex, shardTotal)
            if (selected.isEmpty()) {
                throw GradleException(
                    "testShard $shardIndex/$shardTotal resolved to 0 test classes " +
                        "(candidates=${candidates.size}, unitOnly=$isUnitOnly, " +
                        "integrationOnly=$isIntegrationOnly, patterns=$activePatterns)",
                )
            }
            val selectedWeight = selected.sumOf { it.weight }
            val totalWeight = candidates.sumOf { it.weight }
            logger.lifecycle(
                "testShard {}/{}: selected {}/{} test classes (weight {}/{})",
                shardIndex,
                shardTotal,
                selected.size,
                candidates.size,
                selectedWeight,
                totalWeight,
            )
            for (candidate in selected) {
                val basePath = candidate.fqcn.replace('.', '/')
                include("$basePath.class")
                include("$basePath\$*.class")
            }
            if (testShardDryRunPath != null) {
                val outFile = file(testShardDryRunPath)
                outFile.parentFile?.mkdirs()
                outFile.writeText(includes.sorted().joinToString("\n") + "\n")
                throw StopExecutionException("Dry-run wrote test shard includes to $testShardDryRunPath")
            }
        }
    }
    // The cross-language vector files the parity tests read from the
    // Python tree (QeBoundsVectorsTest, VariantShreddingVectorFileTest).
    // They are outside this project, so not an input unless declared: an
    // edit to one alone would leave :test UP-TO-DATE and the gate unrun.
    inputs
        .dir(layout.projectDirectory.dir("../pyhoglake/tests/vectors"))
        .withPropertyName("sharedVectors")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    // The hoglite live tests skip without HOGLITE_BINARY, and fail instead
    // with HOGLITE_REQUIRED=1 (the hoglite-live CI job, and locally
    // `just test-hoglite`: ci/hoglite-live-local.sh, a Linux container,
    // since hoglited ships for Linux only). Both are inputs,
    // so a change of engine, or of the switch, re-runs :test instead of
    // leaving UP-TO-DATE reports from another engine (or from none).
    inputs.property("hogliteBinarySet", hogliteBinarySet)
    inputs.property("hogliteRequired", providers.environmentVariable("HOGLITE_REQUIRED").orNull.orEmpty())
    if (hogliteBinary.isNotEmpty()) {
        inputs
            .file(hogliteBinary)
            .withPropertyName("hogliteBinary")
            .withPathSensitivity(PathSensitivity.NONE)
    }
    // jazzer-junit self-attaches its instrumentation agent (ByteBuddy)
    // for the corpus replay of the fuzz targets. The flag arrived to
    // silence the four-line JEP 451 warning a dynamic attach prints
    // without it; JDK 25 still prints it, and the flag is now also
    // load-bearing: JEP 451's endgame is refusal by default, and
    // -XX:-EnableDynamicAgentLoading already fails every @FuzzTest at
    // initialization (the ByteBuddy self-attach throws), which is
    // exactly what that default flip will look like.
    // -XX:-OmitStackTraceInFastThrow: see the fuzz tasks below — a hot
    // NPE otherwise arrives with no stack and no message, which makes a
    // failure report useless and any frame-based assertion unreliable.
    jvmArgs("-XX:+EnableDynamicAgentLoading", "-XX:-OmitStackTraceInFastThrow")
    // A worker JVM runs a whole share of the suite (all of it by default,
    // one of -PtestForks' shares otherwise), and jazzer-junit's agent
    // scans the entire test classpath with ClassGraph when a @FuzzTest
    // class initializes. On Gradle's default worker heap that scan, late
    // in a full run, ran the JVM out of memory and killed the executor
    // partway through (#738). 3g completes the full suite with headroom.
    maxHeapSize = "3g"
    // Parallel test JVMs, one test class at a time in each: `-PtestForks=N`
    // (CI's server-test sets it; unset runs one JVM, as before). Each fork is a separate JVM with its own 3g heap and its own
    // Testcontainers (Postgres, Silo), so N forks need roughly N x (3g +
    // containers) of memory. Test classes may not share fixed ports, files
    // or other machine-wide state; the suite binds ephemeral ports. Not the
    // hoglite live tests: HogliteConformanceEngine picks a port with
    // ServerSocket(0) and closes it before hoglited binds, so two forks
    // can race for it; hoglite-live stays at one fork until the engine
    // binds its own port and reports it.
    maxParallelForks = providers.gradleProperty("testForks").map { it.toInt() }.getOrElse(1)
    testLogging {
        events("failed", "skipped")
        showStackTraces = true
    }
}

// ---- fuzzing (docs/fuzzing.md layer 4) -----------------------------------------
//
// `./gradlew fuzz -PfuzzSeconds=900 -PfuzzSweepSeconds=60` runs every
// @FuzzTest target under libFuzzer. jazzer-junit permits one fuzz test per
// JVM run, so each target gets its own Test task, chained sequentially.
// Committed seed corpus lives under
// src/test/resources/com/posthog/hoglake/fuzz/<Target>Inputs/<method>/
// (jazzer-junit's inputs convention — the same files the normal :test run
// replays deterministically); crashing inputs found while fuzzing are
// written back into those directories, and the growing generated corpus
// lands in .cifuzz-corpus/ (transient, not committed).
//
// TWO BUDGET CLASSES, because one flat budget was spending the night on
// the targets that had nothing left to find. The 2026-09-19 nightly, 600
// seconds each:
//
//   target                              execs  coverage     exec/s
//   IcebergSingleValueCompareFuzzTest    356M  145 -> 145     592k
//   IcebergSingleValueDecodeFuzzTest      80M  146 -> 146     134k
//   BoundWireFuzzTest                     76M  128 -> 128     126k
//   PuffinDeletionVectorFuzzTest          57M  142 -> 142      94k
//   IdentifiersFuzzTest                   30M  102 -> 102      50k
//   WireDtoParseFuzzTest                 7.5M  620 -> 645       12k
//   ParquetFooterFuzzTest                349k  544 -> 550        580
//   NestedAgreementFuzzTest                7k  2564 -> 2564       11
//
// The first five are SATURATED: tens of millions of executions moved the
// coverage counter by nothing at all, so a longer budget there buys
// nothing. Their run is a REGRESSION SWEEP over the accumulated corpus —
// it re-proves a settled contract after a change — and that is what
// -PfuzzSweepSeconds pays for. The rest is the SOAK class: the two
// targets whose coverage was still climbing when the clock ran out (and
// which found September's real defects), plus the targets for surfaces
// nothing has fuzzed yet. They get the night.
//
// Which class a target is in is a judgement about the TARGET, not a
// tuning knob: it earns its way into sweep by flat coverage across a
// full soak, and it goes straight back to soak the day its surface
// changes.
val fuzzSoakTargets =
    listOf(
        "ParquetFooterFuzzTest",
        "NestedAgreementFuzzTest",
        "WireDtoParseFuzzTest",
        "TableCreationDefinitionCodecFuzzTest",
        "CommitReceiptFuzzTest",
        "VariantShreddingFuzzTest",
        "JwtAudienceFuzzTest",
        "NamespaceFieldRewriteFuzzTest",
    )

val fuzzSweepTargets =
    listOf(
        "IcebergSingleValueDecodeFuzzTest",
        "IcebergSingleValueCompareFuzzTest",
        "BoundWireFuzzTest",
        "PuffinDeletionVectorFuzzTest",
        "IdentifiersFuzzTest",
    )

val fuzzSeconds = (project.findProperty("fuzzSeconds") as String?)?.toLongOrNull() ?: 60L
val fuzzSweepSeconds = (project.findProperty("fuzzSweepSeconds") as String?)?.toLongOrNull() ?: 60L

fun registerFuzzTarget(
    target: String,
    budgetClass: String,
    seconds: Long,
) = tasks.register<Test>("fuzz$target") {
    description = "Coverage-guided Jazzer run of $target ($budgetClass, budget ${seconds}s)"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform()
    filter { includeTestsMatching("com.posthog.hoglake.fuzz.$target") }
    // Truthy JAZZER_FUZZ (env var or system property) flips
    // jazzer-junit from corpus replay to real fuzzing.
    systemProperty("JAZZER_FUZZ", "1")
    // Budget override: extra libFuzzer args are appended after the
    // annotation's -max_total_time, and the last occurrence wins.
    // (arg 0 is argv0 and skipped by jazzer-junit.)
    systemProperty("jazzer.internal.arg.0", "jazzer")
    systemProperty("jazzer.internal.arg.1", "-max_total_time=$seconds")
    // -XX:-OmitStackTraceInFastThrow is load-bearing here. Fuzzing
    // makes an exception site hot, and HotSpot then throws a
    // preallocated instance with NO stack trace and NO message.
    // A finding reported that way cannot be diagnosed at all (#15
    // was misfiled against the wrong class for exactly this
    // reason) and any stack-frame check silently stops matching.
    jvmArgs("-XX:+EnableDynamicAgentLoading", "-XX:-OmitStackTraceInFastThrow")
    outputs.upToDateWhen { false }
    testLogging {
        events("passed", "failed")
        showStackTraces = true
        showStandardStreams = true
    }
}

val fuzzTasks =
    fuzzSoakTargets.map { registerFuzzTarget(it, "soak", fuzzSeconds) } +
        fuzzSweepTargets.map { registerFuzzTarget(it, "sweep", fuzzSweepSeconds) }

// Serialize the per-target runs: concurrent libFuzzer instances would fight
// over CPU and the shared build directory.
fuzzTasks.zipWithNext().forEach { (a, b) -> b.configure { mustRunAfter(a) } }

tasks.register("fuzz") {
    description =
        "Run every Jazzer fuzz target: soak for -PfuzzSeconds, sweep for " +
        "-PfuzzSweepSeconds seconds each (both default 60)"
    group = "verification"
    dependsOn(fuzzTasks)
}

// Deterministic seed-loop soak runner for the nested campaigns
// (NestedFuzzSoak): the same oracles the jazzer target uses, driven by a
// seeded RNG instead of libFuzzer, so every finding replays exactly with
// -Pseeds=<seed>..<seed>. Complements `fuzz` rather than replacing it —
// libFuzzer brings coverage feedback, this brings reproducibility and a
// per-iteration hang timeout.
//
//   ./gradlew nestedSoak -Pcampaign=agreement -Pseeds=0..100000 -PtimeBudget=1200
//
// campaigns: agreement | footer | data | trees | codec
tasks.register<JavaExec>("nestedSoak") {
    description = "Deterministic nested fuzz soak (manual; -Pcampaign, -Pseeds, -PtimeBudget)"
    group = "verification"
    mainClass.set("com.posthog.hoglake.fuzz.NestedFuzzSoak")
    classpath = sourceSets.test.get().runtimeClasspath
    val seeds = (project.findProperty("seeds") as String?) ?: "0..10000"
    val range = seeds.split("..")
    args(
        (project.findProperty("campaign") as String?) ?: "agreement",
        range.first(),
        range.getOrElse(1) { range.first() },
        (project.findProperty("timeBudget") as String?) ?: "600",
        (project.findProperty("iterationTimeout") as String?) ?: "30",
        (project.findProperty("strictDomains") as String?) ?: "true",
    )
}

// The soak FLEET: `nestedSoak` is one JVM, and one JVM saturates one of
// twelve cores. A real campaign partitions the seed space across ~9-10
// detached workers, which needs the test classpath as a plain file so a
// worker can be launched without Gradle (a Gradle daemon per worker
// would spend the cores on Gradle).
//
//   ./gradlew writeTestClasspath
//   for w in 0 1 2 ...; do
//     java -cp "$(cat build/test-classpath.txt)" \
//       com.posthog.hoglake.fuzz.NestedFuzzSoak agreement $from $to 1400 90 true &
//   done
tasks.register("writeTestClasspath") {
    description = "Write the test runtime classpath to build/test-classpath.txt (soak fleet)"
    group = "verification"
    val cp = sourceSets.test.get().runtimeClasspath
    val out = layout.buildDirectory.file("test-classpath.txt")
    dependsOn(cp)
    outputs.file(out)
    doLast {
        out.get().asFile.writeText(cp.asPath)
    }
}

// One-shot (manual) seed-corpus generator: writes the committed corpus under
// src/test/resources/com/posthog/hoglake/fuzz from the cross-language vector
// file plus freshly built parquet footers / puffin DV blobs. Rerun only when
// adding targets or new vector-derived seeds; the output is committed.
tasks.register<JavaExec>("generateFuzzSeeds") {
    description = "Regenerate the committed fuzz seed corpus (manual)"
    group = "verification"
    mainClass.set("com.posthog.hoglake.fuzz.FuzzSeedGenerator")
    classpath = sourceSets.test.get().runtimeClasspath
    args(
        layout.projectDirectory.dir("src/test/resources/com/posthog/hoglake/fuzz").asFile.absolutePath,
        layout.projectDirectory.file("../pyhoglake/tests/vectors/bounds_vectors.json").asFile.absolutePath,
    )
}

// The OpenAPI spec's info.version must match the server version. The
// The running version, readable at runtime. A generated resource rather
// than the jar manifest: the manifest is absent when the server runs from
// classes (Gradle run, every test), so a manifest read would answer
// "unknown" in exactly the environments where a version banner is most
// likely to be wrong. project.version is the single source (build.gradle
// -> here -> GET /v1/info -> webui badge), so there is nothing to keep in
// sync by hand.
// The build stamp is SUPPLIED, never generated here: an ordinary local
// build has nothing to stamp with and reports no build, which is the
// point — only a packaged image (the CD Docker build) carries one, so a
// stamp in the webui always means "this came off the pipeline". Gradle
// generating a timestamp per invocation would make every local `gradle
// build` claim a distinct build and make the field meaningless.
val buildStamp =
    providers.gradleProperty("buildStamp")
        .orElse(providers.environmentVariable("HOGLAKE_BUILD_STAMP"))
        .orElse("")

val generateVersionResource =
    tasks.register("generateVersionResource") {
        description = "Write the project version and build stamp into a resource the server reads at runtime"
        val outputDir = layout.buildDirectory.dir("generated/version")
        val projectVersion = version.toString()
        val stamp = buildStamp
        inputs.property("version", projectVersion)
        inputs.property("buildStamp", stamp)
        outputs.dir(outputDir)
        doLast {
            val file = outputDir.get().file("com/posthog/hoglake/version.properties").asFile
            file.parentFile.mkdirs()
            file.writeText("version=$projectVersion\nbuild=${stamp.get()}\n")
        }
    }

sourceSets.main {
    output.dir(mapOf("builtBy" to generateVersionResource), layout.buildDirectory.dir("generated/version"))
}

// v1.0.0 tag shipped a spec that still said 0.1.0 because nothing
// enforced the pairing; this check makes the drift a build failure.
tasks.register("checkOpenapiVersion") {
    description = "Verify openapi/hoglake.yaml info.version matches project.version"
    group = "verification"
    val specFile = layout.projectDirectory.file("src/main/resources/openapi/hoglake.yaml")
    val expected = version.toString()
    inputs.file(specFile)
    doLast {
        val spec = specFile.asFile.readText()
        val match =
            Regex("""(?m)^\s{2}version:\s*(\S+)\s*$""").find(spec)
                ?: error("openapi/hoglake.yaml: info.version not found")
        val actual = match.groupValues[1]
        if (actual != expected) {
            error("openapi/hoglake.yaml info.version is $actual; project.version is $expected")
        }
    }
}
tasks.named("check") { dependsOn("checkOpenapiVersion") }

// Scratch runner for the imported fuzz repro mains (temporary).
