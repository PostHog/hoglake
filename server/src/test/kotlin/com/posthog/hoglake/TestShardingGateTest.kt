package com.posthog.hoglake

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.platform.engine.discovery.DiscoverySelectors
import org.junit.platform.engine.support.descriptor.ClassSource
import org.junit.platform.launcher.TagFilter
import org.junit.platform.launcher.TestIdentifier
import org.junit.platform.launcher.TestPlan
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder
import org.junit.platform.launcher.core.LauncherFactory
import java.io.File
import java.lang.reflect.Modifier
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/**
 * Pins the fail-closed invariants of CI test splitting (`-PunitOnly`,
 * `-PintegrationOnly`, and `-PtestShard=<k>/<n>` in `server/build.gradle.kts`
 * and `.github/workflows/server.yml`):
 *
 *  1. `unitOnly ∪ integrationOnly == all tests` and `unitOnly ∩ integrationOnly == ∅`
 *     over the real compiled test classpath (via JUnit Platform's own launcher).
 *  2. Every `*IntegrationTest*` class carries `@Tag("integration")` at the class
 *     level, and no class carries `@Tag("integration")` only on individual methods.
 *  3. The actual Gradle `tasks.test` sharding (`-PtestShard=<k>/<n>`) selects
 *     non-empty, pairwise-disjoint shards whose union equals 100% of unsharded
 *     JUnit Platform discovery for both `server-integration` (4 shards) and
 *     `hoglite-live` (2 shards).
 *  4. Gradle simple-name `--tests` filters (e.g. `PathStaysUnderTest.*accepted*`)
 *     resolve cleanly with `-PtestShard`, and impossible/malformed shard specs
 *     (including huge totals like `1/1000000000`) fail fast before allocation.
 *  5. `.github/workflows/server.yml` gates every split job/shard through the
 *     required `server-checks` gate and keeps matrix shard ranges aligned with
 *     `-PtestShard`.
 */
class TestShardingGateTest {
    private val testClassesRoot: Path = Path.of("build/classes/kotlin/test")
    private val projectDir: Path = Path.of("").toAbsolutePath()

    private data class GradleResult(
        val exitCode: Int,
        val output: String,
        val includes: List<String>,
    )

    private fun isTestableAnnotation(
        annotation: Annotation,
        visited: MutableSet<Class<*>> = mutableSetOf(),
    ): Boolean {
        val type = annotation.annotationClass.java
        if (!visited.add(type)) return false
        if (type.name == "org.junit.platform.commons.annotation.Testable") return true
        return type.annotations.any { isTestableAnnotation(it, visited) }
    }

    private fun extractTags(annotations: Array<Annotation>): Set<String> {
        val tags = linkedSetOf<String>()
        for (ann in annotations) {
            val type = ann.annotationClass.java
            when (type.name) {
                "org.junit.jupiter.api.Tag" -> tags.add(type.getMethod("value").invoke(ann) as String)
                "org.junit.jupiter.api.Tags" -> {
                    @Suppress("UNCHECKED_CAST")
                    val nested = type.getMethod("value").invoke(ann) as Array<Annotation>
                    tags.addAll(extractTags(nested))
                }
            }
        }
        return tags
    }

    private fun countTestableMethodsAndTags(cls: Class<*>): Pair<Int, Set<String>> {
        var count = 0
        val methodTags = linkedSetOf<String>()
        var cur: Class<*>? = cls
        while (cur != null && cur != Any::class.java) {
            for (method in cur.declaredMethods) {
                val annotations = method.annotations
                if (annotations.any { isTestableAnnotation(it) }) {
                    count++
                    methodTags.addAll(extractTags(annotations))
                }
            }
            for (nested in cur.declaredClasses) {
                val isNested =
                    nested.annotations.any { it.annotationClass.java.name == "org.junit.jupiter.api.Nested" }
                if (isNested) {
                    val (nestedCount, nestedTags) = countTestableMethodsAndTags(nested)
                    count += nestedCount
                    methodTags.addAll(nestedTags)
                    methodTags.addAll(extractTags(nested.annotations))
                }
            }
            cur = cur.superclass
        }
        return count to methodTags
    }

    private fun collectClassHierarchyTags(cls: Class<*>): Set<String> {
        val tags = linkedSetOf<String>()
        var cur: Class<*>? = cls
        while (cur != null && cur != Any::class.java) {
            tags.addAll(extractTags(cur.declaredAnnotations))
            cur = cur.superclass
        }
        return tags
    }

    private fun discoverJunitPlan(
        includeTag: String? = null,
        excludeTag: String? = null,
    ): TestPlan {
        val builder =
            LauncherDiscoveryRequestBuilder.request()
                .selectors(DiscoverySelectors.selectClasspathRoots(setOf(testClassesRoot)))
        if (includeTag != null) builder.filters(TagFilter.includeTags(includeTag))
        if (excludeTag != null) builder.filters(TagFilter.excludeTags(excludeTag))
        return LauncherFactory.create().discover(builder.build())
    }

    private fun topLevelClasses(plan: TestPlan): Set<String> =
        plan.roots
            .flatMap { plan.getChildren(it) }
            .mapNotNull { (it.source.orElse(null) as? ClassSource)?.className }
            .toSet()

    private fun leafIds(
        plan: TestPlan,
        excludeIntegrationName: Boolean = false,
    ): Set<String> {
        val leaves = linkedSetOf<String>()

        fun walk(
            id: TestIdentifier,
            enclosingClass: String?,
        ) {
            val className = (id.source.orElse(null) as? ClassSource)?.className ?: enclosingClass
            if (excludeIntegrationName && className != null && "IntegrationTest" in className) {
                return
            }
            if (id.isTest) {
                leaves.add(id.uniqueId)
            }
            for (child in plan.getChildren(id)) {
                walk(child, className)
            }
        }
        for (root in plan.roots) {
            walk(root, null)
        }
        return leaves
    }

    /**
     * Runs the actual Gradle `:test` task in read-only dry-run mode
     * (`-PtestShardDryRun=<file>`), skipping all compilation/packaging tasks so
     * `build/` is never mutated concurrently with sibling `-PtestForks` JVMs.
     */
    private fun runGradleTestShardDryRun(
        extraArgs: List<String>,
        hogliteBinary: Path? = null,
    ): GradleResult {
        val tmpDir = Files.createTempDirectory("hoglake-shard-gate-")
        try {
            val cacheDir = tmpDir.resolve("project-cache")
            val outFile = tmpDir.resolve("includes.txt")
            val gradlew = projectDir.resolve("gradlew").toString()
            val cmd =
                mutableListOf(
                    gradlew,
                    "--no-daemon",
                    "--offline",
                    "--console=plain",
                    "--project-cache-dir",
                    cacheDir.toString(),
                    "-Dorg.gradle.jvmargs=-Xmx512m",
                    "-Dkotlin.daemon.jvmargs=-Xmx256m",
                    "-x",
                    "compileKotlin",
                    "-x",
                    "compileJava",
                    "-x",
                    "compileTestKotlin",
                    "-x",
                    "compileTestJava",
                    "-x",
                    "generateVersionResource",
                    "-x",
                    "processResources",
                    "-x",
                    "processTestResources",
                    "-x",
                    "classes",
                    "-x",
                    "jar",
                    "-x",
                    "testClasses",
                    "-PtestShardDryRun=$outFile",
                )
            cmd.addAll(extraArgs)
            val pb = ProcessBuilder(cmd).directory(projectDir.toFile()).redirectErrorStream(true)
            pb.environment()["JAVA_HOME"] = System.getProperty("java.home")
            if (hogliteBinary != null) {
                pb.environment()["HOGLITE_BINARY"] = hogliteBinary.toString()
            } else {
                pb.environment().remove("HOGLITE_BINARY")
            }
            val process = pb.start()
            val output = process.inputStream.bufferedReader().readText()
            val finished = process.waitFor(120, TimeUnit.SECONDS)
            if (!finished) {
                process.destroyForcibly()
                error("Gradle shard dry-run timed out: $cmd\n$output")
            }
            val includes =
                if (Files.exists(outFile)) {
                    Files.readAllLines(outFile).filter { it.isNotBlank() }
                } else {
                    emptyList()
                }
            return GradleResult(exitCode = process.exitValue(), output = output, includes = includes)
        } finally {
            tmpDir.toFile().deleteRecursively()
        }
    }

    private fun extractFqcnsFromIncludes(includes: List<String>): Set<String> {
        val topLevel =
            includes
                .filter { it.endsWith(".class") && '$' !in it }
                .map { it.removeSuffix(".class").replace('/', '.') }
                .toSet()
        // Every selected top-level class must also include its `$*.class` nested/inner pattern.
        val expectedNested = topLevel.map { "${it.replace('.', '/')}\$*.class" }.toSet()
        val actualNested = includes.filter { it.endsWith("\$*.class") }.toSet()
        assertThat(actualNested)
            .describedAs("tasks.test must include inner/nested class globs for every selected test class")
            .isEqualTo(expectedNested)
        return topLevel
    }

    @Test
    fun `unitOnly and integrationOnly partition all discovered tests without gaps or overlap`() {
        val allLeaves = leafIds(discoverJunitPlan())
        val unitLeaves = leafIds(discoverJunitPlan(excludeTag = "integration"), excludeIntegrationName = true)
        val integrationLeaves = leafIds(discoverJunitPlan(includeTag = "integration"))

        assertThat(unitLeaves).describedAs("unitOnly must run unit tests").isNotEmpty()
        assertThat(integrationLeaves).describedAs("integrationOnly must run integration tests").isNotEmpty()
        assertThat(unitLeaves intersect integrationLeaves)
            .describedAs("no test may run in both unitOnly and integrationOnly")
            .isEmpty()
        assertThat(unitLeaves union integrationLeaves)
            .describedAs("unitOnly union integrationOnly must cover 100% of discovered tests")
            .isEqualTo(allLeaves)
    }

    @Test
    fun `every IntegrationTest class carries class-level integration tag and no method-only tag exists`() {
        val loader = TestShardingGateTest::class.java.classLoader
        val untaggedByName = mutableListOf<String>()
        val methodOnlyTagged = mutableListOf<String>()
        Files.walk(testClassesRoot).use { stream ->
            stream
                .filter { Files.isRegularFile(it) && it.fileName.toString().endsWith(".class") }
                .filter { '$' !in it.fileName.toString() }
                .sorted()
                .forEach { file ->
                    val rel = testClassesRoot.relativize(file).toString()
                    val fqcn = rel.removeSuffix(".class").replace(File.separatorChar, '.')
                    val cls = Class.forName(fqcn, false, loader)
                    if (cls.isInterface || cls.isEnum || cls.isAnnotation || Modifier.isAbstract(cls.modifiers)) {
                        return@forEach
                    }
                    val (count, methodTags) = countTestableMethodsAndTags(cls)
                    if (count == 0) return@forEach
                    val classTags = collectClassHierarchyTags(cls)
                    if ("IntegrationTest" in fqcn && "integration" !in classTags) {
                        untaggedByName.add(fqcn)
                    }
                    if ("integration" in methodTags && "integration" !in classTags) {
                        methodOnlyTagged.add(fqcn)
                    }
                }
        }
        assertThat(untaggedByName)
            .describedAs(
                "classes named *IntegrationTest* without @Tag(\"integration\") would be excluded by " +
                    "both -PunitOnly (filename exclude) and -PintegrationOnly (tag include)",
            )
            .isEmpty()
        assertThat(methodOnlyTagged)
            .describedAs("put @Tag(\"integration\") on the class, not only on individual methods")
            .isEmpty()
    }

    @Test
    fun `actual Gradle tasks test shards partition integration and hoglite suites completely without overlap`() {
        val unshardedIntegration = topLevelClasses(discoverJunitPlan(includeTag = "integration"))
        assertThat(unshardedIntegration).isNotEmpty()

        val integrationShards =
            (1..4).map { idx ->
                val res = runGradleTestShardDryRun(listOf("-PintegrationOnly", "-PtestShard=$idx/4", ":test"))
                assertThat(res.exitCode)
                    .describedAs("Gradle shard %d/4 dry-run failed:\n%s", idx, res.output)
                    .isZero()
                extractFqcnsFromIncludes(res.includes)
            }
        assertThat(integrationShards).allSatisfy { assertThat(it).isNotEmpty() }
        for (i in integrationShards.indices) {
            for (j in i + 1 until integrationShards.size) {
                assertThat(integrationShards[i] intersect integrationShards[j])
                    .describedAs("server-integration shards %d and %d must be disjoint", i + 1, j + 1)
                    .isEmpty()
            }
        }
        val integrationUnion = integrationShards.fold(emptySet<String>()) { acc, s -> acc union s }
        assertThat(integrationUnion)
            .describedAs("union of actual Gradle server-integration shards 1..4 must equal unsharded discovery")
            .isEqualTo(unshardedIntegration)

        // Verify actual Gradle hoglite-live 2-shard selection against unsharded JUnit discovery.
        val unshardedHoglite =
            unshardedIntegration.filter {
                it.startsWith("com.posthog.hoglake.hoglite.") && it.endsWith("IntegrationTest")
            }.toSet()
        assertThat(unshardedHoglite).isNotEmpty()
        val dummyEngine = Files.createTempFile("hoglited-dummy-", "")
        try {
            val hogliteShards =
                (1..2).map { idx ->
                    val res =
                        runGradleTestShardDryRun(
                            listOf(
                                "-PtestShard=$idx/2",
                                ":test",
                                "--tests",
                                "com.posthog.hoglake.hoglite.*IntegrationTest",
                            ),
                            hogliteBinary = dummyEngine,
                        )
                    assertThat(res.exitCode)
                        .describedAs("Gradle hoglite shard %d/2 dry-run failed:\n%s", idx, res.output)
                        .isZero()
                    extractFqcnsFromIncludes(res.includes)
                }
            assertThat(hogliteShards).allSatisfy { assertThat(it).isNotEmpty() }
            assertThat(hogliteShards[0] intersect hogliteShards[1])
                .describedAs("hoglite-live shards 1 and 2 must be disjoint")
                .isEmpty()
            assertThat(hogliteShards[0] union hogliteShards[1])
                .describedAs("union of actual Gradle hoglite-live shards 1..2 must equal unsharded discovery")
                .isEqualTo(unshardedHoglite)
        } finally {
            Files.deleteIfExists(dummyEngine)
        }
    }

    @Test
    fun `actual Gradle task handles simple-name tests filters and rejects invalid or impossible shard totals`() {
        val simpleMethod =
            runGradleTestShardDryRun(
                listOf("-PunitOnly", "-PtestShard=1/1", ":test", "--tests", "PathStaysUnderTest.*accepted*"),
            )
        assertThat(simpleMethod.exitCode).describedAs(simpleMethod.output).isZero()
        assertThat(extractFqcnsFromIncludes(simpleMethod.includes))
            .containsExactly("com.posthog.hoglake.model.PathStaysUnderTest")

        val nestedSimple =
            runGradleTestShardDryRun(
                listOf("-PunitOnly", "-PtestShard=1/1", ":test", "--tests", "ScalarTypeParityTest.Promotions.*"),
            )
        assertThat(nestedSimple.exitCode).describedAs(nestedSimple.output).isZero()
        assertThat(extractFqcnsFromIncludes(nestedSimple.includes))
            .containsExactly("com.posthog.hoglake.model.ScalarTypeParityTest")

        val wildcardSimple =
            runGradleTestShardDryRun(
                listOf("-PunitOnly", "-PtestShard=1/1", ":test", "--tests", "*StaysUnderTest.*accepted*"),
            )
        assertThat(wildcardSimple.exitCode).describedAs(wildcardSimple.output).isZero()
        assertThat(extractFqcnsFromIncludes(wildcardSimple.includes))
            .containsExactly("com.posthog.hoglake.model.PathStaysUnderTest")

        // Impossible total must be rejected BEFORE allocating shard arrays (no OOM under -Xmx512m).
        val hugeTotal = runGradleTestShardDryRun(listOf("-PunitOnly", "-PtestShard=1/1000000000", ":test"))
        assertThat(hugeTotal.exitCode).isNotZero()
        assertThat(hugeTotal.output).contains("exceeds candidate count")
        assertThat(hugeTotal.output).doesNotContain("OutOfMemoryError")

        // Malformed specs and mutually exclusive flags must fail closed.
        for (badArgs in listOf(
            listOf("-PtestShard=0/4", ":test"),
            listOf("-PtestShard=5/4", ":test"),
            listOf("-PunitOnly", "-PintegrationOnly", ":test"),
        )) {
            val bad = runGradleTestShardDryRun(badArgs)
            assertThat(bad.exitCode).describedAs("expected failure for %s", badArgs).isNotZero()
        }
    }

    @Test
    fun `server workflow gates every split suite through server-checks and keeps shard matrices aligned`() {
        val workflow = Path.of("../.github/workflows/server.yml")
        assertThat(workflow).exists()
        val text = Files.readString(workflow)

        val gateNeeds =
            Regex("""(?ms)^\s{2}server-checks:.*?^\s{4}needs:\s*\[([^\]]+)\]""").find(text)
                ?.groupValues?.get(1)
                ?.split(",")
                ?.map { it.trim() }
        assertThat(gateNeeds)
            .describedAs("server-checks must fan in every required server suite")
            .contains("changes", "server-unit-lint", "server-integration", "python-live", "hoglite-live", "image")

        val gateSection =
            Regex("""(?ms)^\s{2}server-checks:.*?(?=^\s{2}[a-z0-9-]+:|\z)""").find(text)?.value.orEmpty()
        val requiredResults =
            listOf(
                "CHANGES_RESULT",
                "UNIT_LINT_RESULT",
                "INTEGRATION_RESULT",
                "LIVE_RESULT",
                "HOGLITE_RESULT",
            )
        for (envVar in requiredResults) {
            assertThat(gateSection)
                .describedAs("server-checks must require %s = success", envVar)
                .contains("test \"\$$envVar\" = success")
        }

        fun verifyShardedJob(
            jobName: String,
            expectedCommandFragment: String,
        ) {
            val section =
                Regex("""(?ms)^\s{2}$jobName:.*?(?=^\s{2}[a-z0-9-]+:|\z)""").find(text)?.value
                    ?: error("job $jobName not found in server.yml")
            val matrixRaw =
                Regex("""(?ms)matrix:\s*\n\s*shard:\s*\[([^\]]+)\]""").find(section)?.groupValues?.get(1)
                    ?: error("$jobName missing matrix.shard")
            val shards = matrixRaw.split(",").map { it.trim().toInt() }
            assertThat(shards)
                .describedAs("$jobName matrix.shard must be contiguous 1..N")
                .isEqualTo((1..shards.size).toList())
            assertThat(section)
                .describedAs("$jobName must pass -PtestShard with matching total /${shards.size}")
                .contains(expectedCommandFragment)
                .contains("""-PtestShard="${'$'}{SHARD}/${shards.size}"""")
            assertThat(section)
                .describedAs("$jobName concurrency group must include matrix.shard so shards do not cancel each other")
                .contains("group: $jobName-\${{ github.ref }}-\${{ matrix.shard }}")
        }

        verifyShardedJob("server-integration", "-PintegrationOnly")
        verifyShardedJob("hoglite-live", "ci/check-hoglite-live.sh")
    }
}
