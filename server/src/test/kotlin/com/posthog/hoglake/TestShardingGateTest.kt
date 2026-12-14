package com.posthog.hoglake

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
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

/**
 * Pins the fail-closed invariants of CI test splitting (`-PunitOnly`,
 * `-PintegrationOnly`, and `-PtestShard=<k>/<n>` in `server/build.gradle.kts`
 * and `.github/workflows/server.yml`):
 *
 *  1. `unitOnly ∪ integrationOnly == all tests` and `unitOnly ∩ integrationOnly == ∅`
 *     over the real compiled test classpath (via JUnit Platform's own launcher).
 *  2. Every `*IntegrationTest*` class carries `@Tag("integration")` at the class
 *     level, and no class carries `@Tag("integration")` only on individual methods.
 *  3. Reflection-based class discovery (used by `build.gradle.kts`) agrees 1:1
 *     with JUnit Platform's discovery.
 *  4. LPT shard partitioning is complete, disjoint, deterministic, balanced, and
 *     rejects invalid specs or empty shards.
 *  5. `.github/workflows/server.yml` gates every split job/shard through the
 *     required `server-checks` gate and keeps matrix shard ranges aligned with
 *     `-PtestShard`.
 */
class TestShardingGateTest {
    private val testClassesRoot: Path = Path.of("build/classes/kotlin/test")

    private data class Candidate(
        val fqcn: String,
        val weight: Int,
        val classTags: Set<String>,
        val methodTags: Set<String>,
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

    private fun discoverByReflection(): List<Candidate> {
        val loader = TestShardingGateTest::class.java.classLoader
        val found = mutableListOf<Candidate>()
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
                    found.add(
                        Candidate(
                            fqcn = fqcn,
                            weight = count,
                            classTags = collectClassHierarchyTags(cls),
                            methodTags = methodTags,
                        ),
                    )
                }
        }
        return found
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

    private fun parseShardSpec(raw: String): Pair<Int, Int> {
        val match =
            Regex("""^([1-9][0-9]*)/([1-9][0-9]*)$""").matchEntire(raw)
                ?: throw IllegalArgumentException("Invalid -PtestShard='$raw'")
        val index = match.groupValues[1].toInt()
        val total = match.groupValues[2].toInt()
        require(index <= total) { "Invalid -PtestShard='$raw': shard index $index exceeds total shards $total" }
        return index to total
    }

    private fun partitionLpt(
        candidates: List<Candidate>,
        shardIndex: Int,
        shardTotal: Int,
    ): List<Candidate> {
        val ordered = candidates.sortedWith(compareByDescending<Candidate> { it.weight }.thenBy { it.fqcn })
        val weights = IntArray(shardTotal)
        val counts = IntArray(shardTotal)
        val buckets = Array(shardTotal) { mutableListOf<Candidate>() }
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
        val selected = buckets[shardIndex - 1]
        require(selected.isNotEmpty()) { "testShard $shardIndex/$shardTotal resolved to 0 test classes" }
        return selected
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
        val candidates = discoverByReflection()
        val untaggedByName =
            candidates
                .filter { "IntegrationTest" in it.fqcn && "integration" !in it.classTags }
                .map { it.fqcn }
        assertThat(untaggedByName)
            .describedAs(
                "classes named *IntegrationTest* without @Tag(\"integration\") would be excluded by " +
                    "both -PunitOnly (filename exclude) and -PintegrationOnly (tag include)",
            )
            .isEmpty()

        val methodOnlyTagged =
            candidates
                .filter { "integration" in it.methodTags && "integration" !in it.classTags }
                .map { it.fqcn }
        assertThat(methodOnlyTagged)
            .describedAs("put @Tag(\"integration\") on the class, not only on individual methods")
            .isEmpty()
    }

    @Test
    fun `reflection discovery matches JUnit Platform top-level class discovery`() {
        val reflected = discoverByReflection().map { it.fqcn }.toSet()
        val plan = discoverJunitPlan()
        val junitClasses =
            plan.roots.flatMap { plan.getChildren(it) }
                .mapNotNull { (it.source.orElse(null) as? ClassSource)?.className }
                .toSet()

        assertThat(reflected)
            .describedAs("build.gradle.kts reflection discovery must match JUnit Platform discovery 1:1")
            .isEqualTo(junitClasses)
    }

    @Test
    fun `shard spec parser accepts valid specs and rejects malformed or out-of-range specs`() {
        assertThat(parseShardSpec("1/1")).isEqualTo(1 to 1)
        assertThat(parseShardSpec("1/4")).isEqualTo(1 to 4)
        assertThat(parseShardSpec("4/4")).isEqualTo(4 to 4)
        assertThat(parseShardSpec("2/2")).isEqualTo(2 to 2)
        assertThat(parseShardSpec("10/12")).isEqualTo(10 to 12)

        for (bad in listOf("", "0/4", "5/4", "1/0", "-1/4", "1/4/2", "abc", "1 / 4", "01/4")) {
            assertThatThrownBy { parseShardSpec(bad) }
                .describedAs("invalid spec '%s' must be rejected", bad)
                .isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    @Test
    fun `LPT shard partitioning is complete, disjoint, deterministic, balanced, and rejects empty shards`() {
        val synthetic =
            listOf(
                Candidate("com.example.AlphaTest", 50, emptySet(), emptySet()),
                Candidate("com.example.BetaTest", 35, emptySet(), emptySet()),
                Candidate("com.example.GammaTest", 22, emptySet(), emptySet()),
                Candidate("com.example.DeltaTest", 15, emptySet(), emptySet()),
                Candidate("com.example.EpsilonTest", 10, emptySet(), emptySet()),
                Candidate("com.example.ZetaTest", 4, emptySet(), emptySet()),
                Candidate("com.example.EtaTest", 1, emptySet(), emptySet()),
            )
        for (total in listOf(1, 2, 3, 4, 7)) {
            val shards = (1..total).map { idx -> partitionLpt(synthetic, idx, total) }
            val reversed = (1..total).map { idx -> partitionLpt(synthetic.reversed(), idx, total) }
            assertThat(shards).describedAs("order-independent for %d shards", total).isEqualTo(reversed)
            val all = shards.flatten()
            assertThat(all.map { it.fqcn }).containsExactlyInAnyOrderElementsOf(synthetic.map { it.fqcn })
            assertThat(all.map { it.fqcn }.toSet()).hasSize(synthetic.size)
        }
        assertThatThrownBy { partitionLpt(synthetic.take(2), 3, 3) }
            .describedAs("empty shard must fail closed")
            .isInstanceOf(IllegalArgumentException::class.java)

        // Verify the real compiled integration and hoglite suites partition cleanly.
        val allCandidates = discoverByReflection()
        val integrationCandidates = allCandidates.filter { "integration" in it.classTags }
        val integrationShards = (1..4).map { idx -> partitionLpt(integrationCandidates, idx, 4) }
        assertThat(integrationShards).allSatisfy { assertThat(it).isNotEmpty() }
        assertThat(integrationShards.flatten().map { it.fqcn })
            .containsExactlyInAnyOrderElementsOf(integrationCandidates.map { it.fqcn })

        val hogliteCandidates =
            allCandidates.filter {
                it.fqcn.startsWith("com.posthog.hoglake.hoglite.") && it.fqcn.endsWith("IntegrationTest")
            }
        assertThat(hogliteCandidates).isNotEmpty()
        val hogliteShards = (1..2).map { idx -> partitionLpt(hogliteCandidates, idx, 2) }
        assertThat(hogliteShards).allSatisfy { assertThat(it).isNotEmpty() }
        assertThat(hogliteShards.flatten().map { it.fqcn })
            .containsExactlyInAnyOrderElementsOf(hogliteCandidates.map { it.fqcn })

        // Verify weighted server-integration partitioning (down-weighting skipped Hoglite
        // classes when HOGLITE_BINARY is unset and boosting heavy Postgres scale/cost classes).
        val weightedIntegration =
            integrationCandidates.map { c ->
                val simple = c.fqcn.substringAfterLast('.')
                val w =
                    when {
                        c.fqcn.startsWith("com.posthog.hoglake.hoglite.") ->
                            if ("Parity" in simple) maxOf(1, c.weight / 2) else 1
                        simple.endsWith("Measurement") ||
                            simple.endsWith("ScaleIntegrationTest") ||
                            simple.endsWith("CostIntegrationTest") ||
                            simple.endsWith("PropertyTest") ||
                            simple.endsWith("TortureTest") -> maxOf(c.weight, 60)
                        else -> c.weight
                    }
                c.copy(weight = w)
            }
        val weightedShards = (1..4).map { idx -> partitionLpt(weightedIntegration, idx, 4) }
        assertThat(weightedShards).allSatisfy { assertThat(it).isNotEmpty() }
        assertThat(weightedShards.flatten().map { it.fqcn })
            .containsExactlyInAnyOrderElementsOf(integrationCandidates.map { it.fqcn })
        val heavyPerShard =
            weightedShards.map { shard ->
                shard.count {
                    val s = it.fqcn.substringAfterLast('.')
                    !it.fqcn.startsWith("com.posthog.hoglake.hoglite.") &&
                        (
                            s.endsWith("Measurement") ||
                                s.endsWith("ScaleIntegrationTest") ||
                                s.endsWith("CostIntegrationTest") ||
                                s.endsWith("PropertyTest") ||
                                s.endsWith("TortureTest")
                        )
                }
            }
        assertThat(heavyPerShard.max() - heavyPerShard.min())
            .describedAs("heavy integration classes must be spread across shards, got %s", heavyPerShard)
            .isLessThanOrEqualTo(2)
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
                .contains("""$expectedCommandFragment""")
                .contains("""-PtestShard="${'$'}{SHARD}/${shards.size}"""")
            assertThat(section)
                .describedAs("$jobName concurrency group must include matrix.shard so shards do not cancel each other")
                .contains("group: $jobName-\${{ github.ref }}-\${{ matrix.shard }}")
        }

        verifyShardedJob("server-integration", "-PintegrationOnly")
        verifyShardedJob("hoglite-live", "ci/check-hoglite-live.sh")
    }
}
