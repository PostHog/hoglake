package com.posthog.hoglake.compaction

import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.hydrator.ObjectStore
import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.CompactionResult
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.NullOrder
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.SortDirection
import com.posthog.hoglake.model.SortFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.MaintenanceSummarySampler
import com.posthog.hoglake.testing.PgTestSupport
import com.posthog.hoglake.testing.TestImages
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.io.LocalOutputFile
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Types
import org.assertj.core.api.Assertions.assertThat
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.testcontainers.containers.MinIOContainer
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Bucket claims: N planners on one catalog probe disjoint buckets.
 *
 * gigahog-prod-us, 2026-10-21, after the maintenance Deployment went
 * from 2 to 8 replicas: six millpond-prod-us sweeps started within two
 * seconds with identical `buckets_considered 123 / candidates_fetched
 * 50,029` and `claimed_elsewhere` 0, 64, 128, 192, 256, 320 — each pod,
 * in turn under the catalog planning lock, probed the same buckets and
 * discarded its predecessors' groups only AFTER reading their candidate
 * rows. The group claims made execution disjoint; planning was repeated
 * nine times. `CompactionService.planAndClaim` now also claims every
 * bucket whose groups it claimed in full, and `fetchCandidates` skips a
 * live bucket claim before probing.
 *
 * Two `CompactionService` instances with different planner identities
 * stand in for two pods. The first is held inside its first rewrite
 * (the `beforeRewrite` seam) with its whole queue claimed, which is the
 * window in which a sibling's plan used to re-probe everything.
 *
 * Real parquet in MinIO, because the claims are released by a group
 * SETTLING, and only a real rewrite settles one.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CompactionBucketClaimIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val commits = CommitService(db.jdbi)
    private val alter = AlterService(db.jdbi)
    private val counter = AtomicInteger(0)

    private val cfg =
        CompactionConfig(targetBytes = 1L shl 20, minInputFiles = 2, maxGroupsPerRun = 10, parallelGroups = 1)

    private companion object {
        const val BUCKET = "hoglake-bucket-claims-test"
        val DAYS = listOf("2026-10-01", "2026-10-02", "2026-10-03", "2026-10-04")

        val minio: MinIOContainer by lazy { TestImages.minio().also { it.start() } }

        val store: ObjectStore by lazy {
            ObjectStore(
                endpoint = minio.s3URL,
                region = "us-east-1",
                accessKey = minio.userName,
                secretKey = minio.password,
                pathStyle = true,
            ).also { it.createBucket(BUCKET) }
        }
    }

    @AfterAll
    fun tearDown() = db.close()

    private val schema: MessageType =
        Types.buildMessage()
            .addField(Types.required(PrimitiveTypeName.INT64).id(1).named("id"))
            .addField(
                Types.optional(PrimitiveTypeName.BINARY)
                    .`as`(LogicalTypeAnnotation.stringType()).id(2).named("day"),
            )
            .named("t")

    private fun parquet(
        ids: LongRange,
        day: String,
    ): ByteArray {
        val tmp = Files.createTempFile("bucket-claims", ".parquet")
        try {
            Files.delete(tmp)
            val factory = SimpleGroupFactory(schema)
            ExampleParquetWriter.builder(LocalOutputFile(tmp))
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
                .use { w ->
                    for (id in ids) w.write(factory.newGroup().append("id", id).append("day", day))
                }
            return Files.readAllBytes(tmp)
        } finally {
            Files.deleteIfExists(tmp)
        }
    }

    private fun head(cat: String): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery("SELECT last_snapshot_id FROM hog_catalog WHERE name = :n")
                .bind("n", cat).mapTo(Long::class.java).one()
        }

    /**
     * [count] files of [rows] rows each in partition [day], one commit.
     * Every file of a day holds the SAME rows, so the files are the same
     * size and the candidate fetch's (size, id) order is id order — which
     * is what lets a test say which files a cut plan saw.
     */
    private fun append(
        cat: String,
        day: String,
        count: Int,
        rows: Int = 3,
    ) {
        val regs =
            (0 until count).map { i ->
                val path = "s3://$BUCKET/$cat/$day-$i.parquet"
                val bytes = parquet(0L until rows.toLong(), day)
                store.put(path, bytes)
                FileRegistration(path, rows.toLong(), bytes.size.toLong(), partitionValues = listOf(day))
            }
        commits.commit(
            cat,
            CommitRequest(readSnapshot = head(cat), appends = listOf(TableAppend("ns", "t", regs))),
        )
    }

    /**
     * A day-partitioned table with [filesPerDay] three-row files in each
     * of [days] — or the files [layout] names, `day -> (files, rows per
     * file)` — and a published sample.
     */
    private fun fixture(
        days: List<String> = DAYS,
        filesPerDay: Int = 3,
        layout: Map<String, Pair<Int, Int>> = days.associateWith { filesPerDay to 3 },
    ): String {
        val cat = "bucket-claims-${counter.incrementAndGet()}"
        catalogs.createCatalog(cat, "s3://$BUCKET/$cat")
        catalogs.createNamespace(cat, "ns")
        catalogs.createTable(cat, "ns", "t", listOf(ColumnDef("id", ColType.LONG), ColumnDef("day", ColType.STRING)))
        alter.alterTable(
            cat,
            "ns",
            "t",
            listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(2, Transform.IDENTITY)))),
        )
        for ((day, shape) in layout) append(cat, day, shape.first, shape.second)
        val sampler = MaintenanceSummarySampler(db.jdbi, cfg.targetBytes, cfg.minInputFiles, cfg.maxInputFiles, 3600)
        var steps = 0
        while (sampler.runOnce(10_000)) check(++steps < 1_000)
        return cat
    }

    private fun ids(cat: String): Pair<Long, Long> =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT DISTINCT c.catalog_id, f.table_id FROM hog_catalog c
                JOIN hog_data_file f ON f.catalog_id = c.catalog_id
                WHERE c.name = :n
                """,
            ).bind("n", cat).map { rs, _ -> rs.getLong(1) to rs.getLong(2) }.one()
        }

    /** The live bucket-claim rows of [cat], by key. */
    private fun bucketClaims(cat: String): List<String> =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT cc.group_key FROM hog_compaction_claim cc
                JOIN hog_catalog c ON c.catalog_id = cc.catalog_id
                WHERE c.name = :n AND starts_with(cc.group_key, 'bucket:') AND cc.expires_at > now()
                """,
            ).bind("n", cat).mapTo(String::class.java).list()
        }

    private fun liveByDay(cat: String): Map<String, Int> =
        catalogs.listFiles(cat, "ns", "t")
            .groupingBy { f -> f.partitionValues!!.single()!! }
            .eachCount()

    /** The table's one partition spec id, as the planner's bucket carries it. */
    private fun specId(cat: String): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT DISTINCT f.spec_id FROM hog_data_file f
                JOIN hog_catalog c ON c.catalog_id = f.catalog_id
                WHERE c.name = :n
                """,
            ).bind("n", cat).mapTo(Long::class.java).one()
        }

    private fun bucketKey(
        cat: String,
        day: String,
    ) = CompactionClaimRepo.bucketKey(specId(cat), listOf(day))

    /**
     * Run [first] on another thread and hold it inside its first rewrite,
     * so its plan's claims are all live; run [during] in that window, then
     * let [first] finish.
     */
    private fun <T> whileHeld(
        first: CompactionService,
        cat: String,
        firstCfg: CompactionConfig,
        during: () -> T,
    ): Pair<CompactionResult, T> {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        first.beforeRewrite = {
            entered.countDown()
            check(release.await(60, TimeUnit.SECONDS))
        }
        val pool = Executors.newSingleThreadExecutor()
        try {
            val run = pool.submit<CompactionResult> { first.runOnce(cat, firstCfg) }
            assertThat(entered.await(60, TimeUnit.SECONDS)).describedAs("the first run reached a rewrite").isTrue()
            val seen = during()
            release.countDown()
            return run.get(120, TimeUnit.SECONDS) to seen
        } finally {
            release.countDown()
            pool.shutdownNow()
        }
    }

    @Test
    fun `a second planner skips every bucket the first probed and claimed, before probing it`() {
        val cat = fixture()
        val podA = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val podB = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-b")

        val (first, second) =
            whileHeld(podA, cat, cfg) {
                // Every bucket packed into one group and the first run
                // claimed all four, so all four carry a bucket claim.
                assertThat(bucketClaims(cat))
                    .containsExactlyInAnyOrderElementsOf(DAYS.map { bucketKey(cat, it) })
                podB.runOnce(cat, cfg)
            }

        // MUTATION: drop the pre-probe filter's `continue` in
        // `fetchCandidates` (or never call `withBucketClaims`) and this
        // reds the way prod-us did: the second plan probes all four
        // buckets (`bucketsConsidered` 4), reads their twelve candidate
        // rows, and drops the first run's four groups after the probe
        // (`claimedElsewhere` 4, `bucketsSkippedClaimed` 0).
        assertThat(second.bucketsSkippedClaimed).isEqualTo(DAYS.size.toLong())
        assertThat(second.claimedElsewhere).isZero()
        assertThat(second.bucketsConsidered).isZero()
        assertThat(second.candidatesFetched).isZero()
        assertThat(second.groupsCompacted).isZero()

        assertThat(first.groupsCompacted).isEqualTo(DAYS.size.toLong())
        assertThat(first.failedGroups).isZero()
        assertThat(first.bucketsSkippedClaimed).isZero()
        assertThat(liveByDay(cat)).isEqualTo(DAYS.associateWith { 1 })
        // MUTATION: drop `settleBucketClaim(item)` from `executeGroup`'s
        // finally and the four markers outlive the sweep that held them,
        // for a full claim lease.
        assertThat(bucketClaims(cat)).describedAs("released as each bucket's last group settled").isEmpty()
    }

    @Test
    fun `a released bucket claim is probed again`() {
        val cat = fixture()
        val podA = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val podB = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-b")
        assertThat(podA.runOnce(cat, cfg).groupsCompacted).isEqualTo(DAYS.size.toLong())

        // The sample is a generation old, so it still offers all four
        // buckets; each holds one output now and packs into nothing. What
        // this pins is that the second planner PROBES them rather than
        // skipping on a claim the first run settled.
        val plan = podB.planTable(cat, "ns", "t", cfg)
        assertThat(plan.bucketsSkippedClaimed).isZero()
        assertThat(plan.bucketsConsidered).isEqualTo(DAYS.size.toLong())
        assertThat(plan.groups).isEmpty()
    }

    @Test
    fun `a live bucket claim is skipped and an expired one is probed`() {
        val cat = fixture(days = listOf("2026-10-01"))
        val (catalogId, tableId) = ids(cat)
        val svc = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val other = UUID.randomUUID()
        db.jdbi.useHandleUnchecked { h ->
            assertThat(
                CompactionClaimRepo.acquire(
                    h,
                    catalogId,
                    tableId,
                    bucketKey(cat, "2026-10-01"),
                    emptyList(),
                    other,
                    3600,
                ),
            ).isTrue()
        }
        val held = svc.planTable(cat, "ns", "t", cfg)
        assertThat(held.bucketsSkippedClaimed).isEqualTo(1)
        assertThat(held.bucketsConsidered).isZero()
        assertThat(held.groups).isEmpty()

        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_compaction_claim SET expires_at = now() - interval '1 second' " +
                    "WHERE catalog_id = ? AND table_id = ?",
                catalogId,
                tableId,
            )
        }
        // MUTATION: drop `AND expires_at > now()` from
        // `CompactionClaimRepo.LIVE_BUCKET_CLAIMS_SQL` and an expired
        // marker — a pod killed mid-sweep — hides its bucket until the
        // next sweep's purge, where it must hide it for no time at all.
        val expired = svc.planTable(cat, "ns", "t", cfg)
        assertThat(expired.bucketsSkippedClaimed).isZero()
        assertThat(expired.bucketsConsidered).isEqualTo(1)
        assertThat(expired.groups).hasSize(1)

        // And claims off means no filter: the same live marker is
        // ignored, as `liveBucketClaims` documents.
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_compaction_claim SET expires_at = now() + interval '1 hour' " +
                    "WHERE catalog_id = ? AND table_id = ?",
                catalogId,
                tableId,
            )
        }
        val off = svc.planTable(cat, "ns", "t", cfg.copy(claimsEnabled = false))
        assertThat(off.bucketsSkippedClaimed).isZero()
        assertThat(off.groups).hasSize(1)
    }

    @Test
    fun `a bucket with a group left unclaimed is not hidden from the sibling`() {
        // Two groups in ONE bucket (fan-in pinned to 3, six files), and a
        // first run with room for one. Its bucket is not fully claimed,
        // so it takes no bucket claim, and the sibling probes the bucket,
        // drops the held group by overlap and compacts the other.
        val cat = fixture(days = listOf("2026-10-01"), filesPerDay = 6)
        val narrow = cfg.copy(maxInputFiles = 3, maxFanIn = 3, minInputFiles = 2)
        val podA = CompactionService(db.jdbi, store, narrow, plannerIdentity = "maintenance-a")
        val podB = CompactionService(db.jdbi, store, narrow, plannerIdentity = "maintenance-b")
        val (first, second) =
            whileHeld(podA, cat, narrow.copy(maxGroupsPerRun = 1)) {
                assertThat(bucketClaims(cat)).isEmpty()
                podB.runOnce(cat, narrow)
            }
        // MUTATION: drop `mine.size != free[bucket]` from
        // `withBucketClaims` and the bucket is claimed after its first
        // group: the sibling skips it (`bucketsSkippedClaimed` 1) and the
        // second group waits a whole sweep for nobody.
        assertThat(second.bucketsSkippedClaimed).isZero()
        assertThat(second.claimedElsewhere).isEqualTo(1)
        assertThat(second.groupsCompacted).isEqualTo(1)
        assertThat(first.groupsCompacted).isEqualTo(1)
        assertThat(liveByDay(cat)).isEqualTo(mapOf("2026-10-01" to 2))
    }

    @Test
    fun `only buckets whose groups were claimed are marked, so the sibling takes the rest`() {
        // Two buckets of one group each, a first run with room for one:
        // the bucket it claimed is marked, the other — probed in full,
        // but its group never claimed — is not.
        val days = listOf("2026-10-01", "2026-10-02")
        val cat = fixture(days = days)
        val podA = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val podB = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-b")
        val (first, second) =
            whileHeld(podA, cat, cfg.copy(maxGroupsPerRun = 1)) {
                assertThat(bucketClaims(cat)).hasSize(1)
                podB.runOnce(cat, cfg)
            }
        // MUTATION: take a bucket claim for every probed (`markable`)
        // bucket instead of only the buckets whose groups this plan
        // claimed, and the sibling skips both: `bucketsSkippedClaimed` 2,
        // nothing compacted.
        assertThat(second.bucketsSkippedClaimed).isEqualTo(1)
        assertThat(second.claimedElsewhere).isZero()
        assertThat(second.groupsCompacted).isEqualTo(1)
        assertThat(first.groupsCompacted).isEqualTo(1)
        assertThat(liveByDay(cat)).isEqualTo(days.associateWith { 1 })
        assertThat(bucketClaims(cat)).isEmpty()
    }

    @Test
    fun `a bucket the candidate budget cut is not claimed, so the sibling reads past the cut`() {
        // A candidate budget of 4 rows. Bucket `x` (two one-row files, the
        // smaller bytes per file, so first in value order) takes 2 of it;
        // bucket `y` (six files) is probed with room for 2, CUT there, and
        // packs one group of 2 from the rows it saw. The first run claims
        // both groups — every free group of both buckets — but only `x`
        // was probed in full. A claim on `y` would hide four files the
        // first run never read from a sibling that, skipping `x`, comes
        // to `y` with the whole budget.
        val cat = fixture(layout = mapOf("x" to (2 to 1), "y" to (6 to 3)))
        val cut = cfg.copy(maxInputFiles = 2, maxFanIn = 2, candidateHeadroom = 1, maxCandidates = 4)
        // Null identities: both start at the head, so `x` comes first —
        // probed by the first run, skipped by the second before the
        // budget check can end its loop on `y`.
        val podA = CompactionService(db.jdbi, store, cut)
        val podB = CompactionService(db.jdbi, store, cut)
        val (first, second) =
            whileHeld(podA, cat, cut) {
                assertThat(bucketClaims(cat)).containsExactly(bucketKey(cat, "x"))
                podB.runOnce(cat, cut)
            }
        // MUTATION: drop `bucket !in markable` from `withBucketClaims`
        // and `y` is claimed too: the sibling skips both buckets
        // (`bucketsSkippedClaimed` 2) and the files past the cut wait for
        // the first run to settle.
        assertThat(first.candidatesTruncated).isEqualTo(1)
        assertThat(second.bucketsSkippedClaimed).isEqualTo(1)
        assertThat(second.claimedElsewhere).describedAs("y's first group, held by the first run").isEqualTo(1)
        assertThat(second.groupsCompacted).describedAs("y's next two files, past the first run's cut").isEqualTo(1)
        assertThat(first.groupsCompacted).isEqualTo(2)
    }

    @Test
    fun `a planner blocked inside its probe does not hold up a sibling's plan and claims`() {
        // #418: the planning lock was held across every probe, so one pod
        // inside a 15 s probe made every sibling queue on
        // `pg_advisory_lock` and hit its own 15 s bound there (38 of 40
        // millpond-prod-us sweeps, 2026-10-22). Pod A is held inside its
        // probe transaction — snapshot taken, before any bucket — while
        // pod B plans, claims and compacts the whole table.
        val cat = fixture()
        val podA = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val podB = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-b")
        val inProbe = CountDownLatch(1)
        val release = CountDownLatch(1)
        podA.beforeFetch = { h ->
            // Pin phase (a)'s REPEATABLE READ snapshot before B runs, so A
            // plans the table as it was: B's groups, B's files.
            h.createQuery("SELECT 1").mapTo(Int::class.java).one()
            inProbe.countDown()
            // Busy, not idle, as a probe is: a statement every 100 ms keeps
            // the suite's 2 s idle-in-transaction guard off A's connection
            // however long B takes.
            var waited = 0
            while (!release.await(100, TimeUnit.MILLISECONDS)) {
                h.createQuery("SELECT 1").mapTo(Int::class.java).one()
                check(++waited < 600)
            }
        }
        val pool = Executors.newFixedThreadPool(2)
        try {
            val a = pool.submit<CompactionResult> { podA.runOnce(cat, cfg) }
            assertThat(inProbe.await(60, TimeUnit.SECONDS)).isTrue()
            val started = System.nanoTime()
            // MUTATION: take the planning lock before `planSnapshot` again
            // (as 1.4.1 did) and B waits on it for its 15 s lock_timeout
            // and fails: this get times out, or B throws.
            val second = pool.submit<CompactionResult> { podB.runOnce(cat, cfg) }.get(10, TimeUnit.SECONDS)
            val waitedMs = (System.nanoTime() - started) / 1_000_000
            assertThat(second.groupsCompacted).isEqualTo(DAYS.size.toLong())
            assertThat(second.claimedElsewhere).isZero()
            assertThat(second.bucketsSkippedClaimed).isZero()
            assertThat(waitedMs).describedAs("B planned and compacted without A's probe in its way").isLessThan(10_000)
            release.countDown()
            val first = a.get(60, TimeUnit.SECONDS)
            // A's snapshot predates B's markers, so A probes all four
            // buckets and packs B's groups again; B's committed claims are
            // still live (shortened, not deleted), so every one is dropped
            // as claimed elsewhere and nothing is rewritten twice.
            assertThat(first.bucketsSkippedClaimed).isZero()
            assertThat(first.bucketsConsidered).isEqualTo(DAYS.size.toLong())
            assertThat(first.claimedElsewhere).isEqualTo(DAYS.size.toLong())
            assertThat(first.groupsCompacted).isZero()
            assertThat(first.skippedConflicts).isZero()
            assertThat(first.failedGroups).isZero()
        } finally {
            release.countDown()
            pool.shutdownNow()
        }
        assertThat(liveByDay(cat)).isEqualTo(DAYS.associateWith { 1 })
        assertThat(bucketClaims(cat)).isEmpty()
    }

    @Test
    fun `claims are re-read under the planning lock, so a sibling's claims since phase (c) are honoured`() {
        // The race the lock used to close by covering the probes: A has
        // planned (its phase (c) found nothing held) and not yet claimed;
        // one more file lands in the first day, and B plans with it and
        // claims every bucket — so B's group for that day has a DIFFERENT
        // key over three of A's four files. A's claim transaction must
        // drop all four of its groups by overlap, under the lock, before
        // inserting anything.
        val cat = fixture()
        val podA = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val podB = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-b")
        val planned = CountDownLatch(1)
        val resume = CountDownLatch(1)
        podA.beforeClaims = {
            planned.countDown()
            check(resume.await(60, TimeUnit.SECONDS))
        }
        val pool = Executors.newSingleThreadExecutor()
        try {
            val a = pool.submit<CompactionResult> { podA.runOnce(cat, cfg) }
            assertThat(planned.await(60, TimeUnit.SECONDS)).isTrue()
            append(cat, DAYS.first(), 1)
            val (second, first) =
                whileHeld(podB, cat, cfg) {
                    assertThat(bucketClaims(cat))
                        .containsExactlyInAnyOrderElementsOf(DAYS.map { bucketKey(cat, it) })
                    resume.countDown()
                    a.get(60, TimeUnit.SECONDS)
                }
            // MUTATION: drop the in-lock `liveClaimedFileIds` re-read from
            // `planAndClaim` and A claims the first day's group under its
            // own key (the other three collide on B's keys): A rewrites
            // three files B is rewriting (`groupsCompacted` 1,
            // `claimedElsewhere` 3), and one of the two loses at commit.
            assertThat(first.claimedElsewhere).isEqualTo(DAYS.size.toLong())
            assertThat(first.groupsCompacted).isZero()
            assertThat(first.skippedConflicts).isZero()
            assertThat(second.groupsCompacted).isEqualTo(DAYS.size.toLong())
            assertThat(second.skippedConflicts).isZero()
        } finally {
            resume.countDown()
            pool.shutdownNow()
        }
        assertThat(liveByDay(cat)).isEqualTo(DAYS.associateWith { 1 })
        assertThat(bucketClaims(cat)).isEmpty()
    }

    @Test
    fun `the planning lock is released only after the claims commit`() {
        // A sibling granted the lock must re-read with our claims VISIBLE,
        // or the in-lock re-read is not exact. A waiter is parked on the
        // lock while the claim transaction is between its last insert and
        // its commit; when it is granted the lock it counts the table's
        // live group claims on its own session.
        val cat = fixture()
        val (catalogId, tableId) = ids(cat)
        val pod = CompactionService(db.jdbi, store, cfg, plannerIdentity = "maintenance-a")
        val waiter = Executors.newSingleThreadExecutor()
        val seen = java.util.concurrent.atomic.AtomicReference<Future<Long>>()
        pod.beforeClaimCommit = {
            seen.set(
                waiter.submit<Long> {
                    db.jdbi.withHandleUnchecked { h ->
                        h.createQuery("SELECT pg_advisory_lock((:cls::bigint << 32) | (:id::bigint & 4294967295))")
                            .bind("cls", Locks.CATALOG_COMPACTION_PLAN_LOCK_CLASS).bind("id", catalogId)
                            .mapToMap().one()
                        try {
                            h.createQuery(
                                "SELECT count(*) FROM hog_compaction_claim WHERE catalog_id = :c AND table_id = :t " +
                                    "AND NOT starts_with(group_key, 'bucket:')",
                            ).bind("c", catalogId).bind("t", tableId).mapTo(Long::class.java).one()
                        } finally {
                            h.createQuery(
                                "SELECT pg_advisory_unlock((:cls::bigint << 32) | (:id::bigint & 4294967295))",
                            ).bind("cls", Locks.CATALOG_COMPACTION_PLAN_LOCK_CLASS).bind("id", catalogId)
                                .mapToMap().one()
                        }
                    }
                },
            )
            // Give the waiter time to block on the lock (or, under the
            // mutation, to be granted it before the commit and read).
            Thread.sleep(500)
        }
        try {
            val (run, _) = whileHeld(pod, cat, cfg) { }
            // MUTATION: release the lock inside the claim transaction,
            // before `beforeClaimCommit` (i.e. before the commit), and the
            // waiter reads 0 claims.
            assertThat(seen.get().get(30, TimeUnit.SECONDS))
                .describedAs("the waiter, granted the lock, sees every group claim committed")
                .isEqualTo(DAYS.size.toLong())
            assertThat(run.groupsCompacted).isEqualTo(DAYS.size.toLong())
        } finally {
            waiter.shutdownNow()
        }
    }

    /** Seconds until [key]'s claim row expires (negative once it has). */
    private fun leftSeconds(
        cat: String,
        key: String,
    ): Double =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT extract(epoch FROM cc.expires_at - now())::float8 FROM hog_compaction_claim cc
                JOIN hog_catalog c ON c.catalog_id = cc.catalog_id
                WHERE c.name = :n AND cc.group_key = :k
                """,
            ).bind("n", cat).bind("k", key).mapTo(Double::class.java).one()
        }

    /** Every GROUP claim row's seconds left. */
    private fun groupClaimsLeft(cat: String): List<Double> =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT extract(epoch FROM cc.expires_at - now())::float8 FROM hog_compaction_claim cc
                JOIN hog_catalog c ON c.catalog_id = cc.catalog_id
                WHERE c.name = :n AND NOT starts_with(cc.group_key, 'bucket:')
                """,
            ).bind("n", cat).mapTo(Double::class.java).list()
        }

    @Test
    fun `a bucket claim whose owner stops refreshing lapses on its short lease while its group claims live on`() {
        // The leak a deploy makes: a pod SIGTERMed mid-sweep is abandoned
        // by BackgroundLoops.close after 5 s and releases nothing. Here
        // the owner is held inside its only group's rewrite, so nothing
        // refreshes the claims after that group's pre-IO refresh — the
        // same state, from the claim table's point of view. TWO buckets:
        // the held group's and one whose group is still QUEUED. The held
        // group's pre-IO refresh renewed both, once, to the short lease;
        // nothing renews them after it.
        val cat = fixture(days = listOf("2026-10-01", "2026-10-02"))
        val short = cfg.copy(bucketClaimTtlSeconds = 2)
        val owner = CompactionService(db.jdbi, store, short, plannerIdentity = "maintenance-a")
        val sibling = CompactionService(db.jdbi, store, short, plannerIdentity = "maintenance-b")
        val (_, plans) =
            whileHeld(owner, cat, short) {
                val held = sibling.planTable(cat, "ns", "t", short)
                Thread.sleep(3_000)
                held to sibling.planTable(cat, "ns", "t", short)
            }
        val (held, lapsed) = plans
        assertThat(held.bucketsSkippedClaimed).isEqualTo(2)
        // MUTATION: renew bucket claims on `cfg.claimTtlSeconds` in
        // `refreshClaim` (the hour-long group lease) and both buckets are
        // still skipped here — hidden for an hour after their owner died.
        // (The lease the claim is TAKEN with is overwritten by the first
        // group's refresh moments later, so it only matters for a pod
        // killed between the claim transaction and that refresh; no test
        // reaches that window.)
        assertThat(lapsed.bucketsSkippedClaimed).describedAs("the marker lapsed after its 2 s lease").isZero()
        assertThat(lapsed.bucketsConsidered).isEqualTo(2)
        // The group claim is still live, so the probe finds the held group
        // by overlap: the pre-marker behaviour, not a duplicate rewrite.
        assertThat(lapsed.claimedGroups).isEqualTo(2)
        assertThat(lapsed.groups).isEmpty()
    }

    /** Seconds left on every bucket-claim row of [cat], expired ones included. */
    private fun bucketClaimsLeft(cat: String): List<Double> =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                """
                SELECT extract(epoch FROM cc.expires_at - now())::float8 FROM hog_compaction_claim cc
                JOIN hog_catalog c ON c.catalog_id = cc.catalog_id
                WHERE c.name = :n AND starts_with(cc.group_key, 'bucket:')
                """,
            ).bind("n", cat).mapTo(Double::class.java).list()
        }

    @Test
    fun `every group's pre-IO refresh renews all the plan's outstanding bucket claims, queued ones included`() {
        // Three buckets of one group each and a 6 s bucket lease. The
        // first group's rewrite is held 3.5 s, so the SECOND group's
        // refresh runs ~3.5 s after the claims were taken; the claims are
        // read ~7 s in, inside the second rewrite — past the unrenewed
        // expiry (~6 s), inside the renewed one (~9.5 s). The first
        // bucket's claim is gone (its only group settled); the second's
        // is renewed by its own group's refresh; the THIRD's group is
        // still queued, so only the second group's refresh renewing
        // every outstanding claim of the plan keeps it.
        val cat = fixture(days = listOf("2026-10-01", "2026-10-02", "2026-10-03"), filesPerDay = 2)
        val short = cfg.copy(bucketClaimTtlSeconds = 6)
        val owner = CompactionService(db.jdbi, store, short, plannerIdentity = "maintenance-a")
        val rewrites = AtomicInteger(0)
        val inSecond = CountDownLatch(1)
        val release = CountDownLatch(1)
        owner.beforeRewrite = {
            when (rewrites.incrementAndGet()) {
                1 -> Thread.sleep(3_500)
                2 -> {
                    inSecond.countDown()
                    check(release.await(60, TimeUnit.SECONDS))
                }
                else -> {}
            }
        }
        val pool = Executors.newSingleThreadExecutor()
        try {
            val run = pool.submit<CompactionResult> { owner.runOnce(cat, short) }
            assertThat(inSecond.await(60, TimeUnit.SECONDS)).isTrue()
            Thread.sleep(3_500)
            // MUTATION: renew only the group's own bucket (pass
            // `listOfNotNull(item.bucketClaim?.key)` to `refreshClaim`) and
            // the queued bucket's claim expired ~1 s ago, mid-sweep; pass
            // no keys at all and both have.
            val left = bucketClaimsLeft(cat)
            assertThat(left).describedAs("the in-flight bucket's and the queued bucket's").hasSize(2)
            assertThat(left)
                .describedAs("all renewed by the second group's refresh: %s", left)
                .allMatch { it > 0.0 && it <= 6.0 }
            // The in-flight group's claim is on the hour; the first,
            // committed, group's is on the committed lease.
            assertThat(groupClaimsLeft(cat).max()).isGreaterThan(3_000.0)
            release.countDown()
            assertThat(run.get(120, TimeUnit.SECONDS).groupsCompacted).isEqualTo(3)
        } finally {
            release.countDown()
            pool.shutdownNow()
        }
        assertThat(bucketClaims(cat)).isEmpty()
    }

    @Test
    fun `the refresh renews our live bucket claim, never revives an expired one, and answers for the group`() {
        val cat = fixture(days = listOf("2026-10-01"))
        val (catalogId, tableId) = ids(cat)
        val me = UUID.randomUUID()
        val bucket = bucketKey(cat, "2026-10-01")
        db.jdbi.useHandleUnchecked { h ->
            assertThat(CompactionClaimRepo.acquire(h, catalogId, tableId, "g", listOf(1L), me, 5)).isTrue()
            assertThat(CompactionClaimRepo.acquire(h, catalogId, tableId, bucket, emptyList(), me, 5)).isTrue()
            assertThat(
                CompactionClaimRepo.refresh(
                    h,
                    catalogId,
                    tableId,
                    "g",
                    me,
                    3600,
                    bucketKeys = listOf(bucket),
                    bucketTtlSeconds = 600,
                ),
            ).isTrue()
        }
        assertThat(leftSeconds(cat, "g")).isGreaterThan(3_500.0)
        assertThat(leftSeconds(cat, bucket)).describedAs("its own lease, not the group's").isBetween(500.0, 600.0)

        // Expired: a sibling may already have planned the bucket as free.
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_compaction_claim SET expires_at = now() - interval '1 second' WHERE group_key = ?",
                bucket,
            )
            assertThat(
                CompactionClaimRepo.refresh(
                    h,
                    catalogId,
                    tableId,
                    "g",
                    me,
                    3600,
                    bucketKeys = listOf(bucket),
                    bucketTtlSeconds = 600,
                ),
            ).describedAs("the group's answer, unaffected by the bucket row").isTrue()
        }
        // MUTATION: drop `AND expires_at > now()` from the refresh and an
        // expired bucket claim comes back to life over a sibling's plan.
        assertThat(leftSeconds(cat, bucket)).isLessThan(0.0)

        // A LOST group claim — expired, then taken over by another run —
        // answers false, and does not renew the live bucket claim beside
        // it: a run that lost its lease is not working this queue.
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_compaction_claim SET expires_at = now() + interval '60 seconds' WHERE group_key = ?",
                bucket,
            )
            h.execute("UPDATE hog_compaction_claim SET expires_at = now() - interval '1 second' WHERE group_key = 'g'")
            assertThat(
                CompactionClaimRepo.refresh(
                    h,
                    catalogId,
                    tableId,
                    "g",
                    me,
                    3600,
                    bucketKeys = listOf(bucket),
                    bucketTtlSeconds = 600,
                ),
            ).describedAs("expired group row").isFalse()
            assertThat(CompactionClaimRepo.acquire(h, catalogId, tableId, "g", listOf(1L), UUID.randomUUID(), 3600))
                .describedAs("taken over by another run")
                .isTrue()
        }
        // MUTATION: drop the `OR EXISTS (... g.group_key = :groupKey ...)`
        // gate from the refresh and the bucket claim is renewed to 600 s
        // by a run whose group lease is already gone.
        assertThat(leftSeconds(cat, bucket)).describedAs("not renewed by the lost group").isLessThanOrEqualTo(60.0)
        db.jdbi.useHandleUnchecked { h ->
            assertThat(
                CompactionClaimRepo.refresh(
                    h,
                    catalogId,
                    tableId,
                    "g",
                    me,
                    3600,
                    bucketKeys = listOf(bucket),
                    bucketTtlSeconds = 600,
                ),
            ).isFalse()
            h.execute("DELETE FROM hog_compaction_claim WHERE catalog_id = ?", catalogId)
        }
    }

    @Test
    fun `bucket probing stops at the free-group budget so pods stay on disjoint rotated slices`() {
        // Twelve buckets of three files each (36 total files, far below
        // candidateBudget = 1 x 2 x 64 = 128). Without a group-budget stop,
        // every pod probes all twelve buckets, discards its rotated slice,
        // and converges on the same top groups. With the stop, each pod
        // probes only `candidateHeadroom x maxGroupsPerRun = 2` buckets.
        val days = (1..12).map { "2026-10-%02d".format(it) }
        val cat = fixture(days = days, filesPerDay = 3)
        val bounded =
            cfg.copy(
                maxGroupsPerRun = 2,
                candidateHeadroom = 1,
                maxInputFiles = 3,
                maxFanIn = 64,
                maxCandidates = 1_000,
            )
        val (catalogId, tableId) = ids(cat)
        val identityA = "maintenance-a"
        val startA = CompactionService.initialCursorOffset(identityA, catalogId, tableId, days.size)
        val sliceA = setOf(startA, (startA + 1) % days.size)
        val identityB =
            generateSequence(1) { it + 1 }
                .map { "maintenance-b-$it" }
                .first { id ->
                    val startB = CompactionService.initialCursorOffset(id, catalogId, tableId, days.size)
                    startB !in sliceA && (startB + 1) % days.size !in sliceA
                }
        val podA = CompactionService(db.jdbi, store, bounded, plannerIdentity = identityA)
        val podB = CompactionService(db.jdbi, store, bounded, plannerIdentity = identityB)

        val (first, second) =
            whileHeld(podA, cat, bounded) {
                podB.runOnce(cat, bounded)
            }

        assertThat(first.bucketsConsidered)
            .describedAs("pod A stops once its rotated slice fills the free-group budget")
            .isEqualTo(2)
        assertThat(first.candidatesTruncated).isEqualTo(1)
        assertThat(first.groupsCompacted).isEqualTo(2)

        assertThat(second.bucketsConsidered)
            .describedAs("pod B stops at the same free-group budget instead of probing the whole table")
            .isEqualTo(2)
        assertThat(second.bucketsSkippedClaimed)
            .describedAs("pod B started on a disjoint rotated slice and did not hit pod A's bucket claims")
            .isZero()
        assertThat(second.candidatesTruncated).isEqualTo(1)
        assertThat(second.claimedElsewhere).isZero()
        assertThat(second.groupsCompacted).isEqualTo(2)
    }

    @Test
    fun `already-claimed groups do not exhaust the free-group budget`() {
        // Three buckets of one group each; bucket 0 has a live GROUP claim
        // (no bucket claim, simulating a partially claimed multi-group
        // bucket or a live group claim without a bucket marker). With
        // groupBudget = 1, probing bucket 0 yields 0 FREE groups, so the
        // execution sweep must continue to bucket 1 and stop before bucket 2.
        val days = listOf("2026-10-01", "2026-10-02", "2026-10-03")
        val cat = fixture(days = days, filesPerDay = 3)
        val bounded =
            cfg.copy(
                maxGroupsPerRun = 1,
                candidateHeadroom = 1,
                maxInputFiles = 3,
                maxFanIn = 64,
                maxCandidates = 1_000,
            )
        val (catalogId, tableId) = ids(cat)
        val probe = CompactionService(db.jdbi, store, bounded)
        val initial = probe.planTable(cat, "ns", "t", bounded)
        assertThat(initial.groups)
            .describedAs("metadata preview is unbounded by groupBudget")
            .hasSize(3)
        val firstGroup = initial.groups.first { it.partitionValues == listOf("2026-10-01") }
        db.jdbi.useHandleUnchecked { h ->
            assertThat(
                CompactionClaimRepo.acquire(
                    h,
                    catalogId,
                    tableId,
                    CompactionClaimRepo.groupKey(firstGroup),
                    firstGroup.files.map { it.dataFileId },
                    UUID.randomUUID(),
                    3600,
                ),
            ).isTrue()
        }

        val sibling = CompactionService(db.jdbi, store, bounded)
        val result = sibling.runOnce(cat, bounded)
        assertThat(result.bucketsConsidered)
            .describedAs("probed past the claimed bucket to find a free group, then stopped before bucket 2")
            .isEqualTo(2)
        assertThat(result.candidatesTruncated).isEqualTo(1)
        assertThat(result.claimedElsewhere).isEqualTo(1)
        assertThat(result.groupsCompacted).isEqualTo(1)
    }

    @Test
    fun `budget-refused groups do not exhaust the free-group budget`() {
        // Three buckets on a sorted table under a 1,000-row sort chunk
        // (2 columns + _hog_row_id = 3 nodes -> 576 B/row):
        //  - 2026-10-01 has 20 files x 60 rows = 1,200 rows (> 1,000-row chunk
        //    -> spills) with smaller bytes/file (sorts FIRST) and highest
        //    total registered bytes, so `spillBytes` refuses it in metadata.
        //  - 2026-10-02 and 2026-10-03 each have 2 files x 150 rows = 300 rows
        //    (<= 1,000-row chunk -> single-chunk in-memory sort, no spill)
        //    with larger bytes/file (sort 2nd and 3rd), admitted and rewritten.
        // With groupBudget = 1, probing 2026-10-01 yields 0 ADMISSIBLE groups,
        // so the sweep must continue to 2026-10-02 and stop before 2026-10-03.
        val cat =
            fixture(
                layout =
                    linkedMapOf(
                        "2026-10-01" to (20 to 60),
                        "2026-10-02" to (2 to 150),
                        "2026-10-03" to (2 to 150),
                    ),
            )
        alter.alterTable(
            cat,
            "ns",
            "t",
            listOf(AlterOp.SetSortOrder(listOf(SortFieldDef(1, SortDirection.ASC, NullOrder.NULLS_LAST)))),
        )
        val probe = CompactionService(db.jdbi, store, cfg)
        val wide =
            cfg.copy(
                maxGroupsPerRun = 1,
                candidateHeadroom = 1,
                maxInputFiles = 20,
                maxFanIn = 64,
                maxCandidates = 1_000,
            )
        // Measure exact registered sizes under the default heap (single chunk,
        // no refusals) before shrinking the sort chunk to 1,000 rows so day 1
        // (1,200 rows) must spill while day 2 and day 3 (300 rows) stay in one
        // chunk.
        val fullPlan = probe.planTable(cat, "ns", "t", wide)
        val day1 = fullPlan.groups.single { it.partitionValues == listOf("2026-10-01") }
        val day2 = fullPlan.groups.single { it.partitionValues == listOf("2026-10-02") }
        assertThat(day1.totalBytes / day1.files.size)
            .describedAs("day 1 has smaller bytes/file so sampledBuckets orders it first")
            .isLessThan(day2.totalBytes / day2.files.size)
        assertThat(day1.totalBytes).isGreaterThan(day2.totalBytes * 2)

        val bounded =
            wide.copy(
                sortedHeapBytes = CompactionConfig.SORTED_HEAP_BYTES_PER_NODE * 3L * 1_000L,
                spillBytes = day1.totalBytes - 1,
            )
        val preview = probe.planTable(cat, "ns", "t", bounded)
        assertThat(preview.spillRefusedGroups).isEqualTo(1)
        assertThat(preview.mergeRefusedGroups).isZero()
        assertThat(preview.groups).hasSize(2)

        val worker = CompactionService(db.jdbi, store, bounded)
        val result = worker.runOnce(cat, bounded)
        assertThat(result.bucketsConsidered)
            .describedAs("probed past the spill-refused bucket to find an admissible group, then stopped")
            .isEqualTo(2)
        assertThat(result.candidatesTruncated).isEqualTo(1)
        assertThat(result.spillBudgetExceeded).isEqualTo(1)
        assertThat(result.groupsCompacted).isEqualTo(1)
    }

    @Test
    fun `in-tx packing cap stops once run is full and keeps probing when underfilled`() {
        // Ten buckets of three files each (30 files total, well below
        // candidateBudget). With maxInTxPackRows = 6, phase (a) packs two
        // buckets (6 rows, 2 verified free groups) before bucket 3 hits the
        // cumulative cap:
        //  1) Room = 2 (headroom 3 -> groupBudget = 6): 2 verified >= 2, so the
        //     planner stops after bucket 3 instead of probing all ten buckets.
        //  2) Room = 4 (headroom 2 -> groupBudget = 8): 2 verified < 4, so the
        //     planner must probe past bucket 3 and fill all four slots.
        val days = (1..10).map { "2026-10-%02d".format(it) }
        val catFull = fixture(days = days, filesPerDay = 3)
        val fullCfg =
            cfg.copy(
                maxGroupsPerRun = 2,
                candidateHeadroom = 3,
                maxInputFiles = 3,
                maxFanIn = 64,
                maxCandidates = 1_000,
            )
        val fullWorker = CompactionService(db.jdbi, store, fullCfg)
        fullWorker.maxInTxPackRows = 6

        val fullResult = fullWorker.runOnce(catFull, fullCfg)
        assertThat(fullResult.bucketsConsidered)
            .describedAs("stopped at the packing cap with enough free work for the run instead of probing all 10")
            .isEqualTo(3)
        assertThat(fullResult.candidatesTruncated).isEqualTo(1)
        assertThat(fullResult.groupsCompacted).isEqualTo(2)

        val catUnderfilled = fixture(days = days, filesPerDay = 3)
        val underfilledCfg = fullCfg.copy(maxGroupsPerRun = 4, candidateHeadroom = 2)
        val underfilledWorker = CompactionService(db.jdbi, store, underfilledCfg)
        underfilledWorker.maxInTxPackRows = 6

        val underfilledResult = underfilledWorker.runOnce(catUnderfilled, underfilledCfg)
        assertThat(underfilledResult.bucketsConsidered)
            .describedAs("kept probing past bucket 3 because 2 verified groups cannot fill a 4-group run")
            .isGreaterThan(3)
        assertThat(underfilledResult.groupsCompacted).isEqualTo(4)
    }
}
