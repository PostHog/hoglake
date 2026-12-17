package com.posthog.hoglake.service

import com.posthog.hoglake.model.ChangeKind
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.persistence.CatalogRepo
import com.posthog.hoglake.persistence.CommitLockPath
import com.posthog.hoglake.persistence.Locks
import com.posthog.hoglake.persistence.NamespaceRepo
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * View lifecycle: create/get/list/drop as DDL commits with typed
 * view_created/view_dropped change rows, verbatim SQL storage, and
 * live-name uniqueness. Each test builds its own namespace so the
 * catalog timeline stays interpretable per test.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ViewServiceIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val views = ViewService(db.jdbi)

    private val cat = "view-cat"

    init {
        catalogs.createCatalog(cat, "s3://bucket/views") // S0
    }

    @AfterAll
    fun tearDown() = db.close()

    @Test
    fun `create get list drop lifecycle with typed change rows`() {
        catalogs.createNamespace(cat, "life")
        val headBefore = catalogs.getCatalog(cat).headSnapshotId

        val sql = "SELECT  id ,\n  count(*)\nFROM t GROUP BY 1  -- stored verbatim"
        val v = views.create(cat, "life", "daily", sql)
        assertThat(v.name).isEqualTo("daily")
        assertThat(v.namespace).isEqualTo("life")
        assertThat(v.dialect).isEqualTo("trino")
        // Verbatim: whitespace, casing, comments — untouched.
        assertThat(v.sql).isEqualTo(sql)

        // The create was a DDL commit: head advanced by one.
        val createdAt = catalogs.getCatalog(cat).headSnapshotId
        assertThat(createdAt).isEqualTo(headBefore + 1)

        // get returns the same row, including the identity.
        val got = views.get(cat, "life", "daily")
        assertThat(got).isEqualTo(v)

        // list is live views ordered by name.
        views.create(cat, "life", "a-first", "SELECT 1", dialect = "duckdb")
        assertThat(views.list(cat, "life").map { it.name }).containsExactly("a-first", "daily")
        assertThat(views.list(cat, "life").first().dialect).isEqualTo("duckdb")

        // drop produces a snapshot and removes it from head reads.
        val drop = views.drop(cat, "life", "daily", author = "integration-test", message = "drop view fixture")
        assertThat(drop.snapshotId).isEqualTo(catalogs.getCatalog(cat).headSnapshotId)
        assertThat(views.list(cat, "life").map { it.name }).containsExactly("a-first")
        assertThatThrownBy { views.get(cat, "life", "daily") }
            .isInstanceOf(HoglakeException.NotFound::class.java)

        // The snapshot timeline shows the typed view changes with the view id.
        val (snapshots, _) = catalogs.listSnapshots(cat, after = headBefore, limit = 100)
        val changes = snapshots.flatMap { it.changes }
        assertThat(changes.map { it.kind }).containsExactly(
            ChangeKind.VIEW_CREATED,
            ChangeKind.VIEW_CREATED,
            ChangeKind.VIEW_DROPPED,
        )
        val createdChange = changes.first()
        val droppedChange = changes.last()
        assertThat(createdChange.objectId).isEqualTo(v.viewId)
        assertThat(droppedChange.objectId).isEqualTo(v.viewId)
    }

    @Test
    fun `duplicate live name is AlreadyExists, recreate after drop is a new identity`() {
        catalogs.createNamespace(cat, "dup")
        val first = views.create(cat, "dup", "v", "SELECT 1")
        assertThatThrownBy { views.create(cat, "dup", "v", "SELECT 2") }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)

        views.drop(cat, "dup", "v", author = "integration-test", message = "drop view fixture")
        val second = views.create(cat, "dup", "v", "SELECT 2")
        assertThat(second.viewUuid).isNotEqualTo(first.viewUuid)
        assertThat(second.viewId).isNotEqualTo(first.viewId)
        assertThat(views.get(cat, "dup", "v").sql).isEqualTo("SELECT 2")
    }

    @Test
    fun `same name is independent across namespaces`() {
        catalogs.createNamespace(cat, "ns-a")
        catalogs.createNamespace(cat, "ns-b")
        views.create(cat, "ns-a", "shared", "SELECT 'a'")
        val b = views.create(cat, "ns-b", "shared", "SELECT 'b'")
        assertThat(b.sql).isEqualTo("SELECT 'b'")
        assertThat(views.list(cat, "ns-a")).hasSize(1)
        assertThat(views.list(cat, "ns-b")).hasSize(1)
    }

    @Test
    fun `validation and resolution failures`() {
        catalogs.createNamespace(cat, "bad")
        assertThatThrownBy { views.create(cat, "bad", "", "SELECT 1") }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { views.create(cat, "bad", "v", "   ") }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThatThrownBy { views.create(cat, "nope", "v", "SELECT 1") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy { views.create("nope", "bad", "v", "SELECT 1") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy { views.get(cat, "bad", "ghost") }
            .isInstanceOf(HoglakeException.NotFound::class.java)
        assertThatThrownBy {
            views.drop(
                cat,
                "bad",
                "ghost",
                author = "integration-test",
                message = "drop view fixture",
            )
        }
            .isInstanceOf(HoglakeException.NotFound::class.java)

        // A failed create leaves no snapshot behind (validation precedes
        // allocation inside the transaction).
        val head = catalogs.getCatalog(cat).headSnapshotId
        assertThatThrownBy { views.create(cat, "bad", "v", "") }
            .isInstanceOf(HoglakeException.Validation::class.java)
        assertThat(catalogs.getCatalog(cat).headSnapshotId).isEqualTo(head)
    }

    @Test
    fun `view DDL queued behind commit lock stamps monotonic clock_timestamp`() {
        catalogs.createNamespace(cat, "clock")
        val catId = catalogs.getCatalog(cat).catalogId
        val executor = Executors.newSingleThreadExecutor()
        try {
            db.jdbi.open().use { holder ->
                holder.begin()
                Locks.acquireCatalogCommitLock(holder, catId, cat, CommitLockPath.COMMIT)
                val queued =
                    executor.submit<com.posthog.hoglake.model.ViewInfo> {
                        views.create(cat, "clock", "queued_v", "SELECT 1")
                    }
                waitForQueuedAdvisoryLock()
                // Stamp the previous snapshot an hour in the future so the clamp
                // branch is exercised even when wall clock advances normally.
                val alloc = CatalogRepo.allocateSnapshot(holder, catId)
                holder.createUpdate(
                    """
                    INSERT INTO hog_snapshot
                        (catalog_id, snapshot_id, snapshot_time, schema_version, author, commit_message)
                    VALUES (:cid, :sid, now() + interval '1 hour', :sv, 'holder', 'future-clock')
                    """,
                ).bind("cid", catId).bind("sid", alloc.snapshotId).bind("sv", alloc.schemaVersion).execute()
                holder.commit()

                val created = queued.get(10, TimeUnit.SECONDS)
                val viewSnap = checkNotNull(created.createdSnapshotId)
                val times =
                    db.jdbi.withHandleUnchecked { h ->
                        h.createQuery(
                            "SELECT snapshot_id, snapshot_time FROM hog_snapshot " +
                                "WHERE catalog_id = :cid AND snapshot_id IN (:s1, :s2)",
                        ).bind("cid", catId).bind("s1", alloc.snapshotId).bind("s2", viewSnap)
                            .map { rs, _ -> rs.getLong("snapshot_id") to rs.getTimestamp("snapshot_time").toInstant() }
                            .list().toMap()
                    }
                val holderTime: Instant = checkNotNull(times[alloc.snapshotId])
                val viewTime: Instant = checkNotNull(times[viewSnap])
                assertThat(viewSnap).isGreaterThan(alloc.snapshotId)
                assertThat(viewTime).isEqualTo(holderTime)
            }
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun `view DDL queued behind catalog drop and recreate fails with 404`() {
        val raceCat = "view-drop-recreate"
        catalogs.createCatalog(raceCat, "s3://bucket/$raceCat")
        catalogs.createNamespace(raceCat, "ns")
        val oldCatId = catalogs.getCatalog(raceCat).catalogId
        val executor = Executors.newSingleThreadExecutor()
        try {
            db.jdbi.open().use { holder ->
                holder.begin()
                Locks.acquireCatalogCommitLock(holder, oldCatId, raceCat, CommitLockPath.DROP)
                val queued =
                    executor.submit<com.posthog.hoglake.model.ViewInfo> {
                        views.create(raceCat, "ns", "v", "SELECT 1")
                    }
                waitForQueuedAdvisoryLock()
                // Drop the old catalog and recreate a new catalog under the same
                // name + namespace BEFORE committing so the new catalog is
                // already visible the instant the queued DDL wakes up on oldCatId.
                holder.createUpdate("DELETE FROM hog_catalog WHERE catalog_id = :cid")
                    .bind("cid", oldCatId).execute()
                val newCat = CatalogRepo.insert(holder, raceCat, "s3://bucket/$raceCat-new")
                NamespaceRepo.insert(holder, newCat.catalogId, 1L, "ns")
                holder.commit()

                assertThat(newCat.catalogId).isNotEqualTo(oldCatId)

                assertThatThrownBy { queued.get(10, TimeUnit.SECONDS) }
                    .hasCauseInstanceOf(HoglakeException.NotFound::class.java)
                assertThat(views.list(raceCat, "ns")).isEmpty()
            }
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun `concurrent replace racing replace serializes cleanly`() {
        catalogs.createNamespace(cat, "race")
        val initial = views.create(cat, "race", "v", "SELECT 0")
        val initialSnap = checkNotNull(initial.createdSnapshotId)
        val threads = 6
        val gate = CountDownLatch(1)
        val pool = Executors.newFixedThreadPool(threads)
        try {
            val futures =
                (1..threads).map { i ->
                    pool.submit<com.posthog.hoglake.model.ViewInfo> {
                        gate.await(5, TimeUnit.SECONDS)
                        views.create(cat, "race", "v", "SELECT $i", replace = true)
                    }
                }
            gate.countDown()
            val results = futures.map { it.get(10, TimeUnit.SECONDS) }
            val allSnaps = listOf(initialSnap) + results.map { checkNotNull(it.createdSnapshotId) }
            assertThat(allSnaps.distinct()).hasSize(threads + 1)
            assertThat(views.list(cat, "race")).hasSize(1)
            assertThat(views.get(cat, "race", "v").sql).startsWith("SELECT ")

            val catId = catalogs.getCatalog(cat).catalogId
            val changes =
                db.jdbi.withHandleUnchecked { h ->
                    h.createQuery(
                        "SELECT snapshot_id, kind FROM hog_snapshot_change " +
                            "WHERE catalog_id = :cid AND snapshot_id = ANY(:sids) " +
                            "ORDER BY snapshot_id, kind",
                    ).bind("cid", catId).bindArray("sids", Long::class.javaObjectType, allSnaps)
                        .map { rs, _ -> rs.getLong("snapshot_id") to rs.getString("kind") }
                        .list()
                }
            val replaceSnaps = results.map { checkNotNull(it.createdSnapshotId) }.toSet()
            for (snap in replaceSnaps) {
                assertThat(changes.filter { it.first == snap }.map { it.second })
                    .containsExactlyInAnyOrder("view_dropped", "view_created")
            }
        } finally {
            pool.shutdownNow()
        }
    }

    private fun waitForQueuedAdvisoryLock() {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (System.nanoTime() < deadline) {
            val waiting =
                db.jdbi.withHandleUnchecked { h ->
                    h.createQuery(
                        "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                    ).mapTo(Int::class.java).one()
                }
            if (waiting > 0) return
            Thread.sleep(10)
        }
        error("timed out waiting for queued advisory lock in pg_locks")
    }
}
