package com.posthog.hoglake.hoglite

import com.posthog.hoglake.api.ApiErrorDto
import com.posthog.hoglake.api.errorBody
import com.posthog.hoglake.commit.CommitService
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.service.ScanService
import com.posthog.hoglake.store.CatalogStore
import com.posthog.hoglake.store.PostgresCatalogStore
import com.posthog.hoglake.testing.PgTestSupport
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.util.UUID

/**
 * The commit conflict rule over a legacy fold-equal pair, on both stores
 * with the same assertions: a ROW-CONTENT conflict counts only for a table
 * an UNCHANGED key (a guarded request's delete target) resolved to, and an
 * append never conflicts with a concurrent append.
 *
 * `N.Events` and `N.events` are both live (created with
 * HOGLAKE_REFUSE_COLLIDING_NAMES off, the default). One guarded commit
 * appends to `Events` and deletes from `events`. The commit read takes
 * every fold-equal CANDIDATE of each key, so the delete key `events` also
 * reads `Events`' change rows; a concurrent append to `Events` must not be
 * reported for it, because no unchanged key resolved to `Events`. The
 * control is the same shape over two unrelated names; the reverse is a
 * concurrent append to `events`, which the unchanged key did resolve to,
 * and which must still conflict.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CommitPairConflictIntegrationTest {
    enum class Backend { POSTGRES, HOGLITE }

    private var pg: PgTestSupport.TestDb? = null
    private var live: HogliteConformanceEngine? = null
    private lateinit var store: CatalogStore

    private fun select(backend: Backend) {
        store =
            when (backend) {
                Backend.POSTGRES -> {
                    val db = pg ?: PgTestSupport.freshDatabase().also { pg = it }
                    PostgresCatalogStore(CatalogService(db.jdbi), CommitService(db.jdbi), ScanService(db.jdbi))
                }
                Backend.HOGLITE -> (live ?: HogliteConformanceEngine().also { live = it }).store
            }
    }

    @AfterAll
    fun close() {
        pg?.close()
        live?.close()
    }

    private val columns = listOf(ColumnDef("v", ColType.LONG))

    private fun head(cat: String) = store.getCatalog(cat).headSnapshotId

    private fun file(
        cat: String,
        name: String,
    ) = FileRegistration("s3://hoglake-it/$cat/data/x/$name", 10, 100, 50)

    private fun append(
        cat: String,
        table: String,
        name: String,
    ) = store.commit(
        cat,
        CommitRequest(
            readSnapshot = head(cat),
            idempotencyKey = UUID.randomUUID(),
            appends = listOf(TableAppend("N", table, listOf(file(cat, name)))),
        ),
    )

    /**
     * A catalog holding [appended] and [deleted] in namespace `N`, a file in
     * [deleted], then a concurrent append to [concurrent] after the read;
     * returns the result of one guarded commit that appends to [appended] and
     * deletes from [deleted] at that read.
     */
    private fun guarded(
        appended: String,
        deleted: String,
        concurrent: String,
    ): Result<Long> {
        val cat = "pairs" + UUID.randomUUID().toString().replace("-", "")
        store.createCatalog(cat, "s3://hoglake-it/$cat")
        store.createNamespace(cat, "N")
        store.createTable(cat, "N", appended, columns)
        store.createTable(cat, "N", deleted, columns)
        append(cat, deleted, "1.parquet")
        val target = store.listFiles(cat, "N", deleted).single().dataFileId
        val read = head(cat)
        append(cat, concurrent, "2.parquet")
        return runCatching {
            store.commit(
                cat,
                CommitRequest(
                    readSnapshot = read,
                    idempotencyKey = UUID.randomUUID(),
                    requireUnchangedTables = true,
                    appends = listOf(TableAppend("N", appended, listOf(file(cat, "3.parquet")))),
                    deletes =
                        listOf(
                            TableDeletes(
                                "N",
                                deleted,
                                listOf(DeleteFileRegistration(target, "s3://hoglake-it/$cat/data/x/dv.puffin", 1, 64)),
                            ),
                        ),
                ),
            ).snapshotId
        }
    }

    private fun refusal(result: Result<Long>): Pair<Int, ApiErrorDto> {
        val e = result.exceptionOrNull()
        assertThat(e).describedAs("expected the commit to be refused").isInstanceOf(HoglakeException::class.java)
        val (status, body) = errorBody(e as HoglakeException)
        return status.value to body
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `an append to one member of a pair does not conflict with a guarded delete on the other`(backend: Backend) {
        select(backend)
        val result = guarded(appended = "Events", deleted = "events", concurrent = "Events")
        assertThat(result.exceptionOrNull()).isNull()
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `control - the same shape over two unrelated names commits`(backend: Backend) {
        select(backend)
        val result = guarded(appended = "Alpha", deleted = "beta", concurrent = "Alpha")
        assertThat(result.exceptionOrNull()).isNull()
    }

    @ParameterizedTest(name = "{displayName} [{0}]")
    @EnumSource(Backend::class)
    fun `a concurrent append to the member the guarded delete resolved to still conflicts`(backend: Backend) {
        select(backend)
        val result = guarded(appended = "Events", deleted = "events", concurrent = "events")
        assertThat(refusal(result)).isEqualTo(
            409 to
                ApiErrorDto(
                    error = "commit_conflict",
                    detail = "concurrent table change since snapshot 4 on table(s): N.events",
                ),
        )
    }
}
