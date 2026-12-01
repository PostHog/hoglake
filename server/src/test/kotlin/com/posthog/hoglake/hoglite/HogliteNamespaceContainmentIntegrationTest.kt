package com.posthog.hoglake.hoglite

import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.TableAppend
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/**
 * Namespace containment on the live engine: the schema's columns, CHECK
 * and partial unique index, the mark and clear guards, the gate's read,
 * the commit check and the drop refusal. The PostgreSQL behavior is in
 * NamespaceContainmentIntegrationTest.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class HogliteNamespaceContainmentIntegrationTest {
    private lateinit var engine: HogliteConformanceEngine
    private lateinit var proxy: HogliteInterposer

    private val store get() = engine.store

    private val team42 = NamespaceContainment("team_id", 42)

    @BeforeAll
    fun start() {
        engine = HogliteConformanceEngine()
        proxy = HogliteInterposer(engine.url())
    }

    @AfterAll
    fun stop() {
        if (::proxy.isInitialized) proxy.close()
        if (::engine.isInitialized) engine.close()
    }

    private fun catalog(): String {
        val c = HogliteConformanceEngine.uniqueName("contain")
        store.createCatalog(c, "s3://hoglake-it/$c", null, null)
        return c
    }

    private fun append(
        c: String,
        namespace: String,
        rest: String,
    ) = store.commit(
        c,
        CommitRequest(
            appends =
                listOf(TableAppend(namespace, "t", listOf(FileRegistration("s3://hoglake-it/$c/$rest", 10, 100, 50)))),
        ),
    )

    private fun refused(block: () -> Unit) =
        assertThatThrownBy(block).isInstanceOf(HoglakeException.ContainmentViolation::class.java)

    @Test
    fun `a contained namespace owns its prefix through mark, commits, clear and drop`() {
        val c = catalog()
        store.createNamespace(c, "team_42", null, null)
        store.createNamespace(c, "main", null, null)
        store.createTable(c, "main", "t", listOf(ColumnDef("id", ColType.LONG)), null, null)
        append(c, "main", "data/main/t/a.parquet")

        assertThat(store.setNamespaceContainment(c, "team_42", team42, "op").containment).isEqualTo(team42)
        // What the namespace gate reads, and what the namespace reads return.
        assertThat(store.liveContainment(c, "team_42")).isEqualTo(team42)
        assertThat(store.liveContainment(c, "main")).isNull()
        assertThat(store.liveContainment(HogliteConformanceEngine.uniqueName("absent"), "team_42")).isNull()
        assertThat(store.getNamespace(c, "team_42").containment).isEqualTo(team42)
        assertThat(store.listNamespaces(c, null, null).single { it.name == "team_42" }.containment).isEqualTo(team42)
        // Marking again is a no-op. A second namespace cannot take the same value.
        assertThat(store.setNamespaceContainment(c, "team_42", team42, null).containment).isEqualTo(team42)
        store.createNamespace(c, "team_x", null, null)
        assertThatThrownBy { store.setNamespaceContainment(c, "team_x", team42, null) }
            .isInstanceOf(HoglakeException.AlreadyExists::class.java)
        // A namespace that holds a table cannot be marked.
        assertThatThrownBy { store.setNamespaceContainment(c, "main", NamespaceContainment("team_id", 1), null) }
            .isInstanceOf(HoglakeException.NamespaceNotEmpty::class.java)

        store.createTable(c, "team_42", "t", listOf(ColumnDef("id", ColType.LONG)), null, null)
        append(c, "team_42", "data/team_42/t/b.parquet")
        refused { append(c, "team_42", "data/main/t/c.parquet") }
        refused { append(c, "main", "data/team_42/t/d.parquet") }
        refused { append(c, "main", "data/team%5F42/t/e.parquet") }
        refused { append(c, "main", "d%61ta/team_42/t/f.parquet") }
        append(c, "main", "data/team_43/t/g.parquet")

        // Clear needs an empty namespace. Drop needs an operator.
        assertThatThrownBy { store.setNamespaceContainment(c, "team_42", null, null) }
            .isInstanceOf(HoglakeException.NamespaceNotEmpty::class.java)
        store.dropTable(c, "team_42", "t", null, "op", "drop")
        assertThatThrownBy { store.dropNamespace(c, "team_42", null, "me", "drop", mayDropContained = false) }
            .isInstanceOf(HoglakeException.Forbidden::class.java)
        assertThat(store.setNamespaceContainment(c, "team_42", null, null).containment).isNull()
        assertThat(store.liveContainment(c, "team_42")).isNull()
        store.dropNamespace(c, "team_42", null, "me", "drop", mayDropContained = false)
    }

    @Test
    fun `a foreign file under the prefix refuses the mark, in a literal or an escaped spelling`() {
        val c = catalog()
        store.createNamespace(c, "main", null, null)
        store.createNamespace(c, "team_7", null, null)
        store.createNamespace(c, "team_8", null, null)
        store.createNamespace(c, "team_9", null, null)
        store.createTable(c, "main", "t", listOf(ColumnDef("id", ColType.LONG)), null, null)
        append(c, "main", "data/team_7/t/a.parquet")
        append(c, "main", "data/team%5F8/t/b.parquet")
        append(c, "main", "data/team_90/t/c.parquet")

        for (ns in listOf("team_7", "team_8")) {
            assertThatThrownBy { store.setNamespaceContainment(c, ns, NamespaceContainment("team_id", 7), null) }
                .`as`(ns)
                .isInstanceOf(HoglakeException.CommitConflict::class.java)
                .hasMessageContaining("is already registered or claimed under its prefix")
        }
        assertThat(store.setNamespaceContainment(c, "team_9", NamespaceContainment("team_id", 9), null).containment)
            .isEqualTo(NamespaceContainment("team_id", 9))
    }

    @Test
    fun `a DV registered under the prefix during the mark refuses it, though it takes a deleted DV's rowid`() {
        val c = catalog()
        store.createNamespace(c, "main", null, null)
        store.createNamespace(c, "team_5", null, null)
        store.createTable(c, "main", "t", listOf(ColumnDef("id", ColType.LONG)), null, null)
        append(c, "main", "data/main/t/a.parquet")
        val file = store.catalogOperation(c) { store.queryCatalog(c, "SELECT id FROM files").firstRow()!![0].asLong() }

        // Registers a DV of the file, with a delete_file_id from the files'
        // allocator as a commit does, after [first].
        fun registerDv(
            path: String,
            first: HogliteTx.() -> Unit = {},
        ) = store.catalogOperation(c) {
            store.runTx(
                c,
                HogliteCatalogStore.freshTxid("test"),
                null,
                HogliteTx().apply {
                    first()
                    add("UPDATE meta SET next_file_id = next_file_id + 1 WHERE id = 1")
                    add(
                        "INSERT INTO dvs(data_file_id, table_id, delete_file_id, path, delete_count, " +
                            "file_size_bytes, begin_snapshot, epoch) SELECT id, table_id, " +
                            "(SELECT next_file_id - 1 FROM meta WHERE id = 1), ?, 1, 3, ${HogliteSchema.HEAD_SQL}, 1 " +
                            "FROM files WHERE id = ?",
                        "s3://hoglake-it/$c/$path",
                        file,
                    )
                },
            )
        }
        registerDv("data/main/t/a.puffin")
        // Between the scan and the mark, the only DV goes (as expiry
        // deletes it) and a commit registers one under team_5 in an
        // escaped spelling. SQLite gives it the deleted DV's rowid, 1.
        val hook =
            proxy.hook({ m, p, b -> HogliteInterposer.isWriteTx(m, p, b) && "SET contained_field" in b }) {
                registerDv("data/team%5F5/t/b.puffin") { add("DELETE FROM dvs WHERE rowid = 1") }
            }

        assertThatThrownBy {
            proxy.store.setNamespaceContainment(
                c,
                "team_5",
                NamespaceContainment("team_id", 5),
                null,
            )
        }
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("team%5F5/t/b.puffin' is already registered or claimed under its prefix")
        assertThat(hook.fired).isTrue()
        val rowids =
            store.catalogOperation(
                c,
            ) { store.queryCatalog(c, "SELECT rowid FROM dvs").rows.map { it[0].asLong() } }
        assertThat(rowids).containsExactly(1L)
    }

    @Test
    fun `a removal queued under the prefix during the mark refuses it, though the newest removal was purged`() {
        val c = catalog()
        store.createNamespace(c, "team_5", null, null)

        fun write(tx: HogliteTx.() -> Unit) =
            store.catalogOperation(c) {
                store.runTx(c, HogliteCatalogStore.freshTxid("test"), null, HogliteTx().apply(tx))
            }

        fun HogliteTx.queue(
            path: String,
            drained: Boolean,
        ) = add(
            "INSERT INTO removals(path, file_kind, reason, queued_snapshot, queued_at, drained_at, drained_outcome) " +
                "VALUES (?, 'data', 'snapshot_expiry', 0, ?, ?, ?)",
            "s3://hoglake-it/$c/$path",
            HogliteSchema.now(),
            if (drained) HogliteSchema.now() else null,
            if (drained) "deleted" else null,
        )
        write { queue("data/main/t/a.parquet", drained = true) }
        // Between the scan and the mark, the drained-ledger purge deletes
        // the only removal, and an expiry queues one under team_5 in an
        // escaped spelling. Without AUTOINCREMENT, SQLite would give it
        // id 1, the watermark.
        val hook =
            proxy.hook({ m, p, b -> HogliteInterposer.isWriteTx(m, p, b) && "SET contained_field" in b }) {
                write {
                    add("DELETE FROM removals WHERE id = 1")
                    queue("data/team%5F5/t/b.parquet", drained = false)
                }
            }

        assertThatThrownBy {
            proxy.store.setNamespaceContainment(c, "team_5", NamespaceContainment("team_id", 5), null)
        }
            .isInstanceOf(HoglakeException.CommitConflict::class.java)
            .hasMessageContaining("team%5F5/t/b.parquet' is already registered or claimed under its prefix")
        assertThat(hook.fired).isTrue()
        val ids =
            store.catalogOperation(
                c,
            ) { store.queryCatalog(c, "SELECT id FROM removals").rows.map { it[0].asLong() } }
        assertThat(ids).containsExactly(2L)
    }
}
