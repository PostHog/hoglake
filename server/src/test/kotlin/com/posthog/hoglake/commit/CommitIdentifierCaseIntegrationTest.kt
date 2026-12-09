package com.posthog.hoglake.commit

import com.posthog.hoglake.model.AlterOp
import com.posthog.hoglake.model.ColType
import com.posthog.hoglake.model.ColumnDef
import com.posthog.hoglake.model.ColumnStats
import com.posthog.hoglake.model.CommitRequest
import com.posthog.hoglake.model.DeleteFileRegistration
import com.posthog.hoglake.model.FileRegistration
import com.posthog.hoglake.model.HoglakeException
import com.posthog.hoglake.model.NamespaceContainment
import com.posthog.hoglake.model.PartitionFieldDef
import com.posthog.hoglake.model.TableAppend
import com.posthog.hoglake.model.TableDeletes
import com.posthog.hoglake.model.TableFileEnds
import com.posthog.hoglake.model.Transform
import com.posthog.hoglake.observability.Metrics
import com.posthog.hoglake.service.AlterService
import com.posthog.hoglake.service.CatalogService
import com.posthog.hoglake.testing.PgTestSupport
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.catchThrowable
import org.jdbi.v3.core.kotlin.useHandleUnchecked
import org.jdbi.v3.core.kotlin.withHandleUnchecked
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

/**
 * The commit path's half of case-insensitive names (docs/identifier-case.md,
 * "The commit path" and "What a response carries"): a commit resolves each
 * `(namespace, table)` by fold, and everything after the read speaks the
 * STORED spelling.
 *
 * THE SAFETY PROPERTY is the path rule. Once `ingest.events` resolves to
 * `Ingest.Events`, the enforced prefixes are `data/Ingest/Events/...` (an
 * object-prefix table) and `data/Team_42/` (a contained namespace), and a
 * client that builds its paths from its own spelling is refused with the
 * existing error and registers nothing. Each refusal here has its accepted
 * twin, the same request with the stored spelling in the paths.
 */
@Tag("integration")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CommitIdentifierCaseIntegrationTest {
    private val db = PgTestSupport.freshDatabase()
    private val catalogs = CatalogService(db.jdbi)
    private val alter = AlterService(db.jdbi)
    private val commits = CommitService(db.jdbi)
    private val counter = AtomicInteger(0)

    @AfterAll
    fun tearDown() = db.close()

    private val columns = listOf(ColumnDef("team_id", ColType.LONG), ColumnDef("v", ColType.LONG))

    /**
     * `Ingest.Events` with the object-prefix layout on team_id,
     * `Ingest.Plain` (no spec, no layout), `Ingest.Parted` (partitioned, no
     * layout), and `Team_42.T` in a namespace contained for team_id = 42.
     */
    private fun fixture(): String {
        val cat = "case-commit-${counter.incrementAndGet()}"
        catalogs.createCatalog(cat, "s3://bucket/$cat")
        catalogs.createNamespace(cat, "Ingest")
        for (table in listOf("Events", "Plain", "Parted")) catalogs.createTable(cat, "Ingest", table, columns)
        for (table in listOf("Events", "Parted")) {
            alter.alterTable(
                cat,
                "Ingest",
                table,
                listOf(AlterOp.SetPartitionSpec(listOf(PartitionFieldDef(1, Transform.IDENTITY)))),
            )
        }
        alter.alterTable(cat, "Ingest", "Events", listOf(AlterOp.SetObjectPrefixField("team_id")))
        catalogs.createNamespace(cat, "Team_42")
        catalogs.setNamespaceContainment(cat, "Team_42", NamespaceContainment("team_id", 42))
        catalogs.createTable(cat, "Team_42", "T", columns)
        return cat
    }

    private fun data(
        cat: String,
        rest: String,
    ) = "s3://bucket/$cat/data/$rest"

    private fun le8(v: Long): ByteArray = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(v).array()

    /** A file of team 4 at [path], with stats proving it: what the object-prefix layout admits under its prefix. */
    private fun teamFile(path: String) =
        FileRegistration(
            path,
            10,
            1_000,
            20,
            listOf(
                ColumnStats(1, 10, 0, null, null, le8(4), le8(4)),
                ColumnStats(2, 10, 0, null, null, le8(1), le8(9)),
            ),
            listOf("4"),
        )

    private fun plainFile(path: String) = FileRegistration(path, 10, 1_000, 20, null, null)

    private fun append(
        cat: String,
        namespace: String,
        table: String,
        vararg files: FileRegistration,
    ) = commits.commit(
        cat,
        CommitRequest(readSnapshot = db.head(cat), appends = listOf(TableAppend(namespace, table, files.toList()))),
    )

    private fun registered(
        cat: String,
        like: String,
    ): Int =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                "SELECT count(*) FROM hog_data_file f JOIN hog_catalog c USING (catalog_id) " +
                    "WHERE c.name = :c AND f.path LIKE :like",
            ).bind("c", cat).bind("like", like).mapTo(Int::class.java).one()
        }

    private fun fileId(
        cat: String,
        path: String,
    ): Long =
        db.jdbi.withHandleUnchecked { h ->
            h.createQuery(
                "SELECT data_file_id FROM hog_data_file f JOIN hog_catalog c USING (catalog_id) " +
                    "WHERE c.name = :c AND f.path = :p",
            ).bind("c", cat).bind("p", path).mapTo(Long::class.java).one()
        }

    @Test
    fun `an object-prefix table named in another spelling holds its files to the stored prefix`() {
        val cat = fixture()
        val head = db.head(cat)
        val refused =
            catchThrowable { append(cat, "ingest", "events", teamFile(data(cat, "ingest/events/team_id=4/a.parquet"))) }
        assertThat(refused).isInstanceOf(HoglakeException.ObjectPrefixViolation::class.java)
        assertThat((refused as HoglakeException.ObjectPrefixViolation).table).isEqualTo("Ingest.Events")
        assertThat(refused.message).contains("expected under ${data(cat, "Ingest/Events/team_id=4/")}")
        assertThat(db.head(cat)).isEqualTo(head)
        assertThat(registered(cat, "%/data/ingest/events/%")).isZero()

        val stored = data(cat, "Ingest/Events/team_id=4/a.parquet")
        append(cat, "ingest", "events", teamFile(stored))
        assertThat(registered(cat, stored)).isEqualTo(1)

        // A DV on that file, through yet another spelling, under its target's prefix as stored.
        val target = fileId(cat, stored)

        fun dv(path: String) =
            commits.commit(
                cat,
                CommitRequest(
                    readSnapshot = db.head(cat),
                    deletes =
                        listOf(
                            TableDeletes("INGEST", "EVENTS", listOf(DeleteFileRegistration(target, path, 1, 64))),
                        ),
                ),
            )
        val dvRefused = catchThrowable { dv(data(cat, "INGEST/EVENTS/team_id=4/dv.puffin")) }
        assertThat(dvRefused).isInstanceOf(HoglakeException.ObjectPrefixViolation::class.java)
        assertThat((dvRefused as HoglakeException.ObjectPrefixViolation).table).isEqualTo("Ingest.Events")
        dv(data(cat, "Ingest/Events/team_id=4/dv.puffin"))
    }

    @Test
    fun `a table in a contained namespace named in another spelling registers only under the stored prefix`() {
        val cat = fixture()
        val head = db.head(cat)
        val refused = catchThrowable { append(cat, "team_42", "t", plainFile(data(cat, "team_42/t/a.parquet"))) }
        assertThat(refused).isInstanceOf(HoglakeException.ContainmentViolation::class.java)
        assertThat((refused as HoglakeException.ContainmentViolation).table).isEqualTo("Team_42.T")
        assertThat(refused.message).contains("namespace 'Team_42' is contained")
        assertThat(db.head(cat)).isEqualTo(head)
        assertThat(registered(cat, "%/data/team_42/%")).isZero()

        append(cat, "team_42", "t", plainFile(data(cat, "Team_42/t/a.parquet")))
        assertThat(registered(cat, "%/data/Team_42/t/a.parquet")).isEqualTo(1)
    }

    @Test
    fun `an atomic creation's initial files are held to the stored namespace whatever the caller spelled`() {
        val cat = fixture()
        db.jdbi.useHandleUnchecked { h ->
            h.begin()
            try {
                val (catalogId, tableId) =
                    h.createQuery(
                        """
                        SELECT c.catalog_id, tv.table_id FROM hog_catalog c
                          JOIN hog_namespace n ON n.catalog_id = c.catalog_id AND n.name = 'Team_42'
                          JOIN hog_table_version tv ON tv.catalog_id = c.catalog_id
                           AND tv.namespace_id = n.namespace_id AND tv.end_snapshot IS NULL
                         WHERE c.name = :c
                        """,
                    ).bind("c", cat).map { rs, _ -> rs.getLong(1) to rs.getLong(2) }.one()

                fun register(path: String) =
                    commits.registerInitialFiles(
                        h,
                        catalogId,
                        "s3://bucket/$cat",
                        "team_42",
                        "t",
                        tableId,
                        db.head(cat),
                        listOf(plainFile(path)),
                    )
                val refused = catchThrowable { register(data(cat, "team_42/t/a.parquet")) }
                assertThat(refused).isInstanceOf(HoglakeException.ContainmentViolation::class.java)
                assertThat((refused as HoglakeException.ContainmentViolation).table).isEqualTo("Team_42.T")
                register(data(cat, "Team_42/T/b.parquet"))
            } finally {
                h.rollback()
            }
        }
    }

    /** Renames [from]'s live version row to [to], making the fold-equal pair the API will refuse to make. */
    private fun renameBySql(
        cat: String,
        from: String,
        to: String,
    ) = db.jdbi.useHandleUnchecked { h ->
        h.createUpdate(
            """
            UPDATE hog_table_version tv SET name = :to
              FROM hog_catalog c
             WHERE c.name = :c AND tv.catalog_id = c.catalog_id AND tv.name = :from AND tv.end_snapshot IS NULL
            """,
        ).bind("c", cat).bind("from", from).bind("to", to).execute()
    }

    @Test
    fun `the exact spelling wins over a legacy pair, and neither exact is ambiguous_name`() {
        val cat = fixture()
        catalogs.createTable(cat, "Ingest", "plain_twin", columns)
        renameBySql(cat, "plain_twin", "plain")
        append(cat, "Ingest", "plain", plainFile(data(cat, "lower.parquet")))
        append(cat, "Ingest", "Plain", plainFile(data(cat, "upper.parquet")))
        val owners =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                    SELECT f.path, tv.name FROM hog_data_file f
                      JOIN hog_catalog c USING (catalog_id)
                      JOIN hog_table_version tv
                        ON tv.catalog_id = f.catalog_id AND tv.table_id = f.table_id AND tv.end_snapshot IS NULL
                     WHERE c.name = :c
                    """,
                ).bind("c", cat).map { rs, _ -> rs.getString(1).substringAfterLast('/') to rs.getString(2) }.list()
                    .toMap()
            }
        assertThat(owners).isEqualTo(mapOf("lower.parquet" to "plain", "upper.parquet" to "Plain"))

        val head = db.head(cat)
        val registry = SimpleMeterRegistry()
        Metrics.bind(registry)
        val ambiguous = catchThrowable { append(cat, "Ingest", "pLAIN", plainFile(data(cat, "x.parquet"))) }
        // Counted as the 422 "unknown table" is: the caller fixes it by spelling the name exactly.
        assertThat(
            registry.find("hoglake_commits_total").tag("catalog", cat).tag("result", "validation").counter()?.count(),
        ).isEqualTo(1.0)
        assertThat(ambiguous).isInstanceOf(HoglakeException.AmbiguousName::class.java)
        assertThat((ambiguous as HoglakeException.AmbiguousName).candidates).containsExactly("Plain", "plain")
        assertThat(ambiguous.message).contains("in namespace 'Ingest'")
        assertThat(db.head(cat)).isEqualTo(head)

        // Three fold-equal siblings: the read takes two, so it must take the
        // exact one first. By bytes alone it would read `PLAIN` and `Plain`
        // and refuse `plain` as ambiguous.
        catalogs.createTable(cat, "Ingest", "plain_third", columns)
        renameBySql(cat, "plain_third", "PLAIN")
        append(cat, "Ingest", "plain", plainFile(data(cat, "of-three.parquet")))
        assertThat(registered(cat, "%/of-three.parquet")).isEqualTo(1)
        val owner =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                    SELECT tv.name FROM hog_data_file f JOIN hog_catalog c USING (catalog_id)
                      JOIN hog_table_version tv
                        ON tv.catalog_id = f.catalog_id AND tv.table_id = f.table_id AND tv.end_snapshot IS NULL
                     WHERE c.name = :c AND f.path LIKE '%/of-three.parquet'
                    """,
                ).bind("c", cat).mapTo(String::class.java).one()
            }
        assertThat(owner).isEqualTo("plain")

        // The namespace probe reads two of three the same way: `NS3`, `Ns3`
        // and `ns3`, the exact one last by bytes.
        // Made by SQL, as the tables above are: the API refuses a fold-equal
        // namespace.
        for (ns in listOf("NS3", "ns3_second", "ns3_twin")) catalogs.createNamespace(cat, ns)
        db.jdbi.useHandleUnchecked { h ->
            for ((from, to) in listOf("ns3_second" to "Ns3", "ns3_twin" to "ns3")) {
                h.execute(
                    "UPDATE hog_namespace n SET name = ? FROM hog_catalog c " +
                        "WHERE c.name = ? AND n.catalog_id = c.catalog_id AND n.name = ?",
                    to,
                    cat,
                    from,
                )
            }
        }
        catalogs.createTable(cat, "ns3", "t", columns)
        append(cat, "ns3", "t", plainFile(data(cat, "ns3.parquet")))
        assertThat(registered(cat, "%/ns3.parquet")).isEqualTo(1)

        // The namespace resolves first, by the same rule.
        catalogs.createNamespace(cat, "ingest_twin")
        db.jdbi.useHandleUnchecked { h ->
            h.execute(
                "UPDATE hog_namespace n SET name = 'ingest' FROM hog_catalog c " +
                    "WHERE c.name = ? AND n.catalog_id = c.catalog_id AND n.name = 'ingest_twin'",
                cat,
            )
        }
        val ambiguousNs = catchThrowable { append(cat, "INGEST", "Plain", plainFile(data(cat, "y.parquet"))) }
        assertThat(ambiguousNs).isInstanceOf(HoglakeException.AmbiguousName::class.java)
        assertThat((ambiguousNs as HoglakeException.AmbiguousName).kind).isEqualTo("namespace")
        // The exact `ingest` is the empty twin: it holds no table.
        assertThat(catchThrowable { append(cat, "ingest", "Plain", plainFile(data(cat, "z.parquet"))) })
            .isInstanceOf(HoglakeException.Validation::class.java).hasMessage("unknown table ingest.Plain")
        append(cat, "Ingest", "plain", plainFile(data(cat, "still-exact.parquet")))
    }

    @Test
    fun `one table named in two spellings is one table in the commit`() {
        val cat = fixture()
        val before =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    """
                    SELECT ts.next_row_id FROM hog_table_stats ts JOIN hog_catalog c USING (catalog_id)
                      JOIN hog_table_version tv ON tv.catalog_id = ts.catalog_id AND tv.table_id = ts.table_id
                     WHERE c.name = :c AND tv.name = 'Plain' AND tv.end_snapshot IS NULL
                    """,
                ).bind("c", cat).mapTo(Long::class.java).one()
            }
        val result =
            commits.commit(
                cat,
                CommitRequest(
                    readSnapshot = db.head(cat),
                    appends =
                        listOf(
                            TableAppend("ingest", "plain", listOf(plainFile(data(cat, "a.parquet")))),
                            TableAppend("Ingest", "Plain", listOf(plainFile(data(cat, "b.parquet")))),
                        ),
                ),
            )
        val (rows, changes) =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT f.path, f.row_id_start FROM hog_data_file f JOIN hog_catalog c USING (catalog_id) " +
                        "WHERE c.name = :c ORDER BY f.data_file_id",
                ).bind("c", cat).map { rs, _ -> rs.getString(1).substringAfterLast('/') to rs.getLong(2) }.list() to
                    h.createQuery(
                        "SELECT kind FROM hog_snapshot_change s JOIN hog_catalog c USING (catalog_id) " +
                            "WHERE c.name = :c AND s.snapshot_id = :s",
                    ).bind("c", cat).bind("s", result.snapshotId).mapTo(String::class.java).list()
            }
        // Request order, one contiguous range, one change row: what two entries in ONE spelling get.
        assertThat(rows).containsExactly("a.parquet" to before, "b.parquet" to before + 10)
        assertThat(changes).containsExactly("table_inserted_into")

        // An append and a delete through two spellings publish as one table's.
        val target = fileId(cat, data(cat, "a.parquet"))
        val mixed =
            commits.commit(
                cat,
                CommitRequest(
                    readSnapshot = db.head(cat),
                    appends = listOf(TableAppend("INGEST", "PLAIN", listOf(plainFile(data(cat, "c.parquet"))))),
                    deletes =
                        listOf(
                            TableDeletes(
                                "ingest",
                                "plain",
                                listOf(DeleteFileRegistration(target, data(cat, "dv.puffin"), 1, 64)),
                            ),
                        ),
                ),
            )
        val kinds =
            db.jdbi.withHandleUnchecked { h ->
                h.createQuery(
                    "SELECT kind FROM hog_snapshot_change s JOIN hog_catalog c USING (catalog_id) " +
                        "WHERE c.name = :c AND s.snapshot_id = :s",
                ).bind("c", cat).bind("s", mixed.snapshotId).mapTo(String::class.java).list()
            }
        assertThat(kinds).containsExactlyInAnyOrder("table_inserted_into", "table_deleted_from")

        // Ends: the same table ended twice is the duplicate FileEnds refuses in one spelling.
        val uuid = catalogs.getTable(cat, "Ingest", "Plain").tableUuid
        val twice =
            catchThrowable {
                commits.commit(
                    cat,
                    CommitRequest(
                        readSnapshot = db.head(cat),
                        idempotencyKey = UUID.randomUUID(),
                        author = "a",
                        message = "m",
                        fileEnds =
                            listOf(
                                TableFileEnds("ingest", "plain", uuid, allFiles = true),
                                TableFileEnds("Ingest", "Plain", uuid, allFiles = true),
                            ),
                    ),
                )
            }
        assertThat(twice).isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("file_ends names Ingest.Plain more than once")
    }

    @Test
    fun `typed refusals and metric labels name the table as stored`() {
        val cat = fixture()
        val readAt = db.head(cat)
        alter.alterTable(cat, "Ingest", "Plain", listOf(AlterOp.AddColumn(ColumnDef("w", ColType.LONG))))
        val ddl =
            catchThrowable {
                commits.commit(
                    cat,
                    CommitRequest(
                        readSnapshot = readAt,
                        appends = listOf(TableAppend("ingest", "plain", listOf(plainFile(data(cat, "a.parquet"))))),
                    ),
                )
            }
        assertThat((ddl as HoglakeException.DdlSinceReadSnapshot).tables).containsExactly("Ingest.Plain")

        val recreated =
            catchThrowable {
                commits.commit(
                    cat,
                    CommitRequest(
                        appends =
                            listOf(
                                TableAppend(
                                    "ingest",
                                    "plain",
                                    listOf(plainFile(data(cat, "b.parquet"))),
                                    UUID.randomUUID(),
                                ),
                            ),
                    ),
                )
            }
        assertThat((recreated as HoglakeException.TableRecreated).table).isEqualTo("Ingest.Plain")

        val registry = SimpleMeterRegistry()
        Metrics.bind(registry)
        commits.commit(
            cat,
            CommitRequest(
                appends =
                    listOf(
                        TableAppend(
                            "ingest",
                            "parted",
                            listOf(plainFile(data(cat, "p.parquet")).copy(partitionValues = listOf("4"))),
                        ),
                    ),
            ),
        )
        val series = registry.find("hoglake_blind_partitioned_appends_total").tag("catalog", cat).counters()
        assertThat(series.map { it.id.getTag("namespace") to it.id.getTag("table") })
            .containsExactly("Ingest" to "Parted")

        catalogs.dropTable(cat, "Ingest", "Plain", author = "a", message = "m")
        assertThat(catchThrowable { append(cat, "ingest", "plain", plainFile(data(cat, "c.parquet"))) })
            .isInstanceOf(HoglakeException.TableDropped::class.java)
            .hasMessageContaining("table 'Ingest.Plain' was dropped")
        assertThat(catchThrowable { append(cat, "ingest", "nope", plainFile(data(cat, "d.parquet"))) })
            .isInstanceOf(HoglakeException.Validation::class.java).hasMessage("unknown table ingest.nope")
    }

    @Test
    fun `a receipt replays only in the spelling it was published with`() {
        val cat = fixture()
        val key = UUID.randomUUID()

        fun commit(table: String) =
            commits.commit(
                cat,
                CommitRequest(
                    idempotencyKey = key,
                    appends = listOf(TableAppend("Ingest", table, listOf(plainFile(data(cat, "r.parquet"))))),
                ),
            )
        val first = commit("Plain")
        assertThat(commit("Plain").snapshotId).isEqualTo(first.snapshotId)
        assertThat(catchThrowable { commit("plain") })
            .isInstanceOf(HoglakeException.Validation::class.java)
            .hasMessage("idempotency_key reused with a different request")
    }
}
