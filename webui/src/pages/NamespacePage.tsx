import { useMemo, useState } from "react";
import { Link, useParams } from "react-router-dom";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError, createTable, listTables, listViews } from "../api/client";
import { SCALAR_COLUMN_TYPES, type ColumnType, type TableSummary } from "../api/types";
import { useProxySession } from "../components/Auth";
import { ClampedText } from "../components/ClampedText";
import { ErrorBox } from "../components/ErrorBox";
import { KindIcon, type ObjectKind } from "../components/KindIcon";
import { SkeletonRows } from "../components/Skeleton";
import { SnapshotId } from "../components/SnapshotId";
import { RemoteBadge, RemoteLine } from "../components/badges";
import { formatBytes, formatCount } from "../lib/format";
import { columnNameError, identifierError } from "../lib/names";
import { useSchemaKind } from "../lib/remote";
import { applySort, cmpText, int64Column, nextSort, textColumn } from "../lib/sort";
import type { ColumnSort, SortState } from "../lib/sort";
import { textOf, trinoDefinition } from "../lib/views";
import { SortableTh } from "../components/SortableTh";

type SortKey =
  "kind" | "name" | "rows" | "files" | "size" | "snapshots" | "earliest" | "comment";

/** The columns only a table has a value in. */
const STORAGE_KEYS: ReadonlySet<SortKey> = new Set([
  "rows",
  "files",
  "size",
  "snapshots",
  "earliest",
]);

const storage = (get: (t: TableSummary) => string | undefined) =>
  int64Column<ObjectRow>((r) => (r.kind === "table" ? get(r.table) : undefined));

const COMPARATORS: Record<SortKey, ColumnSort<ObjectRow>> = {
  kind: { compare: (a, b) => KIND_ORDER[a.kind] - KIND_ORDER[b.kind] },
  name: textColumn((r) => r.name),
  // int64Column marks a missing value `absent`, so a row from a server
  // that predates these fields sorts LAST rather than riding to the top
  // of a largest-first click as a phantom zero.
  rows: storage((t) => t.record_count),
  files: storage((t) => t.file_count),
  size: storage((t) => t.file_size_bytes),
  snapshots: storage((t) => t.snapshot_count),
  earliest: storage((t) => t.earliest_snapshot_id),
  comment: textColumn((r) => r.comment),
};

/**
 * Comment clamp for a table ROW, shorter than the table page's 120: a
 * comment runs to 16384 chars and this one shares its row with six other
 * columns, so the head has to fit a cell rather than a description list.
 */
const COMMENT_CLAMP = 60;

/**
 * A count cell: digit-GROUPED on screen, exact in the title.
 *
 * formatCount, not formatCompactCount: these are a table's own row and
 * file counts, which a reader compares between rows and reads off
 * exactly ("1,234,567", not "1.2M"). The compact form is for headline
 * tiles, where the magnitude is the whole message. The title carries
 * the ungrouped digits either way, because grouping is a display
 * convention and copy-paste should not inherit it.
 */
function CountCell({ value }: { value?: string }) {
  return (
    <td className="num mono" title={value}>
      {formatCount(value)}
    </td>
  );
}

interface ColumnRow {
  name: string;
  type: ColumnType;
  nullable: boolean;
}

const emptyColumn = (): ColumnRow => ({
  name: "",
  type: "string",
  nullable: true,
});

function CreateTableForm({
  catalog,
  namespace,
}: {
  catalog: string;
  namespace: string;
}) {
  const queryClient = useQueryClient();
  const [name, setName] = useState("");
  const [columns, setColumns] = useState<ColumnRow[]>([emptyColumn()]);

  const mutation = useMutation({
    mutationFn: () =>
      createTable(catalog, namespace, {
        name,
        columns: columns.map((c) => ({
          name: c.name,
          type: c.type,
          nullable: c.nullable,
        })),
      }),
    onSuccess: () => {
      setName("");
      setColumns([emptyColumn()]);
      void queryClient.invalidateQueries({
        queryKey: ["tables", catalog, namespace],
      });
    },
  });

  const updateColumn = (i: number, patch: Partial<ColumnRow>) =>
    setColumns((cols) =>
      cols.map((c, idx) => (idx === i ? { ...c, ...patch } : c)),
    );

  // Mirror the server's identifier pattern (422 on violation) client-side;
  // columns additionally refuse the reserved `_hog` prefix.
  const nameError = identifierError(name);
  const columnErrors = columns.map((c) => columnNameError(c.name));
  const hasErrors = nameError !== null || columnErrors.some((e) => e !== null);

  return (
    <form
      className="inline-form"
      onSubmit={(e) => {
        e.preventDefault();
        if (hasErrors) return;
        mutation.mutate();
      }}
    >
      <h3>Create table</h3>
      <div className="form-row">
        <label>
          name
          <input
            value={name}
            onChange={(e) => setName(e.target.value)}
            required
            placeholder="pageviews"
            aria-invalid={nameError !== null}
          />
        </label>
      </div>
      {nameError && <p className="field-error">table name: {nameError}</p>}
      <div className="column-rows">
        {columns.map((col, i) => (
          <div className="form-row column-row" key={i}>
            <label>
              column
              <input
                value={col.name}
                onChange={(e) => updateColumn(i, { name: e.target.value })}
                required
                placeholder={`col_${i + 1}`}
                aria-label={`column ${i + 1} name`}
                aria-invalid={columnErrors[i] !== null}
              />
            </label>
            <label>
              type
              <select
                value={col.type}
                onChange={(e) =>
                  updateColumn(i, { type: e.target.value as ColumnType })
                }
                aria-label={`column ${i + 1} type`}
              >
                {SCALAR_COLUMN_TYPES.map((t) => (
                  <option key={t} value={t}>
                    {t}
                  </option>
                ))}
              </select>
            </label>
            <label className="check">
              <input
                type="checkbox"
                checked={col.nullable}
                onChange={(e) => updateColumn(i, { nullable: e.target.checked })}
                aria-label={`column ${i + 1} nullable`}
              />
              nullable
            </label>
            <button
              type="button"
              className="ghost"
              onClick={() =>
                setColumns((cols) => cols.filter((_, idx) => idx !== i))
              }
              disabled={columns.length === 1}
              aria-label={`remove column ${i + 1}`}
            >
              ×
            </button>
            {columnErrors[i] && (
              <p className="field-error">
                column {i + 1}: {columnErrors[i]}
              </p>
            )}
          </div>
        ))}
      </div>
      <div className="form-row">
        <button
          type="button"
          className="ghost"
          onClick={() => setColumns((cols) => [...cols, emptyColumn()])}
        >
          + Add column
        </button>
        <button type="submit" disabled={mutation.isPending || hasErrors}>
          {mutation.isPending ? "Creating…" : "Create table"}
        </button>
      </div>
      {mutation.isError && <ErrorBox error={mutation.error} />}
    </form>
  );
}

/**
 * One row of the namespace's listing: a table or a view.
 *
 * The two come from separate routes and are shown as one list, the way
 * an engine's SHOW TABLES answers. A view has no files, so it carries a
 * name and a comment and nothing for the five storage columns.
 */
type ObjectRow = {
  /**
   * React key: kind plus name, since the name alone is not unique across
   * the two answers if the server ever lets a table and a view share one.
   */
  key: string;
  /** Absent when the wire held no usable name; the row is still listed. */
  name?: string;
  comment?: string;
} & ({ kind: "table"; table: TableSummary } | { kind: "view" });

/** Keys for [rows], made unique within the list: the names are wire data. */
function keyed<T extends { kind: ObjectKind; name?: string }>(rows: T[]): (T & { key: string })[] {
  const seen = new Map<string, number>();
  return rows.map((row) => {
    const base = `${row.kind}:${row.name ?? ""}`;
    const n = seen.get(base) ?? 0;
    seen.set(base, n + 1);
    return { ...row, key: n === 0 ? base : `${base}:${n}` };
  });
}

const KIND_ORDER: Record<ObjectKind, number> = { table: 0, view: 1 };

/**
 * The listing's own order, and the tie-break under every sort: by name,
 * then by kind. The collator folds case, so the exact spelling and then
 * the kind settle what it calls equal; no two rows are left to chance.
 */
function byNameThenKind(a: ObjectRow, b: ObjectRow): number {
  const x = a.name ?? "";
  const y = b.name ?? "";
  return cmpText(x, y) || (x < y ? -1 : x > y ? 1 : 0) || KIND_ORDER[a.kind] - KIND_ORDER[b.kind];
}

/**
 * [rows] in display order.
 *
 * Unsorted is by name, both kinds together. A storage column orders the
 * tables and leaves the views after them in both directions, in name
 * order: a view has no value there, and an em dash must not ride to the
 * top of a largest-first click. The sort is stable over the name order,
 * so ties keep it whichever way the column runs.
 */
function sortRows(rows: ObjectRow[], sort: SortState<SortKey> | null): ObjectRow[] {
  const base = [...rows].sort(byNameThenKind);
  if (!sort) return base;
  if (!STORAGE_KEYS.has(sort.key)) return applySort(base, sort, COMPARATORS);
  return [
    ...applySort(base.filter((r) => r.kind === "table"), sort, COMPARATORS),
    ...base.filter((r) => r.kind === "view"),
  ];
}

/** An error's text for a line that already shows another error in full. */
function errorText(error: unknown): string {
  const message = error instanceof Error ? error.message : String(error);
  return error instanceof ApiError ? `${error.status} ${message}` : message;
}

/** The five storage cells of a row that has no storage: a view. */
function NoStorageCells() {
  return (
    <>
      {Array.from({ length: 5 }, (_, i) => (
        <td key={i} className="num mono">
          —
        </td>
      ))}
    </>
  );
}

export function NamespacePage() {
  const { catalog, namespace } = useParams();
  const { canWrite } = useProxySession();
  const enabled = Boolean(catalog && namespace);
  const tables = useQuery({
    queryKey: ["tables", catalog, namespace],
    queryFn: () => listTables(catalog!, namespace!),
    enabled,
  });
  const kind = useSchemaKind(catalog, namespace);
  // Requested only once the namespace is known to be local: a remote
  // schema's host is not asked for views (src/lib/remote.ts).
  const views = useQuery({
    queryKey: ["views", catalog, namespace],
    queryFn: () => listViews(catalog!, namespace!),
    enabled: enabled && kind.local,
  });
  // Rows are built once per answer, not once per render: a sort click
  // re-renders the list, and reading a view's comment parses its
  // definition, which can be large.
  const rows = useMemo<ObjectRow[]>(
    () =>
      keyed([
        ...(tables.data ?? []).map((table) => ({
          kind: "table" as const,
          name: textOf(table.name),
          comment: textOf(table.comment),
          table,
        })),
        ...(views.data ?? []).map((view) => ({
          kind: "view" as const,
          name: textOf(view.name),
          comment: trinoDefinition(view)?.comment,
        })),
      ]),
    [tables.data, views.data],
  );
  // null = by name, both kinds together.
  const [sort, setSort] = useState<SortState<SortKey> | null>(null);
  const onSort = (key: SortKey) => setSort((prev) => nextSort(prev, key));
  const sorted = useMemo(() => sortRows(rows, sort), [rows, sort]);
  if (!catalog || !namespace) return null;

  // The views half fails with its own request, or before it: while the
  // namespace cannot be classified, views are never asked for.
  const viewsError = kind.remote ? null : (views.error ?? (kind.local ? null : kind.error));
  const viewsPending = !kind.remote && !viewsError && views.isPending;
  const loading = tables.isPending || viewsPending;
  const base = `/catalogs/${encodeURIComponent(catalog)}/namespaces/${encodeURIComponent(namespace)}`;

  return (
    <section>
      <h2>
        {namespace} <span className="subtle">namespace</span>
        {kind.remote && <> <RemoteBadge /></>}
      </h2>
      {kind.remote && <RemoteLine />}
      <h3>Tables and views</h3>
      {kind.remote && (
        <p className="subtle">Views are not available for a remote schema: only its tables are listed.</p>
      )}
      {tables.isError && viewsError ? (
        // One box for the pair: the same refusal usually answers both.
        <ErrorBox what="Tables and views could not be loaded" error={tables.error}>
          {errorText(viewsError) !== errorText(tables.error) && (
            <span className="error-detail">views: {errorText(viewsError)}</span>
          )}
        </ErrorBox>
      ) : (
        <>
          {tables.isError && <ErrorBox what="Tables could not be loaded" error={tables.error} />}
          {viewsError && <ErrorBox what="Views could not be loaded" error={viewsError} />}
          <table className="data-table">
            <thead>
              <tr>
                <SortableTh label="kind" sortKey="kind" sort={sort} onSort={onSort} />
                <SortableTh label="name" sortKey="name" sort={sort} onSort={onSort} />
                <SortableTh
                  label="record_count"
                  sortKey="rows"
                  sort={sort}
                  onSort={onSort}
                  numeric
                  tooltip="Rows in the files live at head, before deletion vectors: a row a live DV masks is still counted"
                />
                <SortableTh
                  label="file_count"
                  sortKey="files"
                  sort={sort}
                  onSort={onSort}
                  numeric
                />
                <SortableTh
                  label="file_size"
                  sortKey="size"
                  sort={sort}
                  onSort={onSort}
                  numeric
                />
                <SortableTh
                  label="snapshots"
                  sortKey="snapshots"
                  sort={sort}
                  onSort={onSort}
                  numeric
                  tooltip="Retained snapshots that carry a change row for this table"
                />
                <SortableTh
                  label="earliest_snapshot"
                  sortKey="earliest"
                  sort={sort}
                  onSort={onSort}
                  numeric
                  tooltip="Oldest snapshot this table can still be read at"
                />
                <SortableTh label="comment" sortKey="comment" sort={sort} onSort={onSort} />
              </tr>
            </thead>
            {/* The half that has arrived is shown at once. With nothing
                to show, the skeleton stays until both have settled, so
                "empty" is never said of a list still on its way. */}
            {sorted.length === 0 && loading ? (
              <SkeletonRows rows={4} cols={8} />
            ) : (
              <tbody>
                {sorted.length === 0 && (
                  <tr>
                    <td colSpan={8} className="empty">
                      {tables.isError
                        ? "No views in this namespace."
                        : viewsError || kind.remote
                          ? "No tables in this namespace."
                          : "No tables or views in this namespace."}
                    </td>
                  </tr>
                )}
                {sorted.map((row) => (
                  <tr key={row.key}>
                    <td>
                      <KindIcon kind={row.kind} />
                    </td>
                    <td>
                      {row.name === undefined ? (
                        "—"
                      ) : (
                        <Link
                          to={`${base}/${row.kind === "table" ? "tables" : "views"}/${encodeURIComponent(row.name)}`}
                        >
                          {row.name}
                        </Link>
                      )}
                    </td>
                    {row.kind === "view" ? (
                      <NoStorageCells />
                    ) : (
                      <>
                        <CountCell value={row.table.record_count} />
                        <CountCell value={row.table.file_count} />
                        <td
                          className="num mono"
                          title={row.table.file_size_bytes && `${row.table.file_size_bytes} bytes`}
                        >
                          {formatBytes(row.table.file_size_bytes)}
                        </td>
                        {/* Snapshot counts and ids are plain numbers, not
                            humanized: "1.2K snapshots" and a truncated snapshot
                            id are both worse than the digits. */}
                        <td className="num mono">{row.table.snapshot_count ?? "—"}</td>
                        <td className="num mono">
                          {row.table.earliest_snapshot_id === undefined ? (
                            "—"
                          ) : !kind.local ? (
                            // A remote schema's ids belong to the catalog that
                            // holds the table: never looked up in this one.
                            row.table.earliest_snapshot_id
                          ) : (
                            <SnapshotId catalog={catalog} id={row.table.earliest_snapshot_id} />
                          )}
                        </td>
                      </>
                    )}
                    {/* A comment runs to 16384 chars, so the cell shows its
                        first line and keeps the row's height. Text content
                        only — it is user data, never HTML. */}
                    <td className="table-comment-cell">
                      {row.comment ? (
                        <ClampedText text={row.comment} maxChars={COMMENT_CLAMP} />
                      ) : (
                        "—"
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            )}
          </table>
        </>
      )}
      {canWrite && kind.local && <CreateTableForm catalog={catalog} namespace={namespace} />}
    </section>
  );
}
