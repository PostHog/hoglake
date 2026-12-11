import { useEffect, useMemo, useRef, useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import {
  createNamespace,
  getCatalog,
  getCatalogOptions,
  listNamespaces,
  listSnapshots,
} from "../api/client";
import { addInt64, compareInt64 } from "../api/int64";
import type { Namespace } from "../api/types";
import { useProxySession } from "../components/Auth";
import { ClampedText } from "../components/ClampedText";
import { ErrorBox } from "../components/ErrorBox";
import { formatSeconds } from "../components/maintenance";
import { SkeletonBlock, SkeletonRows } from "../components/Skeleton";
import { SnapshotId } from "../components/SnapshotId";
import { ChangeBadge, RemoteBadge } from "../components/badges";
import { formatCount, formatTime } from "../lib/format";
import { identifierError } from "../lib/names";
import { cmpText } from "../lib/sort";

const SNAPSHOT_PAGE_SIZE = 50;

// Namespace rows shown before "Show more", and added by each click. One
// page of snapshots' worth, so the two panels open about the same height.
const NAMESPACE_PAGE_SIZE = SNAPSHOT_PAGE_SIZE;

// Chars of a one-line message shown before it earns an expand control.
// A millpond summary line runs ~110 chars, so this keeps the common case
// whole and only clamps the outliers.
const MESSAGE_CLAMP = 140;

/**
 * Label for the expand control on a clamped snapshot message.
 *
 * A millpond message hides an `offsets <topic> p<n>:<first>-<last> …`
 * block behind its summary line, and that block ends in its own count —
 * `(32)` for 32 partition ranges, or `(+8 more)` when the writer already
 * truncated the list. Surfacing that count as the control's label says
 * how much is folded away before anyone opens it; anything else (a
 * hand-written multi-line message) gets the plain fallback.
 */
function expandLabelFor(message: string): string {
  const tail = message.trimEnd();
  const more = /\(\+(\d+) more\)$/.exec(tail);
  if (more) return `+${more[1]} more`;
  const count = /\((\d+)\)$/.exec(tail);
  if (count) return `+${count[1]} ranges`;
  return "…more";
}

function CatalogHeader({ catalog }: { catalog: string }) {
  const { data, isPending, isError, error } = useQuery({
    queryKey: ["catalog", catalog],
    queryFn: () => getCatalog(catalog),
  });
  // The per-catalog knobs live on a separate endpoint (GET .../options).
  // They change rarely and the page reads better with them beside the
  // identity fields than on a second trip through the maintenance page.
  const options = useQuery({
    queryKey: ["catalog-options", catalog],
    queryFn: () => getCatalogOptions(catalog),
  });
  if (isError) return <ErrorBox error={error} />;
  if (isPending) return <SkeletonBlock />;
  const opts = options.data;
  return (
    <dl className="stats-header">
      <div>
        <dt>data_path</dt>
        <dd className="mono">{data.data_path}</dd>
      </div>
      <div>
        <dt>head_snapshot_id</dt>
        <dd className="mono">
          <SnapshotId catalog={catalog} id={data.head_snapshot_id} />
        </dd>
      </div>
      <div>
        <dt>schema_version</dt>
        <dd className="mono">{data.schema_version}</dd>
      </div>
      <div>
        <dt>expiry</dt>
        {/* snapshot_retention_seconds absent = expiry disabled for this
            catalog, not "not loaded yet" — so it reads "disabled", the
            same word the maintenance page uses for the identical field. */}
        <dd className="mono">
          {opts?.snapshot_retention_seconds !== undefined
            ? formatSeconds(Number(opts.snapshot_retention_seconds))
            : "disabled"}
        </dd>
      </div>
      <div>
        <dt>consumer_floor</dt>
        <dd className="mono">
          {opts === undefined ? "…" : opts.consumer_floor ? "on" : "off"}
        </dd>
      </div>
      <div>
        <dt>earliest_snapshot_id</dt>
        <dd className="mono">
          {opts === undefined ? (
            "…"
          ) : (
            <SnapshotId catalog={catalog} id={opts.earliest_snapshot_id} />
          )}
        </dd>
      </div>
    </dl>
  );
}

function CreateNamespaceForm({
  catalog,
  onCreated,
}: {
  catalog: string;
  onCreated: (name: string) => void;
}) {
  const queryClient = useQueryClient();
  const [name, setName] = useState("");
  const nameError = identifierError(name);
  const mutation = useMutation({
    mutationFn: (newName: string) => createNamespace(catalog, newName),
    // Cache work only: this callback still runs if the POST answers after
    // the page has been left.
    onSuccess: (created) => {
      // The row is in the listing at once, not after the refetch below.
      queryClient.setQueryData<Namespace[]>(["namespaces", catalog], (old) =>
        old === undefined || old.some((ns) => ns.name === created.name)
          ? old
          : [...old, created],
      );
      void queryClient.invalidateQueries({ queryKey: ["namespaces", catalog] });
    },
  });
  return (
    <form
      className="inline-form"
      onSubmit={(e) => {
        e.preventDefault();
        if (nameError) return;
        // Per-call, so it is skipped once the form has unmounted: a slow
        // POST must not rewrite the URL of the page navigated to since.
        mutation.mutate(name, {
          onSuccess: (created) => {
            setName("");
            onCreated(created.name);
          },
        });
      }}
    >
      <h3>Create namespace</h3>
      <div className="form-row">
        <label>
          name
          <input
            value={name}
            onChange={(e) => setName(e.target.value)}
            required
            placeholder="events"
            aria-invalid={nameError !== null}
          />
        </label>
        <button type="submit" disabled={mutation.isPending || nameError !== null}>
          {mutation.isPending ? "Creating…" : "Create"}
        </button>
      </div>
      {nameError && <p className="field-error">{nameError}</p>}
      {mutation.isError && <ErrorBox error={mutation.error} />}
    </form>
  );
}

function NamespacesPanel({ catalog }: { catalog: string }) {
  const { canWrite } = useProxySession();
  const { data, isPending, isError, error } = useQuery({
    queryKey: ["namespaces", catalog],
    queryFn: () => listNamespaces(catalog),
  });
  // The filter lives in the URL (?ns=), so Back from a namespace returns
  // to the same filtered list. The box itself is local state: the router
  // applies a URL change in a transition, and a controlled input whose
  // value arrives a render late loses its caret on a mid-string edit.
  const [searchParams, setSearchParams] = useSearchParams();
  const urlFilter = searchParams.get("ns") ?? "";
  const [filter, setFilterText] = useState(urlFilter);
  // Values written to the URL that it has not shown yet, so that their
  // arrival is not mistaken for a navigation and typed over the box.
  const written = useRef<string[]>([]);
  const lastUrlFilter = useRef(urlFilter);
  const setFilter = (value: string) => {
    setFilterText(value);
    written.current.push(value);
    // Replaced, not pushed: one history entry per page, not per keystroke.
    setSearchParams(
      (prev) => {
        const next = new URLSearchParams(prev);
        if (value === "") next.delete("ns");
        else next.set("ns", value);
        return next;
      },
      { replace: true },
    );
  };
  useEffect(() => {
    if (urlFilter === filter) {
      written.current = [];
      lastUrlFilter.current = urlFilter;
      return;
    }
    // The box is ahead of the URL: its own write is still on the way.
    if (urlFilter === lastUrlFilter.current) return;
    lastUrlFilter.current = urlFilter;
    const echo = written.current.indexOf(urlFilter);
    if (echo >= 0) {
      written.current.splice(0, echo + 1);
      return;
    }
    // Back, Forward or a link changed ?ns=: the box follows the URL.
    written.current = [];
    setFilterText(urlFilter);
  }, [urlFilter, filter]);
  const needle = filter.trim().toLowerCase();
  // The row cap belongs to one filter: any change of the effective filter
  // starts the list at one page again, also when it returns to a filter
  // expanded earlier. An edit that leaves it unchanged (a trailing space,
  // a change of case) keeps the rows.
  const [limit, setLimit] = useState(NAMESPACE_PAGE_SIZE);
  const [limitNeedle, setLimitNeedle] = useState(needle);
  if (limitNeedle !== needle) {
    setLimitNeedle(needle);
    setLimit(NAMESPACE_PAGE_SIZE);
  }
  // GET .../namespaces is unpaged: this is the catalog's whole listing,
  // which is the precondition lib/sort.ts sets for sorting client-side.
  // Names in natural order (team_2 before team_18219), with remote
  // schemas kept as the trailing group the server lists them in.
  const sorted = useMemo(
    () =>
      [...(data ?? [])].sort(
        (a, b) =>
          Number(a.remote === true) - Number(b.remote === true) ||
          cmpText(a.name, b.name),
      ),
    [data],
  );
  // A namespace named exactly as the filter leads the matches, local or
  // remote: it is the one asked for by name (a namespace just created
  // above all), and a page of longer names containing it would hide it.
  const matching = useMemo(() => {
    if (needle === "") return sorted;
    const found = sorted.filter((ns) => ns.name.toLowerCase().includes(needle));
    const exact = (ns: Namespace) => ns.name.toLowerCase() === needle;
    return [...found.filter(exact), ...found.filter((ns) => !exact(ns))];
  }, [sorted, needle]);
  const shown = matching.slice(0, limit);
  const count =
    data === undefined
      ? null
      : needle === "" || data.length === 0
        ? formatCount(data.length)
        : `${formatCount(matching.length)} of ${formatCount(data.length)}`;
  return (
    <section className="panel">
      <h2>
        Namespaces
        {count !== null && (
          <>
            {" "}
            <span className="subtle">{`(${count})`}</span>
          </>
        )}
      </h2>
      {isError ? (
        <ErrorBox error={error} />
      ) : (
        <>
          {data !== undefined && data.length > 0 && (
            <div className="form-row">
              <label>
                filter
                <input
                  value={filter}
                  onChange={(e) => setFilter(e.target.value)}
                  placeholder="namespace…"
                  aria-label="filter namespaces"
                />
              </label>
            </div>
          )}
          <table className="data-table">
            <thead>
              <tr>
                <th>name</th>
              </tr>
            </thead>
            {isPending ? (
              <SkeletonRows rows={3} cols={1} />
            ) : (
              <tbody>
                {matching.length === 0 && (
                  <tr>
                    <td className="empty">
                      {data.length === 0
                        ? "No namespaces yet."
                        : "No namespaces match."}
                    </td>
                  </tr>
                )}
                {shown.map((ns) => (
                  <tr key={ns.name}>
                    <td>
                      <Link
                        to={`/catalogs/${encodeURIComponent(catalog)}/namespaces/${encodeURIComponent(ns.name)}`}
                      >
                        {ns.name}
                      </Link>
                      {ns.remote === true && <> <RemoteBadge /></>}
                    </td>
                  </tr>
                ))}
              </tbody>
            )}
          </table>
          {matching.length > limit && (
            <button
              type="button"
              className="load-more"
              onClick={() => setLimit(limit + NAMESPACE_PAGE_SIZE)}
            >
              {`Show more (${formatCount(shown.length)} of ${formatCount(matching.length)} shown)`}
            </button>
          )}
        </>
      )}
      {/* A new namespace can sort past the cap or fall outside the
          filter; filtering to its name puts it on screen. */}
      {canWrite && <CreateNamespaceForm catalog={catalog} onCreated={setFilter} />}
    </section>
  );
}

function SnapshotsPanel({ catalog }: { catalog: string }) {
  // The timeline is newest-first: walk DOWN from head+1 with the `before`
  // cursor (descending pages); "Load more" pages older. `after` (ascending)
  // is never combined with `before` — the server 422s that pair.
  const headQuery = useQuery({
    queryKey: ["catalog", catalog],
    queryFn: () => getCatalog(catalog),
  });
  const head = headQuery.data?.head_snapshot_id;
  const query = useInfiniteQuery({
    queryKey: ["snapshots", catalog, head],
    enabled: head !== undefined,
    queryFn: ({ pageParam }) =>
      listSnapshots(catalog, { before: pageParam, limit: SNAPSHOT_PAGE_SIZE }),
    // head+1 in exact int64 arithmetic: head itself must be included.
    initialPageParam: addInt64(head ?? "0", 1),
    getNextPageParam: (lastPage) => {
      if (!lastPage.has_more || lastPage.snapshots.length === 0) return undefined;
      // Pages are descending; the last row is the oldest id fetched so far.
      return lastPage.snapshots[lastPage.snapshots.length - 1].snapshot_id;
    },
  });

  if (headQuery.isError || query.isError) {
    return (
      <section className="panel">
        <h2>Snapshots</h2>
        <ErrorBox error={headQuery.isError ? headQuery.error : query.error} />
      </section>
    );
  }

  const snapshots = (query.data?.pages ?? [])
    .flatMap((p) => p.snapshots)
    .sort((a, b) => compareInt64(b.snapshot_id, a.snapshot_id));

  return (
    <section className="panel">
      <h2>Snapshots</h2>
      <table className="data-table">
        <thead>
          <tr>
            <th className="num">id</th>
            <th>time</th>
            <th>author</th>
            <th>message</th>
            <th>changes</th>
          </tr>
        </thead>
        {headQuery.isPending || query.isPending ? (
          <SkeletonRows rows={5} cols={5} />
        ) : (
          <tbody>
            {snapshots.length === 0 && (
              <tr>
                <td colSpan={5} className="empty">
                  No snapshots.
                </td>
              </tr>
            )}
            {snapshots.map((s) => (
              <tr key={s.snapshot_id}>
                {/* The row already holds the commit time in the next
                    column, so the tooltip is handed it rather than
                    spending a request rediscovering it. */}
                <td className="num mono">
                  <SnapshotId
                    catalog={catalog}
                    id={s.snapshot_id}
                    time={s.snapshot_time}
                  />
                </td>
                <td className="mono">{formatTime(s.snapshot_time)}</td>
                <td>{s.author ?? "—"}</td>
                <td>
                  {/* A millpond message is a summary line plus a 16 KiB
                      offsets block; only the summary belongs in the row.
                      Compaction messages are one line and stay bare. */}
                  {s.message ? (
                    <ClampedText
                      text={s.message}
                      className="snapshot-message"
                      maxChars={MESSAGE_CLAMP}
                      expandLabel={expandLabelFor(s.message)}
                      copyLabel="message"
                      block
                    />
                  ) : (
                    "—"
                  )}
                </td>
                <td>
                  {(s.changes ?? []).map((c, i) => (
                    <ChangeBadge key={i} change={c} />
                  ))}
                </td>
              </tr>
            ))}
          </tbody>
        )}
      </table>
      {query.hasNextPage && (
        <button
          type="button"
          className="load-more"
          onClick={() => void query.fetchNextPage()}
          disabled={query.isFetchingNextPage}
        >
          {query.isFetchingNextPage ? "Loading…" : "Load more"}
        </button>
      )}
    </section>
  );
}

export function CatalogPage() {
  const { catalog } = useParams();
  if (!catalog) return null;
  return (
    <section>
      <div className="page-head">
        <h2>{catalog}</h2>
        <Link
          className="side-link"
          to={`/catalogs/${encodeURIComponent(catalog)}/consumers`}
        >
          Consumers
        </Link>
        <Link
          className="side-link"
          to={`/catalogs/${encodeURIComponent(catalog)}/partitions`}
        >
          Compaction debt
        </Link>
        <Link
          className="side-link"
          to={`/catalogs/${encodeURIComponent(catalog)}/maintenance`}
        >
          Maintenance
        </Link>
      </div>
      <CatalogHeader catalog={catalog} />
      <div className="two-col">
        {/* Keyed: the shown-row count belongs to one catalog. */}
        <NamespacesPanel key={catalog} catalog={catalog} />
        <SnapshotsPanel catalog={catalog} />
      </div>
    </section>
  );
}
