// The single typed API client. All requests are same-origin; the Vite dev
// server proxies /v1, /healthz and /openapi.yaml to the hoglake server.
//
// Every authenticated call goes through `authorized` below, which adds
// `Authorization: Bearer` when the user has signed in (src/lib/auth.ts) and
// hands a 401 back to the sign-in state. The two calls that bypass it are
// deliberate: /healthz is PUBLIC and polled every 10s, so a credential on it
// buys nothing; /openapi.yaml is a plain link (PUBLIC too), and a link cannot
// carry a header.

import type {
  ApiErrorBody,
  Catalog,
  CatalogOptions,
  ConsumerList,
  ConsumerOffset,
  CreateCatalogRequest,
  CreateTableRequest,
  DataFile,
  FileStats,
  InstanceMaintenanceStatus,
  Int64,
  MaintenanceRunPage,
  MaintenanceStatus,
  MaintenanceTask,
  Namespace,
  PartitionListing,
  PartitionLookup,
  PartitionStatsResponse,
  PartitionValues,
  ScanFile,
  SnapshotPage,
  Table,
  TableSummary,
  View,
} from "./types";
import { parseInt64Json } from "./int64";
import { challengeError, currentToken, unauthorized } from "../lib/auth";

export class ApiError extends Error {
  readonly status: number;
  readonly error: string;
  readonly detail?: string;
  readonly reason?: string;
  readonly retryAfter?: string;

  constructor(status: number, body: ApiErrorBody, retryAfter?: string) {
    super(body.detail ? `${body.error}: ${body.detail}` : body.error);
    this.name = "ApiError";
    this.status = status;
    this.error = body.error;
    this.detail = body.detail;
    this.reason = body.reason;
    this.retryAfter = retryAfter;
  }
}

const BASE = "/v1";

function seg(s: string): string {
  return encodeURIComponent(s);
}

export function buildUrl(
  path: string,
  query?: Record<string, string | number | undefined>,
): string {
  const params = new URLSearchParams();
  if (query) {
    for (const [k, v] of Object.entries(query)) {
      if (v !== undefined) params.set(k, String(v));
    }
  }
  const qs = params.toString();
  return `${BASE}${path}${qs ? `?${qs}` : ""}`;
}

async function parseError(res: Response): Promise<ApiError> {
  let body: ApiErrorBody = { error: `HTTP ${res.status}` };
  try {
    const json = (await res.json()) as unknown;
    if (json && typeof json === "object" && "error" in json) {
      body = json as ApiErrorBody;
    }
  } catch {
    // Non-JSON error body; keep the status-based message.
  }
  return new ApiError(res.status, body, res.headers.get("Retry-After") ?? undefined);
}

/**
 * `fetch` with the held bearer token, if any. With no token the request is
 * exactly what it was before auth existed, which is the whole of the `off`
 * path. A 401 is reported to the sign-in state with the token that was sent
 * and the challenge's reason (`WWW-Authenticate` first: it is the RFC 6750
 * contract; the body's `error` carries the same code).
 */
async function authorized(
  url: string,
  init: RequestInit & { headers: Record<string, string> },
): Promise<Response> {
  const token = currentToken();
  const res = await fetch(url, {
    ...init,
    headers: token ? { ...init.headers, Authorization: `Bearer ${token}` } : init.headers,
  });
  if (res.status === 401) {
    const reason =
      challengeError(res.headers.get("WWW-Authenticate")) ??
      (await bodyError(res.clone()));
    unauthorized(token, reason);
  }
  return res;
}

async function bodyError(res: Response): Promise<string | undefined> {
  try {
    const json = (await res.json()) as unknown;
    if (json && typeof json === "object" && "error" in json) {
      const error = (json as { error: unknown }).error;
      return typeof error === "string" ? error : undefined;
    }
  } catch {
    // Not JSON.
  }
  return undefined;
}

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await authorized(
    url,
    {
      ...init,
      headers: {
        Accept: "application/json",
        ...(init?.body ? { "Content-Type": "application/json" } : {}),
        ...(init?.headers as Record<string, string> | undefined),
      },
    },
  );
  if (!res.ok) throw await parseError(res);
  // Parse from the raw text so int64 fields survive exactly (never rounded
  // through a double). See src/api/int64.ts.
  return parseInt64Json(await res.text()) as T;
}

// -- catalogs ---------------------------------------------------------------

export function listCatalogs(): Promise<Catalog[]> {
  return request(buildUrl("/catalogs"));
}

export function createCatalog(req: CreateCatalogRequest): Promise<Catalog> {
  return request(buildUrl("/catalogs"), {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export function getCatalog(catalog: string): Promise<Catalog> {
  return request(buildUrl(`/catalogs/${seg(catalog)}`));
}

export function getCatalogOptions(catalog: string): Promise<CatalogOptions> {
  return request(buildUrl(`/catalogs/${seg(catalog)}/options`));
}

// -- namespaces -------------------------------------------------------------

export function listNamespaces(catalog: string): Promise<Namespace[]> {
  return request(buildUrl(`/catalogs/${seg(catalog)}/namespaces`));
}

/** One namespace; a remote schema answers `{name, remote: true}`. */
export function getNamespace(catalog: string, namespace: string): Promise<Namespace> {
  return request(buildUrl(`/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}`));
}

export function createNamespace(
  catalog: string,
  name: string,
): Promise<Namespace> {
  return request(buildUrl(`/catalogs/${seg(catalog)}/namespaces`), {
    method: "POST",
    body: JSON.stringify({ name }),
  });
}

// -- tables -----------------------------------------------------------------

export function listTables(
  catalog: string,
  namespace: string,
): Promise<TableSummary[]> {
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables`),
  );
}

export function createTable(
  catalog: string,
  namespace: string,
  req: CreateTableRequest,
): Promise<Table> {
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables`),
    { method: "POST", body: JSON.stringify(req) },
  );
}

export function getTable(
  catalog: string,
  namespace: string,
  table: string,
  snapshot?: Int64,
  opts?: { totals?: boolean },
): Promise<Table> {
  return request(
    buildUrl(
      `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}`,
      { snapshot, totals: opts?.totals === undefined ? undefined : String(opts.totals) },
    ),
  );
}

export function listFiles(
  catalog: string,
  namespace: string,
  table: string,
  snapshot?: Int64,
  opts?: {
    sort?: string;
    order?: "asc" | "desc";
    limit?: number;
    offset?: number;
    /** key_index → stored value, echoed verbatim from /partitions/values. */
    partition?: Record<number, string>;
  },
): Promise<DataFile[]> {
  // The endpoint returns a bare array; a page is just one such array, and
  // the caller reads has-more from its length (received === limit).
  const base = buildUrl(
    `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}/files`,
    {
      snapshot,
      sort: opts?.sort,
      order: opts?.order,
      limit: opts?.limit,
      offset: opts?.offset,
    },
  );
  // partition is repeatable (key_index:value), so it is appended by hand
  // rather than through buildUrl, whose params are single-valued.
  const extra = new URLSearchParams();
  for (const [keyIndex, value] of Object.entries(opts?.partition ?? {})) {
    extra.append("partition", `${keyIndex}:${value}`);
  }
  const extraQs = extra.toString();
  return request(extraQs ? `${base}${base.includes("?") ? "&" : "?"}${extraQs}` : base);
}

/**
 * The distinct stored values of a table's partition fields — what feeds a
 * filter-by-partition dropdown. Returned verbatim; the page decodes each
 * for display (as it does the files table's partition column).
 */
export function getPartitionValues(
  catalog: string,
  namespace: string,
  table: string,
  snapshot?: Int64,
): Promise<PartitionValues> {
  return request(
    buildUrl(
      `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}/partitions/values`,
      { snapshot },
    ),
  );
}

export function lookupPartition(
  catalog: string,
  namespace: string,
  table: string,
  opts: {
    specId: Int64;
    values: (string | null)[];
    snapshot?: Int64;
    cursor?: string;
    limit?: number;
  },
): Promise<PartitionLookup> {
  return request(
    buildUrl(
      `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}/partitions/lookup`,
      {
        spec_id: opts.specId,
        snapshot: opts.snapshot,
        cursor: opts.cursor,
        limit: opts.limit,
      },
    ),
    { method: "POST", body: JSON.stringify(opts.values) },
  );
}

/**
 * The table's partitions as the maintenance sampler last measured them.
 *
 * No `snapshot`: the sample is at one snapshot and the response names
 * it. `filter` is repeatable (`key_index:text`) and matches the DECODED
 * value by prefix, which is why it is appended by hand rather than
 * through buildUrl's single-valued params — the same reason listFiles
 * appends `partition`.
 */
export function listTablePartitions(
  catalog: string,
  namespace: string,
  table: string,
  opts?: {
    sort?: string;
    order?: "asc" | "desc";
    limit?: number;
    offset?: number;
    /**
     * key_index -> a case-insensitive PREFIX of the decoded value.
     *
     * An empty string is NOT "unfiltered": the server reads it as the
     * deliberate null-value selector, so a caller must drop cleared
     * entries before passing this map (PartitionsTab's debounce does,
     * and its separate "is null" toggle is the only thing that sends
     * one). Passing a cleared box straight through selected the null
     * partitions and emptied the table.
     */
    filter?: Record<number, string>;
  },
): Promise<PartitionListing> {
  const base = buildUrl(
    `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}/partitions`,
    {
      sort: opts?.sort,
      order: opts?.order,
      limit: opts?.limit,
      offset: opts?.offset,
    },
  );
  const extra = new URLSearchParams();
  for (const [keyIndex, text] of Object.entries(opts?.filter ?? {})) {
    extra.append("filter", `${keyIndex}:${text}`);
  }
  const qs = extra.toString();
  return request(qs ? `${base}${base.includes("?") ? "&" : "?"}${qs}` : base);
}

export function getFileStats(
  catalog: string,
  namespace: string,
  table: string,
  fileId: Int64,
  snapshot?: Int64,
): Promise<FileStats> {
  return request(
    buildUrl(
      `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}/files/${seg(fileId)}/stats`,
      { snapshot },
    ),
  );
}

export function planScan(
  catalog: string,
  namespace: string,
  table: string,
  snapshot?: Int64,
): Promise<ScanFile[]> {
  return request(
    buildUrl(
      `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/tables/${seg(table)}/scan`,
      { snapshot },
    ),
  );
}

// -- views ------------------------------------------------------------------

/** The namespace's views live at head. Not paged; each carries its whole definition. */
export function listViews(catalog: string, namespace: string): Promise<View[]> {
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/views`),
  );
}

export function getView(
  catalog: string,
  namespace: string,
  view: string,
): Promise<View> {
  return request(
    buildUrl(
      `/catalogs/${seg(catalog)}/namespaces/${seg(namespace)}/views/${seg(view)}`,
    ),
  );
}

// -- snapshots --------------------------------------------------------------

export function listSnapshots(
  catalog: string,
  opts?: { after?: Int64; before?: Int64; limit?: number },
): Promise<SnapshotPage> {
  // The spec makes `before` (descending pagination) mutually exclusive with
  // a non-zero `after` (server answers 422). Refuse to build such a request.
  if (
    opts?.before !== undefined &&
    opts?.after !== undefined &&
    opts.after !== "0"
  ) {
    throw new Error(
      "listSnapshots: `before` and a non-zero `after` are mutually exclusive",
    );
  }
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/snapshots`, {
      after: opts?.after,
      before: opts?.before,
      limit: opts?.limit,
    }),
  );
}

// -- partition stats ----------------------------------------------------------

export function listPartitionStats(
  catalog: string,
  opts?: { namespace?: string; table?: string; limit?: number },
): Promise<PartitionStatsResponse> {
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/stats/partitions`, {
      namespace: opts?.namespace || undefined,
      table: opts?.table || undefined,
      limit: opts?.limit,
    }),
  );
}

// -- maintenance --------------------------------------------------------------

export function getMaintenanceStatus(
  catalog: string,
): Promise<MaintenanceStatus> {
  return request(buildUrl(`/catalogs/${seg(catalog)}/maintenance/status`));
}

export function listMaintenanceRuns(
  catalog: string,
  opts?: { task?: MaintenanceTask; before?: Int64; limit?: number },
): Promise<MaintenanceRunPage> {
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/maintenance/runs`, {
      task: opts?.task,
      before: opts?.before,
      limit: opts?.limit,
    }),
  );
}

// -- maintenance (instance-wide) ----------------------------------------------

export function getInstanceMaintenanceStatus(opts?: { after?: string }): Promise<InstanceMaintenanceStatus> {
  return request(buildUrl("/maintenance/status", { after: opts?.after }));
}

export function listInstanceMaintenanceRuns(opts?: {
  task?: MaintenanceTask;
  before?: Int64;
  limit?: number;
}): Promise<MaintenanceRunPage> {
  return request(
    buildUrl("/maintenance/runs", {
      task: opts?.task,
      before: opts?.before,
      limit: opts?.limit,
    }),
  );
}

// -- consumers --------------------------------------------------------------

export function listConsumerOffsets(
  catalog: string,
  consumer: string,
): Promise<ConsumerOffset[]> {
  return request(
    buildUrl(`/catalogs/${seg(catalog)}/consumers/${seg(consumer)}/offsets`),
  );
}

export function listConsumers(catalog: string): Promise<ConsumerList> {
  return request(buildUrl(`/catalogs/${seg(catalog)}/consumers`));
}

export interface InstanceInfo {
  name?: string;
  // Optional on older servers. Unknown themes use the default palette.
  ui_theme?: string;
  // The running server's version. Optional here, not in the spec: a
  // server older than the field is exactly the case the badge exists to
  // make visible, so the type has to admit it.
  version?: string;
  // Packaging stamp (e.g. 20260915T2104Z). Absent on any build nobody
  // stamped — every local build, every PR image — which is normal and
  // renders as no suffix, not as an error.
  build?: string;
  // Absent in the boot window before the server's first metrics sample,
  // and while catalogs exist but none has published totals yet (the
  // window after an upgrade adds them): a sum over nothing would read
  // as an empty warehouse, so the server withholds it.
  total_rows?: Int64;
  total_size_bytes?: Int64;
  // Catalogs left out of both sums. Present whenever a sample has run,
  // including when it is every catalog and the sums are absent.
  unsampled_catalogs?: number;
}

export function getInstanceInfo(): Promise<InstanceInfo> {
  return request(buildUrl("/info"));
}

// -- metrics ------------------------------------------------------------------

/**
 * Raw Prometheus text exposition from the server's /metrics endpoint (the
 * Vite dev server proxies it alongside /v1). Not JSON — parsed by
 * src/lib/prometheus.ts.
 */
export async function fetchMetricsText(): Promise<string> {
  // OPERATOR on the server (auth/AuthPolicy.kt), so it carries the token.
  const res = await authorized("/metrics", { headers: { Accept: "text/plain" } });
  if (!res.ok) {
    // A typed error, so the page can tell an operator refusal (401/403)
    // from an outage and stop polling a route this caller may not read.
    throw await parseError(res);
  }
  return res.text();
}

// -- database health --------------------------------------------------------

export interface DatabaseServer {
  version: string;
  database: string;
  size_bytes: Int64;
  started_at?: string;
  connections_used: number;
  connections_max: number;
  // Absent before anything has been read, rather than reported as 100%.
  cache_hit_ratio?: number;
  deadlocks: Int64;
  committed: Int64;
  rolled_back: Int64;
  xid_age: Int64;
  xid_freeze_max_age: Int64;
  autovacuum_enabled: boolean;
  temp_files: Int64;
  temp_bytes: Int64;
  // Absent where the statistics view is unreadable: the columns moved
  // from pg_stat_bgwriter to pg_stat_checkpointer in PG 17.
  checkpoints_timed?: Int64;
  checkpoints_requested?: Int64;
}

export interface CommitLockHolder {
  catalog_id: Int64;
  catalog?: string;
  pid: number;
  granted: boolean;
  held_seconds?: number;
  waiters: number;
}

export interface ReplicationSlot {
  name: string;
  slot_type: string;
  active: boolean;
  retained_wal_bytes?: Int64;
}

export interface DatabaseActivity {
  active: number;
  idle: number;
  idle_in_transaction: number;
  waiting: number;
  longest_transaction_seconds?: number;
  longest_idle_in_transaction_seconds?: number;
  longest_wait_seconds?: number;
}

export interface DatabaseTable {
  name: string;
  live_tuples: Int64;
  dead_tuples: Int64;
  dead_ratio?: number;
  table_bytes: Int64;
  index_bytes: Int64;
  toast_bytes: Int64;
  total_bytes: Int64;
  seq_scans: Int64;
  index_scans: Int64;
  last_vacuum?: string;
  last_autovacuum?: string;
  last_analyze?: string;
  last_autoanalyze?: string;
  autovacuum_count: Int64;
}

export interface DatabaseIndex {
  table: string;
  name: string;
  size_bytes: Int64;
  scans: Int64;
  constraint_backing: boolean;
  /** Estimated bytes beyond a fresh build; absent when not estimable. */
  estimated_bloat_bytes?: Int64;
  /** Estimated actual / fresh size; absent when not estimable. */
  estimated_bloat_ratio?: number;
}

export type FindingSeverity = "info" | "warn" | "critical";

export type ResolutionKind = "maintenance" | "operator" | "watch";

/** What happens next about a finding, and by whom. */
export interface FindingResolution {
  kind: ResolutionKind;
  /** The maintenance task's wire name when `kind` is `maintenance`. */
  task?: string;
  text: string;
}

export interface DatabaseFinding {
  severity: FindingSeverity;
  code: string;
  title: string;
  detail: string;
  hoglake_impact: string;
  /** Absent from a server that predates it; the console renders the finding without. */
  resolution?: FindingResolution;
}

export interface DatabaseHealth {
  server: DatabaseServer;
  activity: DatabaseActivity;
  commit_locks: CommitLockHolder[];
  replication_slots: ReplicationSlot[];
  tables: DatabaseTable[];
  indexes: DatabaseIndex[];
  findings: DatabaseFinding[];
  blind_spots: string[];
}

export function getDatabaseHealth(): Promise<DatabaseHealth> {
  return request(buildUrl("/database/health"));
}

// -- health -----------------------------------------------------------------

export async function checkHealth(): Promise<boolean> {
  try {
    const res = await fetch("/healthz", { headers: { Accept: "*/*" } });
    return res.ok;
  } catch {
    return false;
  }
}

// -- proxy session ----------------------------------------------------------

export interface UiSession {
  user: string | null;
  access: "read_only" | "read_write";
  logout_url: string | null;
}

export async function getUiSession(): Promise<UiSession | null> {
  try {
    const res = await fetch("/__hoglake_ui_session", {
      headers: { Accept: "application/json" },
    });
    if (!res.ok) return null;
    const json = (await res.json()) as unknown;
    if (!json || typeof json !== "object" || Array.isArray(json)) return null;
    const data = json as Record<string, unknown>;
    const user =
      typeof data.user === "string" && data.user.trim() !== "" ? data.user : null;
    const access = data.access === "read_write" ? "read_write" : "read_only";
    const logoutUrl =
      typeof data.logout_url === "string" &&
      data.logout_url.startsWith("/") &&
      !data.logout_url.startsWith("//")
        ? data.logout_url
        : null;
    return { user, access, logout_url: logoutUrl };
  } catch {
    return null;
  }
}
