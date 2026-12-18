# hoglake webui

Management console for the hoglake control plane: catalogs, namespaces,
tables (schema / files / scan / partitions, with time travel), views
(definition, read-only), the snapshot timeline
(newest-first, paged down from head via the `before` cursor), consumer
offsets, a per-catalog compaction-debt view, maintenance views (a
central catalog × task matrix + per-catalog task pages), and a server
metrics page.
Read-heavy by design — v1 exposes create forms for catalogs,
namespaces, and tables, and deliberately no drop/delete actions.

A namespace's listing is KIND, NAME, RECORD_COUNT, FILE_COUNT,
FILE_SIZE, SNAPSHOTS, EARLIEST_SNAPSHOT, COMMENT — one `TableSummary`
row per table, every field resolved at the catalog head (the endpoint
takes `snapshot`/`at_timestamp`; the console requests head). SNAPSHOTS and EARLIEST_SNAPSHOT are
RETAINED-only and shrink as expiry advances the catalog floor.
RECORD_COUNT is gross of deletion vectors — a row a live DV masks is
still counted, as the table page's own count is — and its header
tooltip says so. The comment is clamped to its first line with an
expand control, like a snapshot message. `table_uuid` is still on the
wire — consumers key on it — but it is shown on the table page with
its copy button rather than as a column, because seven columns of
which one is a UUID reads as a UUID table. The listing is not paged;
see the endpoint's OpenAPI description for the measured cost on a
54k-table namespace.

The same list holds the namespace's views (`GET .../views`), in name
order with the tables, the way an engine's `SHOW TABLES` answers. A
leading KIND column marks each row, a grid for a table and a pair of
glasses for a view, and the same mark follows each to its breadcrumb
and page heading. A view row has an em dash in the five storage
columns and, for a Trino view, its definition's comment. Sorting by a
storage column orders the tables and leaves the views after them in
both directions. The two requests are separate: whichever half arrives
is shown, a half that fails is named in one line above the other's
rows, and the list says it is empty only when both have answered. A
remote schema's views are not requested.

The view page
(`/catalogs/:catalog/namespaces/:namespace/views/:view`, `GET
.../views/{view}`) shows the name, `view_uuid` and dialect, then the
definition. The server stores a view's `sql` verbatim, and the Trino
connector stores a JSON document there, not SQL: for a `trino` view
whose text has that document's shape (`src/lib/views.ts`), the page
shows the original SQL, the default catalog and schema, the comment and
the output columns. Anything else, including a `trino` view whose text
does not decode or is over 1 Mi characters, is shown as the stored text.
A definition longer than 200,000 characters is clipped on screen until
asked for; its copy button always takes the whole text. Views are
read-only in the console: no create, replace, rename or drop.

Notable surfaces beyond the catalog browser:

- **Metrics** (`/metrics` route): one snapshot of the server's
  Prometheus endpoint rendered visually — stat tiles, per-label bars,
  histogram bucket strips. Polled (5/15/30/60 s, default 15) with
  per-family history charts; the Refresh button still works.
- **Partitions** (the table page's `partitions` tab): one row per
  partition of one table — files, small files, actionable debt, total
  and average size, deletion vectors, rows, and the snapshot that last
  wrote to it — with a filter box per partition key (matching the
  DECODED value by prefix, so `2026-09` finds every day of that month)
  and a link from each partitioned row into exact inspection under its spec. Each key
  also carries an explicit "is null" toggle, because the null partition
  value has no text to prefix-match and an empty box means unfiltered.
  THE NUMBERS ARE A SAMPLE, not a live read: they come from the
  maintenance sampler's last published generation, at the snapshot the
  footer names, which is why the tab costs no manifest walk and no lock
  and why it ignores the page's snapshot selector. The footer's age is
  the scan's START, not its publish — a generation runs for tens of
  minutes and the numbers are as old as its first page. A partition written
  since that sample shows its old numbers, or none at all; a catalog
  the sampler has not published for yet says so instead of showing
  zeroes. Rows and last-written are blank rather than 0 on a sample
  taken before the server measured them.
- **Exact partition inspection** (`partitions` tab, `lookup=1`): enter
  a spec ID and the complete stored tuple as a JSON array of strings or
  nulls. No maintenance sample is required. Leave snapshot blank to
  resolve head once; the shareable URL, file pages, and file inspector
  then use that resolved snapshot (`lookup_snapshot`) without changing the
  page-wide snapshot used by Schema and Files. The separate `lookup_at`
  parameter preserves the form's requested snapshot (`head` for blank), so
  resolving head does not pin the next tuple's input. Cached pinned file
  pages are reused on remount; Inspect at head explicitly starts a fresh
  lookup. Totals show physical rows without
  subtracting deletion vectors. When the aggregate budget is exceeded,
  totals are unavailable and bounded file paging continues, including
  through empty candidate windows. Busy and timed-out requests require
  an explicit retry; an expired snapshot offers inspection at head.
- **Compaction debt** (`/catalogs/:catalog/partitions`): leaf
  partitions ranked by `debt_score` (files the planner would bin-pack
  into a group; excludes groups under their minimum), with small-file
  share bars, filters, and the
  stale-spec-group count — backed by `GET /stats/partitions`.
- **Maintenance** (`/maintenance` central + `/catalogs/:catalog/maintenance`
  per catalog): the central page is a catalog × task matrix (last-run badge
  plus the one backlog number an operator scans for, linked through to the
  per-catalog page) over a cross-catalog recent-runs feed; the per-catalog
  page has per-task panels — loop cadence (or disabled / manual-only), the
  sampled backlog with freshness timestamps (pending+failed files, removal-queue depth, snapshot floor,
  small-file debt), and the most recent recorded run — plus the paged run
  ledger. The ledger's two filters (both remembered across visits) narrow it
  to one task, and hide runs that succeeded and changed nothing — never a
  failure, and never a run carrying a warning counter. They sit on opposite
  sides of the wire on purpose: the task filter is the endpoint's own
  `?task=` parameter, so it pages a ledger of that task rather than sieving
  a mixed window, while "hide quiet" stays client-side (one implementation
  of a subtle predicate, in the language that renders the rows) and the
  table follows the `before` cursor itself until a screenful survives the
  filter or a fixed request budget runs out. The "N quiet runs hidden"
  readout says how far back that search reached whenever older runs remain
  unread, so a short table can never read as "the loops stopped" and a
  hidden count can never be mistaken for a verdict on the whole ledger.
  Backed by `GET /maintenance/status` + `/maintenance/runs` and
  their per-catalog twins over the `hog_maintenance_run` table every
  background sweep and manual trigger records into. Read-only: no trigger
  buttons.
- **Consumers** (`/catalogs/:catalog/consumers`): every consumer in the
  catalog, grouped, with table names resolved server-side and dropped
  tables badged (offsets outlive drops by design — no more pasting
  uuids to find out what an offset points at).
- **Instance badge**: the topbar shows the operator-configured instance
  name from `GET /v1/info` (`HOGLAKE_INSTANCE_NAME`), so you always
  know which deployment you're looking at; the health dot's tooltip
  explains the readiness semantics.
- **Snapshot ids date themselves** (`src/components/SnapshotId.tsx`):
  every snapshot id the console renders — head, the expiry floor, a
  namespace listing's EARLIEST_SNAPSHOT, a file's `begin_snapshot`, a
  partition's last writer, a consumer's committed offset, the timeline's
  own ids — shows the commit time in UTC plus a relative age ("3 min
  ago") on hover. The id keeps its digits: an identifier is never
  humanized. There is no get-one-snapshot endpoint, so the lookup is
  `GET /snapshots?after=<id-1>&limit=1`, and what comes back separates
  three different answers: the id itself (dated), a LATER id (expired —
  the floor has passed it), or nothing (not found, above head). Id `0` is
  the never-committed sentinel — a fresh catalog's head, an un-expired
  catalog's floor — so it is never probed and reads "no snapshot yet".
  The tooltip opens, and the lookup fires, only after a short dwell — a
  page can hold hundreds of ids, and sweeping a column must neither fire
  one request per row nor leave a trail of boxes. Results are cached per
  catalog+id, since snapshot times are immutable; callers that already
  hold the instant (the timeline) pass it in, which both skips their own
  request and seeds the cache for the same id elsewhere on the page.
  Escape dismisses an open tooltip and the tooltip itself is hoverable
  (WCAG 1.4.13).

  **The tooltip is pointer-only: its commit time has no keyboard path.**
  The trigger is not focusable and carries no `title`, so a keyboard or
  screen-reader user cannot reach the time from an id at all. The only
  non-pointer route to an exact commit instant in the console is the
  catalog page's snapshot list, which prints `snapshot_time` as a column —
  and that covers only catalog-level snapshots, only those within the page
  of the list currently loaded; for a file's `begin_snapshot` or a table's
  EARLIEST_SNAPSHOT there is no substitute. The trade is deliberate: a
  listing of 200 tables would otherwise gain 200 tab stops that do
  nothing but open a tooltip, interleaved with the page's real controls,
  which is worse for the keyboard user it would be for. Making the time
  reachable without a pointer needs its own affordance, not a focusable
  value.

Int64 wire fields (snapshot ids, row counts, sizes, row-id starts) are
parsed **losslessly**: a raw-text reviver carries every
`integer, format: int64` field as a decimal string end-to-end (never
through a double), so ids above 2^53−1 display and round-trip exactly
(`src/api/int64.ts`).

## Run

The toolchain lives in a flox environment (Node 22):

```sh
cd webui
flox activate          # or prefix every command with `flox activate --`
npm install
npm run dev            # http://localhost:5173
```

The Vite dev server proxies `/v1`, `/healthz`, `/metrics`, and `/openapi.yaml` to
the hoglake server at `http://localhost:8080`, so start the server first
and the app fetches same-origin (no CORS involved). Point the proxy at a
different server with `HOGLAKE_API=http://host:port npm run dev`.

## Console authentication

The console image keeps its existing behavior unless you set `HOGLAKE_UI_AUTH_URL`.
To enable managed authentication, configure these environment variables:

| Variable | Value |
| --- | --- |
| `HOGLAKE_UI_AUTH_URL` | A trusted internal HTTP URL with a fixed path. |
| `HOGLAKE_UI_AUTH_HEADER` | The name of the ingress header that carries the signed identity. |
| `HOGLAKE_API` | The trusted Hoglake API origin. Do not include a path or trailing slash. |
| `HOGLAKE_UI_LOGOUT_URL` | Optional absolute HTTPS URL that `/__hoglake_ui_logout` redirects to on sign-out. Requires `HOGLAKE_UI_AUTH_URL`. |
| `HOGLAKE_UI_SESSION_COOKIE` | Optional session cookie name prefix (`[A-Za-z0-9_-]{1,64}`) to expire (base name plus `-0` through `-3`) on logout. Requires `HOGLAKE_UI_LOGOUT_URL`. |

Only trusted ingress may reach the console. It must remove client copies of
the identity header before it sets that header. The signed identity must be
one value without commas or whitespace. Nginx sends a bodyless `GET` to the
auth URL. It forwards only the configured identity header from the browser
request. It keeps the same header name and value. It does not forward the
browser URL, cookies, or credentials.

The endpoint must verify the signature, audience, expiry, and role before it
issues a token. It returns `204 No Content` with exactly one
`Authorization: Bearer <token>` header on success. The token must be
short-lived and specific to the person. The endpoint may also return:

- `X-Hoglake-Auth-Profile`: `operator_read_only` (default when omitted) or
  `operator_read_write`. Any other non-empty value fails closed with `502`.
- `X-Hoglake-UI-User`: optional display identifier (`[A-Za-z0-9._@+:-]{1,254}`)
  exposed to the console via `GET /__hoglake_ui_session`. Invalid values are
  dropped to `null`.

The endpoint should use `401` or `403` to deny access. An unexpected status or
a missing or malformed bearer header fails closed. Nginx returns `403` for
either denial. Nginx does not forward auth challenges or follow auth redirects.

Nginx sends the bearer only to the configured Hoglake API, together with the
validated `X-Hoglake-Auth-Profile` header so verification is required in every
server auth mode. Use this option only with a Hoglake API that enforces the
configured profile(s). The console does not accept pasted tokens in this mode.
Under `operator_read_only`, the proxy blocks write methods and permits only
reads plus the read-only partition lookup `POST`. Under `operator_read_write`,
the proxy also permits `POST`, `PUT`, `PATCH`, and `DELETE` under `/v1/`, and
the UI enables its catalog, namespace, and table creation forms.

The console fetches `GET /__hoglake_ui_session` (authenticated by the same
subrequest, never returning the bearer token) to display the signed-in user,
access mode, and optional sign-out link. When `HOGLAKE_UI_LOGOUT_URL` is set,
`/__hoglake_ui_logout` accepts same-site/same-origin `GET` and `POST` without
requiring a passing auth subrequest (so denied users can still sign out),
rejects `Sec-Fetch-Site: cross-site` with `403`, clears site data and any
configured session cookies, and redirects with `302` to `HOGLAKE_UI_LOGOUT_URL`.

All browser resources on port `8080` require authentication, including
static assets. Configure probes to use `GET /health` on port `8081` when
managed authentication is enabled. Keep that port private. It only reports
whether Nginx can serve HTTP. When managed authentication is disabled, the
probe stays on port `8080`.

## Instance color theme

Set `HOGLAKE_UI_THEME` on the **server**, beside `HOGLAKE_INSTANCE_NAME`:

```sh
HOGLAKE_INSTANCE_NAME=development HOGLAKE_UI_THEME=nord
```

Add these environment variables to the server process or its deployment
configuration. Restart the server and reload the UI to apply a change.
The UI reads `ui_theme` from `GET /v1/info`. No UI build is required.

For the local container stack, run this command from the repository root:

```sh
HOGLAKE_UI_THEME=nord just up
```

Compose passes the value to the server container. Reload the UI after the
server starts. Set the variable each time you run `just up`, or export it
in your shell to retain the selection.

Each theme has light and dark palettes. The UI follows the system display
mode until you use the light/dark switch. It saves that mode in the browser.
The color theme comes from the server unless the browser overrides it (below).
The colored header border helps you identify the instance. Keep an instance
name as a text label.

### Per-browser override

The **color theme** picker in the top bar (beside the light/dark switch)
chooses a palette for that browser only and previews it as you move
through the list. "instance" returns to the server's choice. The pick is
a `hoglake-color-theme` cookie, which you can also set from the devtools
console on the console's origin:

```js
document.cookie = "hoglake-color-theme=nord; path=/; max-age=31536000";
```

A value that is not a theme name (`default`, a typo) is ignored and the
server's `ui_theme` applies. Reload after changing it. To go back to the
instance theme, expire the cookie or set it to `default`:

```js
document.cookie = "hoglake-color-theme=; path=/; max-age=0";
```

Use one of these values (case is ignored). Each preview shows the actual UI
background, text, accent, and status colors:

| Value | Dark palette | Light palette |
| --- | --- | --- |
| `3024` | ![3024 dark palette](docs/themes/3024-dark.svg)<br>3024 Night | ![3024 light palette](docs/themes/3024-light.svg)<br>3024 Day |
| `ayu` | ![ayu dark palette](docs/themes/ayu-dark.svg)<br>Ayu | ![ayu light palette](docs/themes/ayu-light.svg)<br>Ayu Light |
| `catppuccin` | ![catppuccin dark palette](docs/themes/catppuccin-dark.svg)<br>Catppuccin Mocha | ![catppuccin light palette](docs/themes/catppuccin-light.svg)<br>Catppuccin Latte |
| `dracula` | ![dracula dark palette](docs/themes/dracula-dark.svg)<br>Dracula | ![dracula light palette](docs/themes/dracula-light.svg)<br>Adapted light palette |
| `everforest` | ![everforest dark palette](docs/themes/everforest-dark.svg)<br>Everforest Dark Med | ![everforest light palette](docs/themes/everforest-light.svg)<br>Everforest Light Med |
| `github` | ![github dark palette](docs/themes/github-dark.svg)<br>GitHub Dark Default | ![github light palette](docs/themes/github-light.svg)<br>GitHub Light Default |
| `gruvbox` | ![gruvbox dark palette](docs/themes/gruvbox-dark.svg)<br>Gruvbox Dark | ![gruvbox light palette](docs/themes/gruvbox-light.svg)<br>Gruvbox Light |
| `iceberg` | ![iceberg dark palette](docs/themes/iceberg-dark.svg)<br>Iceberg Dark | ![iceberg light palette](docs/themes/iceberg-light.svg)<br>Iceberg Light |
| `kanagawa` | ![kanagawa dark palette](docs/themes/kanagawa-dark.svg)<br>Kanagawa Wave | ![kanagawa light palette](docs/themes/kanagawa-light.svg)<br>Kanagawa Lotus |
| `monokai` | ![monokai dark palette](docs/themes/monokai-dark.svg)<br>Monokai Pro | ![monokai light palette](docs/themes/monokai-light.svg)<br>Monokai Pro Light |
| `night-owl` | ![night-owl dark palette](docs/themes/night-owl-dark.svg)<br>Night Owl | ![night-owl light palette](docs/themes/night-owl-light.svg)<br>Light Owl |
| `nord` | ![nord dark palette](docs/themes/nord-dark.svg)<br>Nord | ![nord light palette](docs/themes/nord-light.svg)<br>Nord Light |
| `oceanic-next` | ![oceanic-next dark palette](docs/themes/oceanic-next-dark.svg)<br>Oceanic Next | ![oceanic-next light palette](docs/themes/oceanic-next-light.svg)<br>Adapted light palette |
| `one` | ![one dark palette](docs/themes/one-dark.svg)<br>Atom One Dark | ![one light palette](docs/themes/one-light.svg)<br>Atom One Light |
| `rose-pine` | ![rose-pine dark palette](docs/themes/rose-pine-dark.svg)<br>Rose Pine | ![rose-pine light palette](docs/themes/rose-pine-light.svg)<br>Rose Pine Dawn |
| `snazzy` | ![snazzy dark palette](docs/themes/snazzy-dark.svg)<br>Snazzy | ![snazzy light palette](docs/themes/snazzy-light.svg)<br>Adapted light palette |
| `solarized` | ![solarized dark palette](docs/themes/solarized-dark.svg)<br>iTerm2 Solarized Dark | ![solarized light palette](docs/themes/solarized-light.svg)<br>iTerm2 Solarized Light |
| `synthwave` | ![synthwave dark palette](docs/themes/synthwave-dark.svg)<br>Synthwave | ![synthwave light palette](docs/themes/synthwave-light.svg)<br>Adapted light palette |
| `tokyo-night` | ![tokyo-night dark palette](docs/themes/tokyo-night-dark.svg)<br>TokyoNight Night | ![tokyo-night light palette](docs/themes/tokyo-night-light.svg)<br>TokyoNight Day |
| `tomorrow` | ![tomorrow dark palette](docs/themes/tomorrow-dark.svg)<br>Tomorrow Night | ![tomorrow light palette](docs/themes/tomorrow-light.svg)<br>Tomorrow |

The previews come from `src/color-themes.css`. After you change a palette,
run `npm run docs:themes` from `webui/` to update the images.

These themes come from [iTerm2 Color Schemes](https://iterm2colorschemes.com/).
The site has no popularity ranking. This selection includes familiar theme
families and a range of colors. UI surfaces use derived colors. Text colors
have adjustments for contrast. The source revision is in `src/color-themes.css`.
The [source license](public/third-party/iTerm2-Color-Schemes-LICENSE.txt)
is included in the UI build.

Unset, blank, `default`, and unknown values use the original Hoglake palette.
The UI also uses that palette if `/v1/info` fails or the server predates this field.

## Metrics page

The Metrics page polls `GET /metrics` on an interval (15 s by default;
5, 30 and 60 s are offered, and the choice is remembered in the
browser) and keeps a bounded history per series in memory, for as long
as the tab is open. Each family draws its history above its snapshot:
gauges as values, counters as per-second rates, histograms as p50 and
p99 of each interval's observations, summaries as their quantiles. A
family with many label sets draws its 12 largest and says how many it
left out. The snapshot's per-series detail (bars, bucket strips,
quantiles) sits closed under a "show N series" button, since on a
large instance a family can carry hundreds of label sets. The window
is 960 polls (4 h at 15 s). Nothing is stored server-side, and a
reload starts the history over.

The star on a family pins it: pinned families sit at the top in pin
order, whatever the filter says, and the pins are remembered in the
browser. Charts are drawn with [uPlot](https://github.com/leeoniya/uPlot);
`src/lib/metricsHistory.ts` holds the ring buffers and the rate and
quantile math, and `test/metricsHistory.test.ts` covers them.

## Test / build

```sh
npm test               # vitest + testing-library, fetch mocked by hand
npm run build          # tsc -b && vite build → dist/
```

To test the console image against an auth endpoint and an API fixture, run
`python3 webui/test/nginx_auth_smoke.py <webui-image>` from the repository root.

## Layout

`src/api/` holds the single integration surface: `types.ts` hand-mirrors
the OpenAPI schemas (snake_case passed through untouched; int64 fields
typed as strings — see `int64.ts`) and `client.ts` is the one typed
fetch client, which parses from raw response text through the int64
reviver and unwraps the `ApiError {error, detail}` body into a typed
exception every page renders inline. `src/pages/` has one component per
route (catalogs → catalog → namespace → table or view, plus per-catalog
consumers, partitions/compaction-debt and maintenance, and the top-level
metrics, database-health and central maintenance pages), `src/components/` the shared chrome (topbar with `/healthz`
polling + readiness tooltip and the instance-name badge, breadcrumbs,
badges, skeleton loaders, error boxes), and `src/lib/format.ts` the
humanizers (bytes, counts, partition transforms). Tests in `test/`
render each page against hand-written fixtures shaped exactly like the
spec's schemas and cover both the happy path and an API-error path per
page.
