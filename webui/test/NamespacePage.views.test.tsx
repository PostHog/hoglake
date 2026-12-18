import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { TableSummary, View } from "../src/api/types";
import {
  notFoundError,
  plainViewFixture,
  tablesFixture,
  trinoDefinitionFixture,
  trinoViewFixture,
  viewsFixture,
} from "./fixtures";
import { jsonResponse, mockFetch, renderApp } from "./helpers";

const ns = "/v1/catalogs/analytics/namespaces/events";
const tablesUrl = `${ns}/tables`;
const viewsUrl = `${ns}/views`;
const page = "/catalogs/analytics/namespaces/events";

const unavailable = { error: "backend_unavailable", detail: "catalog database is not reachable" };

function serve(tables: unknown, views: unknown, status: { tables?: number; views?: number } = {}) {
  return mockFetch((url) => {
    if (url === tablesUrl) return jsonResponse(tables, status.tables ?? 200);
    if (url === viewsUrl) return jsonResponse(views, status.views ?? 200);
    return undefined;
  });
}

const rowOf = (name: string) => screen.getByRole("link", { name }).closest("tr")!;
const cellsOf = (row: HTMLElement) => Array.from(row.querySelectorAll("td"));
const textOfCells = (row: HTMLElement) => cellsOf(row).map((td) => td.textContent);

/** Every body row as "Kind name", in display order. */
function listed(): string[] {
  return screen
    .getAllByRole("row")
    .filter((row) => row.querySelector("td .kind-icon"))
    .map((row) => {
      const cells = cellsOf(row);
      return `${within(cells[0]).getByRole("img").getAttribute("aria-label")} ${cells[1].textContent}`;
    });
}

const header = (name: RegExp) => screen.getByRole("columnheader", { name });
const sortBy = (user: ReturnType<typeof userEvent.setup>, name: RegExp) =>
  user.click(within(header(name)).getByRole("button"));

/** Tables whose names interleave with the view fixtures' and whose counts differ. */
const mixedTables: TableSummary[] = [
  { ...tablesFixture[0], name: "zebra", record_count: "5", comment: "b comment" },
  { ...tablesFixture[1], name: "alpha", record_count: "900", comment: undefined },
  // From a server older than the rollup fields: a table with no counts.
  { name: "mango", table_uuid: "0d1c2b3a-4f5e-4a6b-8c7d-9e0f1a2b3c4d" },
];

describe("NamespacePage tables and views", () => {
  it("lists tables and views together, by name, each marked with its kind", async () => {
    serve(tablesFixture, viewsFixture);
    renderApp(page);

    const view = await screen.findByRole("link", { name: "daily_pageviews" });
    expect(view).toHaveAttribute("href", `${page}/views/daily_pageviews`);
    expect(await screen.findByRole("link", { name: "pageviews" })).toHaveAttribute(
      "href",
      `${page}/tables/pageviews`,
    );
    // One list under one heading, in name order across both kinds.
    expect(screen.getByRole("heading", { level: 3, name: "Tables and views" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Tables" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Views" })).toBeNull();
    expect(screen.getAllByRole("table")).toHaveLength(1);
    expect(listed()).toEqual([
      "Table clicks",
      "View daily_pageviews",
      "Table pageviews",
      "View recent_clicks",
    ]);

    // The mark has its own column and its own name; the link's name
    // stays the object's name.
    for (const name of ["pageviews", "clicks"]) {
      const mark = within(cellsOf(rowOf(name))[0]).getByRole("img", { name: "Table" });
      expect(mark).toHaveAttribute("title", "Table");
    }
    for (const name of ["daily_pageviews", "recent_clicks"]) {
      const mark = within(cellsOf(rowOf(name))[0]).getByRole("img", { name: "View" });
      expect(mark).toHaveAttribute("title", "View");
    }
    // Every drawn icon is hidden; only its wrapper is announced.
    expect(document.querySelector('svg:not([aria-hidden="true"])')).toBeNull();

    // A view has nothing in the five storage columns. A Trino view's
    // comment comes out of its definition, clamped like a table's.
    const trino = rowOf("daily_pageviews");
    expect(textOfCells(trino).slice(2, 7)).toEqual(["—", "—", "—", "—", "—"]);
    expect(within(trino).getByText("pageviews per day")).toBeInTheDocument();
    expect(within(trino).queryByText(/rebuilt from the raw table/)).toBeNull();
    // Another dialect is listed and linked all the same, with no comment.
    expect(textOfCells(rowOf("recent_clicks"))).toEqual([
      "",
      "recent_clicks",
      "—",
      "—",
      "—",
      "—",
      "—",
      "—",
    ]);
    expect(rowOf("recent_clicks").querySelector("a")).toHaveAttribute(
      "href",
      `${page}/views/recent_clicks`,
    );
    // The table rows are what they were.
    expect(textOfCells(rowOf("pageviews")).slice(1, 6)).toEqual([
      "pageviews",
      "1,234,567",
      "12",
      "942 MiB",
      "41",
    ]);
    // Dialect and definition belong to the view's page, not the listing.
    expect(screen.queryByRole("columnheader", { name: /dialect/ })).toBeNull();
    expect(screen.queryByText("trino")).toBeNull();
    expect(screen.queryByText("duckdb")).toBeNull();
    expect(screen.queryByText(/SELECT/)).toBeNull();
  });

  it("mixes both kinds when sorting by name", async () => {
    serve(mixedTables, viewsFixture);
    renderApp(page);
    const user = userEvent.setup();

    await screen.findByRole("link", { name: "daily_pageviews" });
    await screen.findByRole("link", { name: "zebra" });
    const byName = [
      "Table alpha",
      "View daily_pageviews",
      "Table mango",
      "View recent_clicks",
      "Table zebra",
    ];
    expect(listed()).toEqual(byName);
    expect(header(/name/)).toHaveAttribute("aria-sort", "none");

    // First click is descending, as on every table in the console.
    await sortBy(user, /name/);
    expect(header(/name/)).toHaveAttribute("aria-sort", "descending");
    expect(listed()).toEqual([...byName].reverse());
    await sortBy(user, /name/);
    expect(header(/name/)).toHaveAttribute("aria-sort", "ascending");
    expect(listed()).toEqual(byName);
  });

  it("keeps views after tables on a storage column, in both directions", async () => {
    serve(mixedTables, viewsFixture);
    renderApp(page);
    const user = userEvent.setup();

    await screen.findByRole("link", { name: "daily_pageviews" });
    await screen.findByRole("link", { name: "zebra" });
    // Views last, by name; before them the table with no count, which
    // is not a zero either.
    const tail = ["Table mango", "View daily_pageviews", "View recent_clicks"];

    await sortBy(user, /record_count/);
    expect(header(/record_count/)).toHaveAttribute("aria-sort", "descending");
    expect(listed()).toEqual(["Table alpha", "Table zebra", ...tail]);
    await sortBy(user, /record_count/);
    expect(header(/record_count/)).toHaveAttribute("aria-sort", "ascending");
    expect(listed()).toEqual(["Table zebra", "Table alpha", ...tail]);

    // The same holds for a snapshot column.
    await sortBy(user, /earliest_snapshot/);
    expect(listed().slice(-2)).toEqual(["View daily_pageviews", "View recent_clicks"]);
    await sortBy(user, /earliest_snapshot/);
    expect(listed().slice(-2)).toEqual(["View daily_pageviews", "View recent_clicks"]);
  });

  it("groups by kind, by name within each", async () => {
    serve(mixedTables, viewsFixture);
    renderApp(page);
    const user = userEvent.setup();

    await screen.findByRole("link", { name: "daily_pageviews" });
    await screen.findByRole("link", { name: "zebra" });
    const tables = ["Table alpha", "Table mango", "Table zebra"];
    const views = ["View daily_pageviews", "View recent_clicks"];

    await sortBy(user, /kind/);
    expect(header(/kind/)).toHaveAttribute("aria-sort", "descending");
    expect(listed()).toEqual([...views, ...tables]);
    await sortBy(user, /kind/);
    expect(header(/kind/)).toHaveAttribute("aria-sort", "ascending");
    expect(listed()).toEqual([...tables, ...views]);
  });

  it("mixes both kinds when sorting by comment, ties in name order", async () => {
    serve(mixedTables, viewsFixture);
    renderApp(page);
    const user = userEvent.setup();

    await screen.findByRole("link", { name: "daily_pageviews" });
    await screen.findByRole("link", { name: "zebra" });
    await sortBy(user, /comment/);
    // "pageviews per day…" (a view) sorts above "b comment" (a table);
    // the three without a comment tie and stay in name order.
    expect(listed()).toEqual([
      "View daily_pageviews",
      "Table zebra",
      "Table alpha",
      "Table mango",
      "View recent_clicks",
    ]);
  });

  it("shows the tables and a notice when the views request fails", async () => {
    serve(tablesFixture, unavailable, { views: 503 });
    renderApp(page);

    expect(await screen.findByRole("link", { name: "pageviews" })).toBeInTheDocument();
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Views could not be loaded");
    expect(alert).toHaveTextContent("503");
    expect(alert).toHaveTextContent("backend_unavailable");
    expect(alert).toHaveTextContent("catalog database is not reachable");
    // Above the list, not in place of it.
    const table = screen.getByRole("table");
    expect(alert.compareDocumentPosition(table) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(listed()).toEqual(["Table clicks", "Table pageviews"]);
    expect(screen.getByText("1,234,567")).toBeInTheDocument();
  });

  it("shows the views and a notice when the tables request fails", async () => {
    serve(unavailable, viewsFixture, { tables: 503 });
    renderApp(page);

    expect(await screen.findByRole("link", { name: "daily_pageviews" })).toBeInTheDocument();
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Tables could not be loaded");
    expect(alert).toHaveTextContent("backend_unavailable");
    expect(screen.getAllByRole("alert")).toHaveLength(1);
    expect(listed()).toEqual(["View daily_pageviews", "View recent_clicks"]);
  });

  it("says which half is empty when the other could not be loaded", async () => {
    serve(unavailable, [], { tables: 503 });
    renderApp(page);

    expect(await screen.findByText("No views in this namespace.")).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent("Tables could not be loaded");
  });

  it("shows one error when both requests fail the same way", async () => {
    serve(notFoundError, notFoundError, { tables: 404, views: 404 });
    renderApp(page);

    await waitFor(() =>
      expect(screen.getByRole("alert")).toHaveTextContent("Tables and views could not be loaded"),
    );
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("404");
    expect(alert).toHaveTextContent("not_found");
    expect(alert.textContent!.match(/not_found/g)).toHaveLength(1);
    expect(screen.getAllByRole("alert")).toHaveLength(1);
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("keeps both errors' text in the one box when they differ", async () => {
    serve(notFoundError, unavailable, { tables: 404, views: 503 });
    renderApp(page);

    await waitFor(() =>
      expect(screen.getByRole("alert")).toHaveTextContent("Tables and views could not be loaded"),
    );
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("not_found");
    expect(alert).toHaveTextContent("views: 503 backend_unavailable: catalog database is not reachable");
    expect(screen.getAllByRole("alert")).toHaveLength(1);
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("says the namespace is empty only when both lists are", async () => {
    serve([], []);
    renderApp(page);

    expect(await screen.findByText("No tables or views in this namespace.")).toBeInTheDocument();
    expect(screen.queryByRole("img", { name: /Table|View/ })).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("shows whichever half arrives and no empty state while the other is out", async () => {
    const gates: Record<string, (r: Response) => void> = {};
    const held = (url: string) => new Promise<Response>((resolve) => (gates[url] = resolve));
    const fetchMock = mockFetch(() => undefined);
    const fallback = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation((input, init) =>
      input === tablesUrl || input === viewsUrl ? held(String(input)) : fallback(input, init),
    );
    renderApp(page);

    // Nothing has arrived: the skeleton, never "empty".
    await waitFor(() => expect(Object.keys(gates)).toHaveLength(2));
    expect(screen.getByTestId("skeleton")).toBeInTheDocument();

    // Tables arrive empty while views are still out: still not "empty".
    gates[tablesUrl](jsonResponse([]));
    await waitFor(() => expect(fetchMock).toHaveBeenCalled());
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.getByTestId("skeleton")).toBeInTheDocument();
    expect(screen.queryByText(/No tables/)).toBeNull();

    gates[viewsUrl](jsonResponse(viewsFixture));
    expect(await screen.findByRole("link", { name: "daily_pageviews" })).toBeInTheDocument();
    expect(screen.queryByTestId("skeleton")).toBeNull();
    expect(screen.queryByText(/No tables/)).toBeNull();
  });

  it("shows the tables at once while the views request is still out", async () => {
    let release!: (r: Response) => void;
    const held = new Promise<Response>((resolve) => (release = resolve));
    const fetchMock = serve(tablesFixture, viewsFixture);
    const answer = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation((input, init) => (input === viewsUrl ? held : answer(input, init)));
    renderApp(page);

    expect(await screen.findByRole("link", { name: "pageviews" })).toBeInTheDocument();
    expect(screen.queryByTestId("skeleton")).toBeNull();
    expect(listed()).toEqual(["Table clicks", "Table pageviews"]);

    release(jsonResponse(viewsFixture));
    expect(await screen.findByRole("link", { name: "daily_pageviews" })).toBeInTheDocument();
    expect(listed()).toHaveLength(4);
  });

  it("does not ask for views when the namespace itself cannot be read", async () => {
    const fetchMock = mockFetch((url) => {
      if (url === ns) return jsonResponse(unavailable, 503);
      if (url === tablesUrl) return jsonResponse(tablesFixture);
      return undefined;
    });
    renderApp(page);

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Views could not be loaded");
    expect(alert).toHaveTextContent("backend_unavailable");
    expect(await screen.findByRole("link", { name: "pageviews" })).toBeInTheDocument();
    expect(fetchMock.mock.calls.some((c) => c[0] === viewsUrl)).toBe(false);
  });

  it("shows a table and a view of one name as two rows", async () => {
    // One name scope on the server, so this should not happen; the page
    // must still not merge them if it does.
    serve(tablesFixture, [{ ...trinoViewFixture, name: "pageviews" }]);
    renderApp(page);

    await screen.findByRole("img", { name: "View" });
    const links = await screen.findAllByRole("link", { name: "pageviews" });
    // Same name: the table first.
    expect(links.map((a) => a.getAttribute("href"))).toEqual([
      `${page}/tables/pageviews`,
      `${page}/views/pageviews`,
    ]);
    expect(listed()).toEqual(["Table clicks", "Table pageviews", "View pageviews"]);
    expect(textOfCells(links[0].closest("tr")!)[2]).toBe("1,234,567");
    expect(textOfCells(links[1].closest("tr")!)[2]).toBe("—");
  });

  it("keeps rows apart when one answer repeats a name", async () => {
    serve([], [plainViewFixture, plainViewFixture, { ...plainViewFixture, name: undefined }, {}]);
    renderApp(page);

    expect(await screen.findAllByRole("link", { name: "recent_clicks" })).toHaveLength(2);
    // The nameless ones are listed, marked, and not linked anywhere.
    expect(listed()).toEqual(["View —", "View —", "View recent_clicks", "View recent_clicks"]);
  });

  it("percent-encodes the names in a view's link and request", async () => {
    const hostileNs = "n s/?#";
    const base = `/v1/catalogs/analytics/namespaces/${encodeURIComponent(hostileNs)}`;
    const fetchMock = mockFetch((url) => {
      if (url === `${base}/tables`) return jsonResponse([]);
      if (url === `${base}/views`)
        return jsonResponse([{ ...plainViewFixture, name: "a b/../c?d#e%" }]);
      return undefined;
    });
    renderApp(`/catalogs/analytics/namespaces/${encodeURIComponent(hostileNs)}`);

    const link = await screen.findByRole("link", { name: "a b/../c?d#e%" });
    expect(link).toHaveAttribute(
      "href",
      "/catalogs/analytics/namespaces/n%20s%2F%3F%23/views/a%20b%2F..%2Fc%3Fd%23e%25",
    );
    expect(fetchMock.mock.calls.some((c) => c[0] === `${base}/views`)).toBe(true);
  });

  it("renders hostile and malformed view rows as text", async () => {
    const markup = "<img src=x onerror=alert(1)>";
    const rows = [
      { ...plainViewFixture, name: markup, dialect: "<script>alert(2)</script>" },
      {
        ...trinoViewFixture,
        name: "commented",
        sql: JSON.stringify({ ...trinoDefinitionFixture, comment: "<svg/onload=alert(3)>" }),
      },
      // Not what the spec promises, and not a reason to lose the list.
      { name: "bare" },
      { ...plainViewFixture, name: null, dialect: null, view_uuid: null, sql: null },
      { ...trinoViewFixture, name: "broken", sql: '{"originalSql":' },
    ] as unknown as View[];
    serve(tablesFixture, rows);
    renderApp(page);

    expect(await screen.findByRole("link", { name: markup })).toBeInTheDocument();
    expect(screen.getByText("<svg/onload=alert(3)>")).toBeInTheDocument();
    expect(document.querySelector("img, script")).toBeNull();
    expect(document.querySelector('svg:not([aria-hidden="true"])')).toBeNull();

    for (const name of ["bare", "broken"]) {
      expect(textOfCells(rowOf(name)).slice(1)).toEqual([name, "—", "—", "—", "—", "—", "—"]);
    }
    expect(screen.getAllByRole("img", { name: "View" })).toHaveLength(5);
    // The tables are untouched by any of it.
    expect(await screen.findByRole("link", { name: "pageviews" })).toBeInTheDocument();
    expect(screen.getAllByRole("img", { name: "Table" })).toHaveLength(2);
  });
});
