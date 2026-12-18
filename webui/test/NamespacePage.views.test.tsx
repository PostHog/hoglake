import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import type { View } from "../src/api/types";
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

function serve(tables: Response | (() => Response), views: Response | (() => Response)) {
  const answer = (r: Response | (() => Response)) => (typeof r === "function" ? r() : r);
  return mockFetch((url) => {
    if (url === tablesUrl) return answer(tables);
    if (url === viewsUrl) return answer(views);
    return undefined;
  });
}

const rowOf = (name: string) => screen.getByRole("link", { name }).closest("tr")!;
const viewNames = () =>
  screen
    .getAllByRole("link")
    .filter((a) => a.getAttribute("href")?.includes("/views/"))
    .map((a) => a.textContent);

describe("NamespacePage views", () => {
  it("lists tables and views, each under its own heading and mark", async () => {
    serve(jsonResponse(tablesFixture), jsonResponse(viewsFixture));
    renderApp(page);

    const view = await screen.findByRole("link", { name: "daily_pageviews" });
    expect(view).toHaveAttribute("href", `${page}/views/daily_pageviews`);
    expect(screen.getByRole("link", { name: "pageviews" })).toHaveAttribute(
      "href",
      `${page}/tables/pageviews`,
    );
    expect(screen.getByRole("heading", { level: 3, name: "Tables" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { level: 3, name: "Views" })).toBeInTheDocument();

    // The mark is beside the name, not inside the link: the link's name
    // stays the object's name.
    for (const name of ["pageviews", "clicks"]) {
      expect(within(rowOf(name)).getByRole("img", { name: "Table" })).toHaveAttribute("title", "Table");
      expect(within(rowOf(name)).queryByRole("img", { name: "View" })).toBeNull();
    }
    for (const name of ["daily_pageviews", "recent_clicks"]) {
      expect(within(rowOf(name)).getByRole("img", { name: "View" })).toHaveAttribute("title", "View");
      expect(within(rowOf(name)).queryByRole("img", { name: "Table" })).toBeNull();
    }
    // Every drawn icon is hidden; only its wrapper is announced.
    expect(document.querySelector('svg:not([aria-hidden="true"])')).toBeNull();

    // A Trino view's comment comes out of its definition, clamped to its
    // first line like a table's; another dialect has none to show.
    const trino = within(rowOf("daily_pageviews"));
    expect(trino.getByText("trino")).toBeInTheDocument();
    expect(trino.getByText("pageviews per day")).toBeInTheDocument();
    expect(trino.queryByText(/rebuilt from the raw table/)).toBeNull();
    const plain = Array.from(rowOf("recent_clicks").querySelectorAll("td"));
    expect(plain.map((td) => td.textContent)).toEqual(["recent_clicks", "duckdb", "—"]);
    // The definition itself belongs to the view's page, not the listing.
    expect(screen.queryByText(/SELECT/)).toBeNull();
  });

  it("keeps the tables when the views request fails", async () => {
    serve(jsonResponse(tablesFixture), jsonResponse(unavailable, 503));
    renderApp(page);

    expect(await screen.findByRole("link", { name: "pageviews" })).toBeInTheDocument();
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("503");
    expect(alert).toHaveTextContent("backend_unavailable");
    expect(screen.getByText("1,234,567")).toBeInTheDocument();
    expect(screen.queryByText("No views in this namespace.")).toBeNull();
  });

  it("keeps the views when the tables request fails", async () => {
    serve(jsonResponse(unavailable, 503), jsonResponse(viewsFixture));
    renderApp(page);

    expect(await screen.findByRole("link", { name: "daily_pageviews" })).toBeInTheDocument();
    expect(await screen.findByRole("alert")).toHaveTextContent("backend_unavailable");
    expect(screen.queryByText("No tables in this namespace.")).toBeNull();
  });

  it("reports each list's failure on its own", async () => {
    serve(jsonResponse(notFoundError, 404), jsonResponse(unavailable, 503));
    renderApp(page);

    await waitFor(() =>
      expect(screen.getAllByRole("alert").map((a) => a.textContent)).toEqual([
        expect.stringContaining("not_found"),
        expect.stringContaining("backend_unavailable"),
      ]),
    );
  });

  it("says so when the namespace has no views", async () => {
    serve(jsonResponse(tablesFixture), jsonResponse([]));
    renderApp(page);

    expect(await screen.findByText("No views in this namespace.")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "pageviews" })).toBeInTheDocument();
    expect(screen.queryByText("No tables in this namespace.")).toBeNull();
    expect(screen.queryByRole("img", { name: "View" })).toBeNull();
  });

  it("says so when the namespace has views and no tables", async () => {
    serve(jsonResponse([]), jsonResponse(viewsFixture));
    renderApp(page);

    expect(await screen.findByText("No tables in this namespace.")).toBeInTheDocument();
    expect(await screen.findByRole("link", { name: "recent_clicks" })).toBeInTheDocument();
    expect(screen.queryByText("No views in this namespace.")).toBeNull();
  });

  it("loads the two lists independently", async () => {
    let release!: (r: Response) => void;
    const held = new Promise<Response>((resolve) => (release = resolve));
    const fetchMock = serve(jsonResponse(tablesFixture), jsonResponse(viewsFixture));
    const answer = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation((input, init) => (input === viewsUrl ? held : answer(input, init)));
    renderApp(page);

    // Tables are on screen while the views request is still out.
    expect(await screen.findByRole("link", { name: "pageviews" })).toBeInTheDocument();
    expect(screen.getAllByTestId("skeleton")).toHaveLength(1);
    expect(screen.queryByRole("link", { name: "daily_pageviews" })).toBeNull();

    release(jsonResponse(viewsFixture));
    expect(await screen.findByRole("link", { name: "daily_pageviews" })).toBeInTheDocument();
    expect(screen.queryByTestId("skeleton")).toBeNull();
  });

  it("does not ask for views when the namespace itself cannot be read", async () => {
    const fetchMock = mockFetch((url) => {
      if (url === ns) return jsonResponse(unavailable, 503);
      if (url === tablesUrl) return jsonResponse(tablesFixture);
      return undefined;
    });
    renderApp(page);

    expect(
      await screen.findByText("Views: not loaded, the namespace could not be read."),
    ).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "pageviews" })).toBeInTheDocument();
    expect(fetchMock.mock.calls.some((c) => c[0] === viewsUrl)).toBe(false);
  });

  it("shows a table and a view of one name as two objects", async () => {
    // One name scope on the server, so this should not happen; the page
    // must still not merge them if it does.
    serve(jsonResponse(tablesFixture), jsonResponse([{ ...trinoViewFixture, name: "pageviews" }]));
    renderApp(page);

    await screen.findByRole("img", { name: "View" });
    const links = screen.getAllByRole("link", { name: "pageviews" });
    expect(links.map((a) => a.getAttribute("href"))).toEqual([
      `${page}/tables/pageviews`,
      `${page}/views/pageviews`,
    ]);
    expect(within(links[0].closest("tr")!).getByRole("img", { name: "Table" })).toBeInTheDocument();
    expect(within(links[1].closest("tr")!).getByRole("img", { name: "View" })).toBeInTheDocument();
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
    serve(jsonResponse(tablesFixture), jsonResponse(rows));
    renderApp(page);

    expect(await screen.findByRole("link", { name: markup })).toBeInTheDocument();
    expect(screen.getByText("<script>alert(2)</script>")).toBeInTheDocument();
    expect(screen.getByText("<svg/onload=alert(3)>")).toBeInTheDocument();
    expect(document.querySelector("img, script")).toBeNull();
    expect(document.querySelector('svg:not([aria-hidden="true"])')).toBeNull();

    expect(Array.from(rowOf("bare").querySelectorAll("td")).map((td) => td.textContent)).toEqual([
      "bare",
      "—",
      "—",
    ]);
    expect(Array.from(rowOf("broken").querySelectorAll("td")).map((td) => td.textContent)).toEqual([
      "broken",
      "trino",
      "—",
    ]);
    // The nameless row is listed, marked, and not linked anywhere.
    expect(screen.getAllByRole("img", { name: "View" })).toHaveLength(5);
    expect(viewNames()).toEqual([markup, "commented", "bare", "broken"]);
    // The tables are untouched by any of it.
    expect(screen.getByRole("link", { name: "pageviews" })).toBeInTheDocument();
  });

  it("sorts the views without reordering the tables", async () => {
    serve(jsonResponse(tablesFixture), jsonResponse(viewsFixture));
    renderApp(page);
    const user = userEvent.setup();

    await screen.findByRole("link", { name: "daily_pageviews" });
    expect(viewNames()).toEqual(["daily_pageviews", "recent_clicks"]);
    const table = rowOf("daily_pageviews").closest("table")!;
    const header = within(table).getByRole("columnheader", { name: /name/ });
    expect(header).toHaveAttribute("aria-sort", "none");

    // First click is descending, as on the tables list.
    await user.click(within(header).getByRole("button"));
    expect(header).toHaveAttribute("aria-sort", "descending");
    expect(viewNames()).toEqual(["recent_clicks", "daily_pageviews"]);
    await user.click(within(header).getByRole("button"));
    expect(viewNames()).toEqual(["daily_pageviews", "recent_clicks"]);

    await user.click(within(table).getByRole("button", { name: /dialect/ }));
    expect(viewNames()).toEqual(["daily_pageviews", "recent_clicks"]);

    const tableNames = screen
      .getAllByRole("link")
      .filter((a) => a.getAttribute("href")?.includes("/tables/"))
      .map((a) => a.textContent);
    expect(tableNames).toEqual(["pageviews", "clicks"]);
  });
});
