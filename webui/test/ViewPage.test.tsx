import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { View } from "../src/api/types";
import {
  notFoundError,
  plainViewFixture,
  trinoDefinitionFixture,
  trinoViewFixture,
} from "./fixtures";
import { jsonResponse, mockFetch, renderApp } from "./helpers";

const viewsUrl = "/v1/catalogs/analytics/namespaces/events/views";
const viewsPage = "/catalogs/analytics/namespaces/events/views";

function serveView(name: string, body: unknown, status = 200) {
  return mockFetch((url) =>
    url === `${viewsUrl}/${encodeURIComponent(name)}` ? jsonResponse(body, status) : undefined,
  );
}

/** The value beside a description-list term. */
function field(term: string): HTMLElement {
  return screen.getByText(term, { selector: "dt" }).nextElementSibling as HTMLElement;
}

const definitionBox = (name: string) => screen.getByLabelText(name, { selector: "pre" });

describe("ViewPage", () => {
  it("shows a Trino view's decoded definition", async () => {
    serveView("daily_pageviews", trinoViewFixture);
    renderApp(`${viewsPage}/daily_pageviews`);

    // The heading says "view" in words, so its mark is decoration only.
    const heading = await screen.findByRole("heading", { level: 2, name: "daily_pageviews view" });
    expect(within(heading).queryByRole("img")).toBeNull();
    expect(heading.querySelector('.kind-icon[aria-hidden="true"] svg')).not.toBeNull();

    await screen.findByText("view_uuid");
    expect(field("dialect")).toHaveTextContent("trino");
    expect(field("view_uuid")).toHaveTextContent(trinoViewFixture.view_uuid);
    expect(screen.getByRole("button", { name: "Copy view_uuid" })).toBeInTheDocument();
    expect(field("default_catalog")).toHaveTextContent("analytics");
    expect(field("default_schema")).toHaveTextContent("events");
    // First line of the comment, the rest behind the usual control.
    expect(within(field("comment")).getByText("pageviews per day")).toBeInTheDocument();
    expect(within(field("comment")).getByRole("button", { name: "more" })).toBeInTheDocument();

    // The SQL as written, newlines and all, and none of the JSON around it.
    const sql = definitionBox("SQL");
    expect(sql.textContent).toBe(trinoDefinitionFixture.originalSql);
    expect(sql).toHaveClass("mono");
    expect(screen.getByRole("button", { name: "Copy SQL" })).toBeInTheDocument();
    expect(screen.queryByText(/originalSql/)).toBeNull();
    expect(screen.queryByRole("heading", { name: /Stored definition/ })).toBeNull();

    expect(screen.getByRole("heading", { level: 3, name: "Columns 2" })).toBeInTheDocument();
    const rows = screen.getAllByRole("row").map((r) =>
      Array.from(r.querySelectorAll("th, td")).map((c) => c.textContent),
    );
    expect(rows).toEqual([
      ["column", "type", "comment"],
      ["day", "timestamp(6) with time zone", "UTC day"],
      ["views", "bigint", "—"],
    ]);
  });

  it("copies the whole SQL, not the JSON document", async () => {
    const writeText = vi.fn(async () => undefined);
    serveView("daily_pageviews", trinoViewFixture);
    renderApp(`${viewsPage}/daily_pageviews`);
    const user = userEvent.setup();
    // After setup(): user-event installs its own clipboard stub.
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } });

    await user.click(await screen.findByRole("button", { name: "Copy SQL" }));
    expect(writeText).toHaveBeenCalledWith(trinoDefinitionFixture.originalSql);
  });

  it("shows another dialect's definition as the stored text", async () => {
    serveView("recent_clicks", plainViewFixture);
    renderApp(`${viewsPage}/recent_clicks`);

    expect(await screen.findByRole("heading", { level: 3, name: /Stored definition/ })).toBeInTheDocument();
    expect(definitionBox("Stored definition").textContent).toBe(plainViewFixture.sql);
    expect(field("dialect")).toHaveTextContent("duckdb");
    expect(screen.queryByText("default_catalog")).toBeNull();
    expect(screen.queryByRole("heading", { name: /Columns/ })).toBeNull();
    // Nothing is wrong with it, so nothing says so.
    expect(screen.queryByText(/Not a Trino view definition/)).toBeNull();
  });

  it("does not decode JSON stored under a dialect that is not trino", async () => {
    const view = { ...trinoViewFixture, dialect: "spark-3" };
    serveView("daily_pageviews", view);
    renderApp(`${viewsPage}/daily_pageviews`);

    await screen.findByRole("heading", { level: 3, name: /Stored definition/ });
    expect(definitionBox("Stored definition").textContent).toBe(view.sql);
    expect(field("dialect")).toHaveTextContent("spark-3");
    expect(screen.queryByText(/Not a Trino view definition/)).toBeNull();
  });

  it.each([
    ["malformed JSON", '{"originalSql":"SELECT 1","columns":['],
    ["JSON of the wrong shape", JSON.stringify({ originalSql: "SELECT 1", columns: [{ name: "a" }] })],
    ["JSON that is not an object", "[]"],
    ["plain SQL", "SELECT 1 AS a"],
  ])("falls back to the stored text for a trino view holding %s", async (_what, sql) => {
    serveView("daily_pageviews", { ...trinoViewFixture, sql });
    renderApp(`${viewsPage}/daily_pageviews`);

    await screen.findByRole("heading", { level: 3, name: /Stored definition/ });
    expect(definitionBox("Stored definition").textContent).toBe(sql);
    expect(
      screen.getByText("Not a Trino view definition document: showing the stored text."),
    ).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: /Columns/ })).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("surfaces a 404 for a view that does not exist", async () => {
    serveView("gone", notFoundError, 404);
    renderApp(`${viewsPage}/gone`);

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("404");
    expect(alert).toHaveTextContent("not_found");
    // The page still says what was asked for.
    expect(screen.getByRole("heading", { level: 2, name: "gone view" })).toBeInTheDocument();
    expect(screen.queryByText("view_uuid")).toBeNull();
  });

  it("surfaces a server refusal", async () => {
    serveView("daily_pageviews", { error: "backend_unavailable", detail: "try again" }, 503);
    renderApp(`${viewsPage}/daily_pageviews`);

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("backend_unavailable");
    expect(alert).toHaveTextContent("try again");
  });

  it("asks for a table-named view on the views route, never the tables one", async () => {
    const fetchMock = serveView("pageviews", { ...plainViewFixture, name: "pageviews" });
    renderApp(`${viewsPage}/pageviews`);

    await screen.findByRole("heading", { level: 2, name: "pageviews view" });
    await screen.findByText("view_uuid");
    const asked = fetchMock.mock.calls.map((c) => String(c[0]));
    expect(asked).toContain(`${viewsUrl}/pageviews`);
    expect(asked.some((u) => u.includes("/tables"))).toBe(false);
  });

  it("percent-encodes the view name it requests", async () => {
    const name = "a b/../c?d#e%";
    const fetchMock = serveView(name, { ...plainViewFixture, name });
    renderApp(`${viewsPage}/${encodeURIComponent(name)}`);

    expect(await screen.findByRole("heading", { level: 2, name: `${name} view` })).toBeInTheDocument();
    await screen.findByText("view_uuid");
    expect(fetchMock.mock.calls.map((c) => String(c[0]))).toContain(
      `${viewsUrl}/a%20b%2F..%2Fc%3Fd%23e%25`,
    );
  });

  it("renders hostile definitions as text, never markup", async () => {
    const markup = "<img src=x onerror=alert(1)><script>alert(2)</script>";
    serveView("daily_pageviews", {
      ...trinoViewFixture,
      sql: JSON.stringify({
        originalSql: `SELECT '${markup}'`,
        catalog: "<b>cat</b>",
        schema: "<i>ns</i>",
        comment: "<svg/onload=alert(3)>",
        columns: [{ name: "<u>c</u>", type: "<a href=x>t</a>", comment: markup }],
      }),
    });
    renderApp(`${viewsPage}/daily_pageviews`);

    await screen.findByText("view_uuid");
    expect(definitionBox("SQL").textContent).toBe(`SELECT '${markup}'`);
    expect(field("default_catalog").textContent).toBe("<b>cat</b>");
    expect(field("default_schema").textContent).toBe("<i>ns</i>");
    expect(screen.getByText("<svg/onload=alert(3)>")).toBeInTheDocument();
    expect(screen.getByText("<u>c</u>")).toBeInTheDocument();
    expect(screen.getByText("<a href=x>t</a>")).toBeInTheDocument();
    expect(document.querySelector("img, script, b, i, u, main a[href='x']")).toBeNull();
    expect(document.querySelector('svg:not([aria-hidden="true"])')).toBeNull();
  });

  it("renders a hostile raw definition as text", async () => {
    const sql = "</pre><img src=x onerror=alert(1)>";
    serveView("recent_clicks", { ...plainViewFixture, sql });
    renderApp(`${viewsPage}/recent_clicks`);

    await screen.findByText("view_uuid");
    expect(definitionBox("Stored definition").textContent).toBe(sql);
    expect(document.querySelector("img")).toBeNull();
  });

  it("tolerates a view with null and missing fields", async () => {
    serveView("bare", { name: "bare", dialect: null, sql: null } as unknown as View);
    renderApp(`${viewsPage}/bare`);

    await screen.findByText("view_uuid");
    expect(field("dialect")).toHaveTextContent("—");
    expect(field("view_uuid").textContent).toBe("—");
    expect(screen.queryByRole("button", { name: "Copy view_uuid" })).toBeNull();
    expect(screen.getByText("Empty.")).toBeInTheDocument();
    // Nothing to copy, so no control offering to.
    expect(screen.queryByRole("button", { name: "Copy definition" })).toBeNull();
  });

  it("clips a huge definition on screen and shows the rest on request", async () => {
    const sql = `SELECT '${"x".repeat(250_000)}' AS tail_marker`;
    serveView("recent_clicks", { ...plainViewFixture, sql });
    renderApp(`${viewsPage}/recent_clicks`);
    const user = userEvent.setup();

    await screen.findByText("view_uuid");
    expect(definitionBox("Stored definition").textContent).toHaveLength(200_000);
    expect(
      screen.getByText(/Showing the first 200,000 of 250,024 characters\./),
    ).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "show all" }));
    expect(definitionBox("Stored definition").textContent).toBe(sql);
    expect(screen.queryByRole("button", { name: "show all" })).toBeNull();
  });

  it("shows a huge Trino definition as its stored text rather than parsing it", async () => {
    // Past the decode cap: valid JSON, deliberately not read as such.
    const sql = JSON.stringify({ ...trinoDefinitionFixture, originalSql: "y".repeat(1024 * 1024) });
    serveView("daily_pageviews", { ...trinoViewFixture, sql });
    renderApp(`${viewsPage}/daily_pageviews`);

    await screen.findByRole("heading", { level: 3, name: /Stored definition/ });
    expect(definitionBox("Stored definition").textContent).toHaveLength(200_000);
    expect(screen.queryByText("default_catalog")).toBeNull();
    // Too large is not the same as malformed, and the note says which.
    expect(
      screen.getByText(/Too large to decode \(over 1,048,576 characters\): showing the stored text\./),
    ).toBeInTheDocument();
    expect(screen.queryByText(/Not a Trino view definition document/)).toBeNull();
  });

  it("says a small undecodable trino definition is not a document", async () => {
    serveView("daily_pageviews", { ...trinoViewFixture, sql: "SELECT 1" });
    renderApp(`${viewsPage}/daily_pageviews`);

    await screen.findByRole("heading", { level: 3, name: /Stored definition/ });
    expect(
      screen.getByText(/Not a Trino view definition document: showing the stored text\./),
    ).toBeInTheDocument();
    expect(screen.queryByText(/Too large to decode/)).toBeNull();
  });

  it("does not cut a surrogate pair when it clips a definition", async () => {
    // The pair's high half sits on the last shown index, so the clip
    // stops one short of it.
    const sql = `${"x".repeat(199_999)}\u{1F600}${"y".repeat(100)}`;
    serveView("recent_clicks", { ...plainViewFixture, sql });
    renderApp(`${viewsPage}/recent_clicks`);

    await screen.findByText("view_uuid");
    const shown = definitionBox("Stored definition").textContent ?? "";
    expect(shown).toHaveLength(199_999);
    expect(shown.endsWith("x")).toBe(true);
    expect(screen.getByText(/Showing the first 199,999 of 200,101 characters\./)).toBeInTheDocument();
  });

  it("requests no view under a remote schema and says views are unavailable", async () => {
    const fetchMock = mockFetch((url) =>
      url === "/v1/catalogs/analytics/namespaces/events"
        ? jsonResponse({ name: "events", remote: true })
        : undefined,
    );
    renderApp(`${viewsPage}/recent_clicks`);

    expect(
      await screen.findByText("Views are not available for a remote schema."),
    ).toBeInTheDocument();
    const urls = fetchMock.mock.calls.map(([input]) => String(input));
    expect(urls.some((u) => u.includes("/views"))).toBe(false);
  });

  it("shows the namespace error when the schema cannot be classified", async () => {
    const fetchMock = mockFetch((url) =>
      url === "/v1/catalogs/analytics/namespaces/events" ? jsonResponse(notFoundError, 404) : undefined,
    );
    renderApp(`${viewsPage}/recent_clicks`);

    expect(await screen.findByRole("alert")).toBeInTheDocument();
    const urls = fetchMock.mock.calls.map(([input]) => String(input));
    expect(urls.some((u) => u.includes("/views"))).toBe(false);
  });
});
