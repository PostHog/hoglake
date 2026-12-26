import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { catalogsFixture, notFoundError } from "./fixtures";
import { bigIntCatalogsWireBody } from "./fixtures.adversarial";
import { jsonResponse, mockFetch, renderApp } from "./helpers";

describe("CatalogsPage", () => {
  it("lists catalogs with data_path, head snapshot, and schema version", async () => {
    mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
    );
    renderApp("/");
    expect(await screen.findByText("analytics")).toBeInTheDocument();
    expect(screen.getByText("s3://hog-lake/analytics")).toBeInTheDocument();
    expect(screen.getByText("4211")).toBeInTheDocument();
    expect(screen.getByText("scratch")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Create catalog" })).toBeInTheDocument();
  });

  it("truncates data_path like the other storage paths, with the full path on hover and copy", async () => {
    // jsdom applies no stylesheet, so this pins the markup the
    // truncation hangs on: the path-cell / path-text pair, the whole
    // path in the tooltip, and a copy button that names its row.
    mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
    );
    renderApp("/");
    const text = (await screen.findByText("s3://hog-lake/analytics")).closest(".path-text");
    expect(text).toHaveAttribute("title", "s3://hog-lake/analytics");
    expect(text?.closest("td")).toHaveClass("path-cell");
    // The path sits in a left-to-right isolate: without it the rtl
    // truncation moves a trailing "/" to the front of the path.
    expect(text?.querySelector("bdi")).toHaveAttribute("dir", "ltr");
    expect(
      screen.getByRole("button", { name: "Copy analytics data_path" }),
    ).toBeInTheDocument();
  });

  it("shows the empty state when no catalogs exist", async () => {
    mockFetch((url) => (url === "/v1/catalogs" ? jsonResponse([]) : undefined));
    renderApp("/");
    expect(await screen.findByText("No catalogs yet.")).toBeInTheDocument();
  });

  it("surfaces the ApiError detail when the list fails", async () => {
    mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(notFoundError, 404) : undefined,
    );
    renderApp("/");
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("not_found");
    expect(alert).toHaveTextContent("catalog 'nope' does not exist");
    expect(alert).toHaveTextContent("404");
  });
});

describe("catalog totals", () => {
  it("shows tables, rows and size from the sampler", async () => {
    mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
    );
    renderApp("/");

    expect(await screen.findByText("analytics")).toBeInTheDocument();
    expect(screen.getByText("42")).toBeInTheDocument();
    expect(screen.getByText("5.0 GiB")).toBeInTheDocument();
  });

  it("shows and sorts namespace_count next to tables, with em dash when unsampled", async () => {
    mockFetch((url) =>
      url === "/v1/catalogs"
        ? jsonResponse([
            {
              name: "small",
              data_path: "s3://hog-lake/small",
              head_snapshot_id: "3",
              schema_version: "1",
              namespace_count: "2",
              table_count: "10",
            },
            {
              name: "large",
              data_path: "s3://hog-lake/large",
              head_snapshot_id: "4",
              schema_version: "1",
              namespace_count: "15",
              table_count: "412",
            },
            {
              name: "unsampled",
              data_path: "s3://hog-lake/unsampled",
              head_snapshot_id: "1",
              schema_version: "1",
            },
          ])
        : undefined,
    );
    renderApp("/");
    const user = userEvent.setup();

    const largeRow = (await screen.findByText("large")).closest("tr")!;
    expect(largeRow.textContent).toContain("15");
    const unsampledRow = screen.getByText("unsampled").closest("tr")!;
    expect(unsampledRow.textContent).toContain("—");

    const nsButton = screen.getByRole("button", { name: /^namespaces/ });
    await user.click(nsButton);
    const names = () =>
      screen
        .getAllByRole("row")
        .slice(1)
        .map((r) => r.querySelector("td:first-child")?.textContent ?? "")
        .filter((t) => t !== "");
    expect(names()).toEqual(["large", "small", "unsampled"]);
  });

  it("renders a row count above 2^53 exactly", async () => {
    // Fed as RAW WIRE TEXT with an unquoted number, because the
    // precision is lost (or kept) in the JSON parse: a fixture holding
    // the string already would pass even with the key missing from
    // INT64_FIELDS, proving nothing. 9007199254740993 is odd, so any
    // trip through a JS number shows up as ...92.
    mockFetch((url) =>
      url === "/v1/catalogs"
        ? new Response(bigIntCatalogsWireBody, {
            status: 200,
            headers: { "Content-Type": "application/json" },
          })
        : undefined,
    );
    renderApp("/");

    expect(await screen.findByText("analytics")).toBeInTheDocument();
    expect(screen.getByText("9,007,199,254,740,993")).toBeInTheDocument();
  });

  it("renders an em dash for a catalog the sampler has not reached", async () => {
    // Absent totals mean "not sampled yet", not "empty" — showing 0
    // would assert the catalog holds nothing, which is a different and
    // possibly false claim.
    mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
    );
    renderApp("/");

    const row = (await screen.findByText("scratch")).closest("tr");
    expect(row?.textContent).toContain("—");
    expect(row?.textContent).not.toContain("0 B");
  });

  it("keeps an unsampled catalog out of the top of a largest-first sort", async () => {
    // An em dash is not a size. Sorting by size descending must show the
    // biggest catalog first — a blank that merely compares as "smallest"
    // would flip to the TOP here and read as the largest catalog having
    // no size at all.
    mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
    );
    renderApp("/");
    const user = userEvent.setup();
    await screen.findByText("analytics");

    const names = () =>
      screen
        .getAllByRole("row")
        .slice(1)
        .map((r) => r.querySelector("td:first-child")?.textContent ?? "")
        .filter((t) => t !== "");

    const size = screen.getByRole("button", { name: /^size/ });
    await user.click(size);
    expect(names()).toEqual(["analytics", "scratch"]);
    // And still last the other way round, where "smallest first" would
    // otherwise be its natural home.
    await user.click(size);
    expect(names()).toEqual(["analytics", "scratch"]);
  });

  it("renders the oldest snapshot as a live age, em dash until sampled", async () => {
    // Pinned so the fixture's 2026-09-16 instant reads as a clean single
    // unit (3d 5h → "3d"). shouldAdvanceTime lets React Query's async
    // polling still run under fake timers (otherwise findByText never
    // resolves); the clock advances only by the test's real ms.
    vi.useFakeTimers({ shouldAdvanceTime: true });
    vi.setSystemTime(new Date("2026-09-19T05:00:00Z"));
    try {
      mockFetch((url) =>
        url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
      );
      renderApp("/");

      const analytics = (await screen.findByText("analytics")).closest("tr")!;
      // The oldest-snapshot cell (second-to-last, before schema_version)
      // shows a single rounded unit — no finer part after it.
      const cells = analytics.querySelectorAll("td");
      const ageCell = cells[cells.length - 2];
      expect(ageCell.textContent).toBe("3d");
      // The exact instant is in that cell's title, for the operator who
      // wants it.
      expect(ageCell.getAttribute("title")).toBe("2026-09-16T00:00:00Z");

      // Unsampled: an unknown age is an em dash, never "0s".
      const scratch = screen.getByText("scratch").closest("tr")!;
      const lastCells = scratch.querySelectorAll("td");
      // second-to-last cell is the oldest-snapshot column
      expect(lastCells[lastCells.length - 2].textContent).toBe("—");
    } finally {
      vi.useRealTimers();
    }
  });

  it("sorts by oldest snapshot: first click surfaces the oldest, unsampled last", async () => {
    mockFetch((url) =>
      url === "/v1/catalogs"
        ? jsonResponse([
            {
              name: "newer",
              data_path: "s3://hog-lake/newer",
              head_snapshot_id: "3",
              schema_version: "1",
              table_count: "1",
              live_rows: "1",
              live_size_bytes: "1",
              oldest_snapshot_time: "2026-09-18T00:00:00Z",
            },
            ...catalogsFixture, // analytics (older) + scratch (unsampled)
          ])
        : undefined,
    );
    renderApp("/");
    const user = userEvent.setup();
    await screen.findByText("newer");

    const names = () =>
      screen
        .getAllByRole("row")
        .slice(1)
        .map((r) => r.querySelector("td:first-child")?.textContent ?? "")
        .filter((t) => t !== "");

    await user.click(screen.getByRole("button", { name: /^oldest_snapshot/ }));
    // analytics (2026-09-16) is older than newer (2026-09-18); scratch
    // has no snapshot time and stays last, not at the "oldest" top.
    expect(names()).toEqual(["analytics", "newer", "scratch"]);
  });

  it("sorts row counts that are the same double, in the order the data says", async () => {
    // "smaller" holds 2^53 and analytics 2^53+1 — ONE apart, and the
    // same double. It is listed FIRST, so a comparator that ties them
    // leaves it first (the sort is stable) and the wrong answer is the
    // one that looks untouched.
    mockFetch((url) =>
      url === "/v1/catalogs"
        ? jsonResponse([
            {
              name: "smaller",
              data_path: "s3://hog-lake/smaller",
              head_snapshot_id: "9",
              schema_version: "1",
              table_count: "1",
              live_rows: "9007199254740992",
              live_size_bytes: "1024",
            },
            ...catalogsFixture,
          ])
        : undefined,
    );
    renderApp("/");
    const user = userEvent.setup();
    await screen.findByText("smaller");

    await user.click(screen.getByRole("button", { name: /^rows/ }));
    const names = screen
      .getAllByRole("row")
      .slice(1)
      .map((r) => r.querySelector("td:first-child")?.textContent ?? "")
      .filter((t) => t !== "");
    // analytics (2^53+1) above smaller (2^53) — a distinction no double
    // can make — and unsampled scratch last regardless.
    expect(names).toEqual(["analytics", "smaller", "scratch"]);
  });
});

// Every snapshot id in the console dates itself on hover; the listing's
// head column is the densest place that has to stay a sortable number.
describe("snapshot id tooltips", () => {
  const probe = "/v1/catalogs/analytics/snapshots?after=4210&limit=1";

  it("dates head_snapshot_id on hover, and not before", async () => {
    const fetchMock = mockFetch((url) => {
      if (url === "/v1/catalogs") return jsonResponse(catalogsFixture);
      if (url === probe)
        return jsonResponse({
          snapshots: [
            {
              snapshot_id: "4211",
              snapshot_time: "2026-09-04T10:17:00Z",
              schema_version: "7",
            },
          ],
          has_more: true,
        });
      return undefined;
    });
    renderApp("/");
    const user = userEvent.setup();

    const head = await screen.findByText("4211");
    // The id went through the component, and the cell keeps the classes
    // the sortable numeric column is built on.
    expect(head).toHaveAttribute("data-snapshot-id", "4211");
    expect(head.closest("td")).toHaveClass("num", "mono");
    // Lazy: a listing of catalogs asks for NO snapshot of any of them —
    // asserted over every URL, not just this row's, because a probe for
    // another row's id would otherwise slip through.
    const asked = () => fetchMock.mock.calls.map((c) => String(c[0]));
    expect(asked().some((u) => u.includes("after="))).toBe(false);

    // Nothing opens until the hover settles; the box and the instant then
    // arrive together.
    await user.hover(head);
    const instant = await screen.findByText("2026-09-04 10:17:00Z");
    expect(instant.closest('[role="tooltip"]')).not.toBeNull();
    expect(asked().filter((u) => u.includes("after="))).toEqual([probe]);
    // The row's own link is untouched by the wrapper.
    expect(screen.getByRole("link", { name: "analytics" })).toHaveAttribute(
      "href",
      "/catalogs/analytics",
    );
  });
});
