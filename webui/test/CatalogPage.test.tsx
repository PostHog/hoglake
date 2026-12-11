import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Link, MemoryRouter, useLocation, useNavigate } from "react-router-dom";
import { describe, expect, it } from "vitest";
import { App } from "../src/App";
import {
  COMPACTION_MESSAGE,
  MILLPOND_SUMMARY,
  catalogOptionsFixture,
  catalogOptionsNoExpiryFixture,
  catalogsFixture,
  conflictError,
  namespacesFixture,
  snapshotsMessagesPage,
  snapshotsPage1,
  snapshotsPage2,
} from "./fixtures";
import type { Namespace } from "../src/api/types";
import { jsonResponse, mockFetch, renderApp } from "./helpers";

const base = "/v1/catalogs/analytics";

// head_snapshot_id is 4211, so the timeline's first page asks for
// everything below head+1 = 4212, newest first.
function happyHandler(url: string): Response | undefined {
  if (url === base) return jsonResponse(catalogsFixture[0]);
  if (url === `${base}/options`) return jsonResponse(catalogOptionsFixture);
  if (url === `${base}/namespaces`) return jsonResponse(namespacesFixture);
  if (url === `${base}/snapshots?before=4212&limit=50`)
    return jsonResponse(snapshotsPage1);
  if (url === `${base}/snapshots?before=4210&limit=50`)
    return jsonResponse(snapshotsPage2);
  return undefined;
}

describe("CatalogPage", () => {
  it("renders namespaces and the snapshot timeline newest-first with change badges", async () => {
    mockFetch(happyHandler);
    renderApp("/catalogs/analytics");

    expect(await screen.findByText("events")).toBeInTheDocument();
    expect(screen.getByText("sessions")).toBeInTheDocument();

    // Snapshots: head (4211) sorts above 4210.
    expect(await screen.findByText("4210")).toBeInTheDocument();
    const rows = screen.getAllByRole("row");
    const idx4211 = rows.findIndex((r) => r.textContent?.includes("4211"));
    const idx4210 = rows.findIndex((r) => r.textContent?.includes("4210"));
    expect(idx4211).toBeGreaterThan(-1);
    expect(idx4211).toBeLessThan(idx4210);

    expect(screen.getByText("ops")).toBeInTheDocument();
    expect(screen.getByText("create table events.clicks")).toBeInTheDocument();
    expect(screen.getByText("table_created")).toBeInTheDocument();
    expect(screen.getByText("files_added")).toBeInTheDocument();

    // has_more=true → Load more is offered.
    expect(screen.getByRole("button", { name: "Load more" })).toBeInTheDocument();
  });

  it("shows the catalog's per-catalog expiry and floor settings in the header", async () => {
    mockFetch(happyHandler);
    renderApp("/catalogs/analytics");

    // expiry renders the retention window as a duration (604800s = 7d).
    const expiry = await screen.findByText("expiry", { selector: "dt" });
    expect(expiry.nextElementSibling).toHaveTextContent("7d");

    // consumer_floor on; earliest_snapshot_id shown.
    const floor = screen.getByText("consumer_floor", { selector: "dt" });
    expect(floor.nextElementSibling).toHaveTextContent("on");
    const earliest = screen.getByText("earliest_snapshot_id", { selector: "dt" });
    expect(earliest.nextElementSibling).toHaveTextContent("4099");
  });

  it("reads expiry as off when the catalog has no retention window", async () => {
    mockFetch((url) => {
      const [path] = url.split("?");
      if (path === base) return jsonResponse(catalogsFixture[0]);
      if (path === `${base}/options`)
        return jsonResponse(catalogOptionsNoExpiryFixture);
      if (path === `${base}/namespaces`) return jsonResponse(namespacesFixture);
      return undefined;
    });
    renderApp("/catalogs/analytics");

    // No retention window → "disabled" (matching the maintenance page's
    // word for the identical field), not a duration; consumer_floor off.
    const expiry = await screen.findByText("expiry", { selector: "dt" });
    expect(expiry.nextElementSibling).toHaveTextContent("disabled");
    const floor = screen.getByText("consumer_floor", { selector: "dt" });
    expect(floor.nextElementSibling).toHaveTextContent("off");
  });

  it("pages the timeline older via before/limit when Load more is clicked", async () => {
    const fetchMock = mockFetch(happyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await user.click(await screen.findByRole("button", { name: "Load more" }));
    expect(await screen.findByText("append 3 files")).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalledWith(
      `${base}/snapshots?before=4210&limit=50`,
      expect.anything(),
    );
    // No request ever combined the descending cursor with `after`.
    const urls = fetchMock.mock.calls.map((c) => String(c[0]));
    expect(urls.some((u) => u.includes("after="))).toBe(false);
    // Page 2 ends the feed.
    expect(screen.queryByRole("button", { name: "Load more" })).not.toBeInTheDocument();
  });

  it("shows the ApiError detail inline when namespace creation conflicts", async () => {
    mockFetch((url, init) => {
      if (url === `${base}/namespaces` && init?.method === "POST")
        return jsonResponse(conflictError, 409);
      return happyHandler(url);
    });
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await screen.findByText("events");
    await user.type(screen.getByLabelText("name"), "events");
    await user.click(screen.getByRole("button", { name: "Create" }));

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("conflict");
    expect(alert).toHaveTextContent("catalog 'analytics' already exists");
  });

  it("rejects an invalid namespace name client-side without a POST", async () => {
    const fetchMock = mockFetch(happyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await screen.findByText("events");
    await user.type(screen.getByLabelText("name"), "9starts-with-digit");
    expect(
      await screen.findByText(
        "name must start with a letter or underscore and use only letters, digits, underscore, or hyphen",
      ),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Create" })).toBeDisabled();
    const posts = fetchMock.mock.calls.filter(
      (c) => (c[1] as RequestInit | undefined)?.method === "POST",
    );
    expect(posts).toHaveLength(0);
  });

  it("surfaces a server 422 inline if an invalid name slips through", async () => {
    mockFetch((url, init) => {
      if (url === `${base}/namespaces` && init?.method === "POST")
        return jsonResponse(
          {
            error: "validation_failed",
            detail: "name must match ^[A-Za-z_][A-Za-z0-9_-]{0,127}$",
          },
          422,
        );
      return happyHandler(url);
    });
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await screen.findByText("events");
    // Passes the client-side pattern; the server still rejects (e.g. a
    // reserved name or a stricter server build).
    await user.type(screen.getByLabelText("name"), "valid_name");
    await user.click(screen.getByRole("button", { name: "Create" }));

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("422");
    expect(alert).toHaveTextContent("validation_failed");
    expect(alert).toHaveTextContent(
      "name must match ^[A-Za-z_][A-Za-z0-9_-]{0,127}$",
    );
  });
});

// A millpond snapshot message is a summary line plus an offsets block of
// up to 16 KiB. The timeline shows line 1 and folds the rest away.
describe("CatalogPage snapshot messages", () => {
  function messagesHandler(url: string): Response | undefined {
    if (url === base) return jsonResponse(catalogsFixture[0]);
    if (url === `${base}/namespaces`) return jsonResponse(namespacesFixture);
    if (url === `${base}/snapshots?before=4212&limit=50`)
      return jsonResponse(snapshotsMessagesPage);
    return undefined;
  }

  /**
   * The timeline row for one snapshot id, once the table has painted.
   * The gate is the compaction message rather than an id: the catalog
   * header prints head_snapshot_id too, so "4211" is not unique text.
   */
  async function snapshotRow(id: string) {
    await screen.findByText(COMPACTION_MESSAGE);
    const row = screen
      .getAllByRole("row")
      .find((r) => r.firstElementChild?.textContent === id);
    if (!row) throw new Error(`no timeline row for snapshot ${id}`);
    return within(row);
  }

  it("leaves a one-line compaction message bare, with no expand control", async () => {
    mockFetch(messagesHandler);
    renderApp("/catalogs/analytics");

    const row = await snapshotRow("4209");
    expect(row.getByText(COMPACTION_MESSAGE)).toBeInTheDocument();
    // No control of any kind in that row: the message is all there is.
    expect(row.queryByRole("button")).toBeNull();
  });

  it("collapses a two-line message to line 1 and counts the hidden ranges", async () => {
    mockFetch(messagesHandler);
    renderApp("/catalogs/analytics");

    const row = await snapshotRow("4211");
    expect(row.getByText(MILLPOND_SUMMARY)).toBeInTheDocument();
    // The offsets block is nowhere in the DOM while collapsed.
    expect(screen.queryByText(/p0:41200-83999/)).toBeNull();

    const toggle = row.getByRole("button", { name: "+32 ranges" });
    expect(toggle).toHaveAttribute("aria-expanded", "false");
  });

  it("expands to the full message with a copy control, then collapses again", async () => {
    mockFetch(messagesHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    const row = await snapshotRow("4211");
    await user.click(row.getByRole("button", { name: "+32 ranges" }));

    // Whole message, offsets block included, plus a one-click copy of it.
    const full = row.getByText(/p0:41200-83999/);
    expect(full).toHaveTextContent(MILLPOND_SUMMARY);
    expect(full).toHaveTextContent("(32)");
    expect(row.getByRole("button", { name: "Copy message" })).toBeInTheDocument();

    const less = row.getByRole("button", { name: "less" });
    expect(less).toHaveAttribute("aria-expanded", "true");
    await user.click(less);
    expect(screen.queryByText(/p0:41200-83999/)).toBeNull();
    // The row keeps its place: the summary line is back, not an empty cell.
    expect(row.getByText(MILLPOND_SUMMARY)).toBeInTheDocument();
  });

  it("carries millpond's own (+k more) truncation into the label", async () => {
    mockFetch(messagesHandler);
    renderApp("/catalogs/analytics");

    const row = await snapshotRow("4210");
    expect(row.getByRole("button", { name: "+8 more" })).toBeInTheDocument();
  });

  it("toggles from the keyboard", async () => {
    mockFetch(messagesHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    const row = await snapshotRow("4211");
    row.getByRole("button", { name: "+32 ranges" }).focus();
    await user.keyboard("{Enter}");
    expect(row.getByText(/p0:41200-83999/)).toBeInTheDocument();

    row.getByRole("button", { name: "less" }).focus();
    await user.keyboard(" ");
    expect(screen.queryByText(/p0:41200-83999/)).toBeNull();
  });
});

// The catalog page shows four ids: head and the expiry floor in the
// header, and one per timeline row. The timeline's rows already print the
// commit time in the next column, so those must cost no request.
describe("CatalogPage snapshot id tooltips", () => {
  it("wires the header ids to the lookup and the timeline ids to their own time", async () => {
    const fetchMock = mockFetch(happyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    // Header: head_snapshot_id and earliest_snapshot_id both went through
    // the component.
    const floorDt = await screen.findByText("earliest_snapshot_id", {
      selector: "dt",
    });
    const floor = within(floorDt.nextElementSibling as HTMLElement).getByText(
      "4099",
    );
    expect(floor).toHaveAttribute("data-snapshot-id", "4099");
    const headDt = screen.getByText("head_snapshot_id", { selector: "dt" });
    expect(
      within(headDt.nextElementSibling as HTMLElement).getByText("4211"),
    ).toHaveAttribute("data-snapshot-id", "4211");

    // A timeline row's id: hovering it shows the time the row already
    // holds, with no snapshot lookup behind it. Gated on a message rather
    // than an id — the header prints "4211" too.
    await screen.findByText("append 1 file");
    const row = screen
      .getAllByRole("row")
      .find((r) => r.firstElementChild?.textContent === "4210")!;
    const id = within(row).getByText("4210");
    expect(id).toHaveAttribute("data-snapshot-id", "4210");
    await user.hover(id);
    const tip = await screen.findByRole("tooltip");
    expect(tip).toHaveTextContent("2026-09-04 10:16:00Z");
    // And the header's head id, which IS the timeline's top row, is
    // answered out of the cache the timeline seeded — hovering it must not
    // ask the server for an instant already rendered on this page.
    await user.unhover(id);
    const headId = within(headDt.nextElementSibling as HTMLElement).getByText(
      "4211",
    );
    const headWrapper = headId.closest(".snapshot-id") as HTMLElement;
    await user.hover(headWrapper);
    // Scoped to the header's own wrapper — the tooltip is a child of it —
    // because head's commit time is ALSO printed in the timeline's time
    // column, which is the whole point: the instant is already on screen.
    // Seeded, so it is in the box the moment the box opens.
    const seeded = await within(headWrapper).findByRole("tooltip");
    expect(seeded).toHaveTextContent("2026-09-04 10:17:00Z");

    // Only the timeline's own paging requests were made — no ?after= probe.
    const asked = fetchMock.mock.calls.map((c) => String(c[0]));
    expect(asked.some((u) => u.includes("after="))).toBe(false);
  });
});

describe("CatalogPage namespaces panel", () => {
  // 120 per-team namespaces in an order no sort produces, one plain name,
  // and two remote schemas, one of which sorts first by name: 123 in all,
  // more than two pages of 50.
  const many: Namespace[] = [
    ...Array.from({ length: 120 }, (_, i) => ({ name: `team_${((i * 37) % 120) + 1}` })),
    { name: "team_150522", remote: true },
    { name: "Events" },
    { name: "alpha_remote", remote: true },
  ];

  const namespacesOf = (list: Namespace[]) => (url: string) =>
    url === `${base}/namespaces` ? jsonResponse(list) : happyHandler(url);
  const manyHandler = namespacesOf(many);
  const teams = (n: number): Namespace[] =>
    Array.from({ length: n }, (_, i) => ({ name: `team_${i + 1}` }));

  const heading = (name: string) =>
    screen.getByRole("heading", { level: 2, name });
  const findHeading = (name: string) =>
    screen.findByRole("heading", { level: 2, name });
  const panel = () =>
    screen.getByRole("heading", { level: 2, name: /^Namespaces/ }).closest("section")!;
  const names = () =>
    within(panel())
      .queryAllByRole("link")
      .map((a) => a.textContent);
  const filterBox = () => screen.getByLabelText("filter namespaces");
  const showMore = () => screen.getByRole("button", { name: /^Show more/ });
  const noShowMore = () =>
    expect(screen.queryByRole("button", { name: /^Show more/ })).not.toBeInTheDocument();

  const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));

  /**
   * mockFetch, with the requests [held] picks answered only when the
   * returned `release` is called (with the response to give).
   */
  function mockFetchHolding(
    handler: (url: string, init?: RequestInit) => Response | undefined,
    held: (url: string, init?: RequestInit) => boolean,
  ) {
    let release: (r: Response) => void = () => {};
    const pending = new Promise<Response>((r) => (release = r));
    const fetchMock = mockFetch(handler);
    const inner = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation(async (input, init) =>
      held(String(input), init) ? pending : inner(input, init),
    );
    return { fetchMock, release: (r: Response) => release(r) };
  }

  /**
   * The app with test-only navigation beside it: the current URL, a Back
   * button, and a link straight from one catalog to another (the console
   * itself has none, so only this reaches the same route with a new
   * `:catalog`).
   */
  function Nav() {
    const navigate = useNavigate();
    const location = useLocation();
    return (
      <>
        <output data-testid="url">{location.pathname + location.search}</output>
        <button type="button" onClick={() => void navigate(-1)}>
          test-back
        </button>
        <Link to="/catalogs/scratch">test-scratch</Link>
        <Link to="/catalogs/analytics">test-analytics</Link>
      </>
    );
  }
  function renderWithNav(route: string) {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    });
    return render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={[route]}>
          <App />
          <Nav />
        </MemoryRouter>
      </QueryClientProvider>,
    );
  }

  it("counts the namespaces in the heading", async () => {
    mockFetch(happyHandler);
    renderApp("/catalogs/analytics");
    expect(await findHeading("Namespaces (2)")).toBeInTheDocument();
    // Two rows fit in a page: nothing to show more of.
    noShowMore();
  });

  it("groups digits in the count and in the button", async () => {
    mockFetch(namespacesOf(teams(2140)));
    renderApp("/catalogs/analytics");
    expect(await findHeading("Namespaces (2,140)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
    expect(
      screen.getByRole("button", { name: "Show more (50 of 2,140 shown)" }),
    ).toBeInTheDocument();
  });

  it("offers no more rows when the catalog holds exactly one page", async () => {
    mockFetch(namespacesOf(teams(50)));
    renderApp("/catalogs/analytics");
    await findHeading("Namespaces (50)");
    expect(names()).toHaveLength(50);
    noShowMore();
  });

  it("sorts in natural order and shows one page until asked for more", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await findHeading("Namespaces (123)");
    // "Events" first, then team ids as numbers: team_2 before team_10.
    expect(names()).toEqual([
      "Events",
      ...Array.from({ length: 49 }, (_, i) => `team_${i + 1}`),
    ]);

    await user.click(screen.getByRole("button", { name: "Show more (50 of 123 shown)" }));
    expect(names()).toHaveLength(100);
    expect(names()[99]).toBe("team_99");

    await user.click(screen.getByRole("button", { name: "Show more (100 of 123 shown)" }));
    expect(names()).toHaveLength(123);
    noShowMore();
    // The snapshot timeline's own paging is untouched.
    expect(screen.getByRole("button", { name: "Load more" })).toBeInTheDocument();
  });

  it("keeps remote schemas as the last group, in natural order among themselves", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");
    // Sorted after every local namespace, so the first page holds neither.
    expect(screen.queryByRole("link", { name: "alpha_remote" })).not.toBeInTheDocument();

    await user.click(showMore());
    await user.click(showMore());
    // By name alone alpha_remote would lead the list.
    expect(names()[0]).toBe("Events");
    expect(names().slice(-3)).toEqual(["team_120", "alpha_remote", "team_150522"]);
  });

  it("filters by case-insensitive substring and reports N of M", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");

    await user.type(filterBox(), "EVENT");
    expect(names()).toEqual(["Events"]);
    expect(heading("Namespaces (1 of 123)")).toBeInTheDocument();

    // A substring from the middle of the name, not a prefix.
    await user.clear(filterBox());
    await user.type(filterBox(), "m_12");
    expect(names()).toEqual(["team_12", "team_120"]);

    await user.clear(filterBox());
    await user.type(filterBox(), "nothing-here");
    expect(within(panel()).getByText("No namespaces match.")).toBeInTheDocument();
    expect(heading("Namespaces (0 of 123)")).toBeInTheDocument();

    await user.clear(filterBox());
    expect(heading("Namespaces (123)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
  });

  it("treats a whitespace-only filter as no filter", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");

    await user.type(filterBox(), "   ");
    expect(filterBox()).toHaveValue("   ");
    expect(heading("Namespaces (123)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
  });

  it("caps a filtered list too, and starts a different filter at one page", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");

    await user.type(filterBox(), "team_");
    expect(heading("Namespaces (121 of 123)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
    await user.click(screen.getByRole("button", { name: "Show more (50 of 121 shown)" }));
    expect(names()).toHaveLength(100);

    // The same filter with a trailing space, or in another case, matches
    // the same rows: the expanded list stays expanded. The case change is
    // one edit (a typed-over selection), never passing another filter.
    await user.type(filterBox(), " ");
    expect(names()).toHaveLength(100);
    const box = filterBox() as HTMLInputElement;
    box.setSelectionRange(0, 1);
    await user.keyboard("T");
    expect(box).toHaveValue("Team_ ");
    expect(names()).toHaveLength(100);

    // A different filter does not carry the larger cap along.
    await user.clear(filterBox());
    expect(names()).toHaveLength(50);
  });

  it("starts at one page again on returning to a filter expanded earlier", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");

    await user.type(filterBox(), "team_");
    await user.click(showMore());
    expect(names()).toHaveLength(100);

    await user.type(filterBox(), "1");
    expect(heading("Namespaces (33 of 123)")).toBeInTheDocument();
    await user.type(filterBox(), "{Backspace}");
    expect(heading("Namespaces (121 of 123)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
  });

  it("keeps the caret in place when the filter is edited mid-string", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");

    await user.type(filterBox(), "tm_1");
    const box = filterBox() as HTMLInputElement;
    box.setSelectionRange(1, 1);
    // Two keystrokes: the second lands after the first only if the caret
    // did not jump to the end in between.
    await user.keyboard("ea");
    expect(box).toHaveValue("team_1");
    expect(box.selectionStart).toBe(3);
    expect(heading("Namespaces (33 of 123)")).toBeInTheDocument();
  });

  it("lists a namespace named exactly as the filter before a page of longer matches", async () => {
    // 60 names that contain "zebra" and sort before it.
    const archives: Namespace[] = Array.from({ length: 60 }, (_, i) => ({
      name: `archive_zebra_${i + 1}`,
    }));
    mockFetch(namespacesOf([...archives, { name: "Zebra" }, { name: "events" }]));
    renderApp("/catalogs/analytics?ns=zebra");

    expect(await findHeading("Namespaces (61 of 62)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
    expect(names().slice(0, 2)).toEqual(["Zebra", "archive_zebra_1"]);
  });

  it("lists an exact-match remote schema first too, with its badge", async () => {
    mockFetch(
      namespacesOf([
        ...Array.from({ length: 60 }, (_, i) => ({ name: `archive_zebra_${i + 1}` })),
        { name: "zebra", remote: true },
        { name: "zebra_remote", remote: true },
      ]),
    );
    renderApp("/catalogs/analytics?ns=zebra");
    const user = userEvent.setup();

    expect(await findHeading("Namespaces (62 of 62)")).toBeInTheDocument();
    expect(names()[0]).toBe("zebra");
    const row = screen.getByRole("link", { name: "zebra" }).closest("tr")!;
    expect(within(row).getByText("remote")).toBeInTheDocument();
    // Any other remote schema stays in the trailing group.
    await user.click(showMore());
    expect(names().slice(-2)).toEqual(["archive_zebra_60", "zebra_remote"]);
  });

  it("finds a remote schema past the first page and keeps its badge and link", async () => {
    mockFetch(manyHandler);
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();
    await findHeading("Namespaces (123)");
    expect(screen.queryByRole("link", { name: "team_150522" })).not.toBeInTheDocument();

    await user.type(filterBox(), "1505");
    const link = screen.getByRole("link", { name: "team_150522" });
    expect(link).toHaveAttribute("href", "/catalogs/analytics/namespaces/team_150522");
    const badge = within(link.closest("tr")!).getByText("remote");
    expect(badge).toHaveAttribute("title", "Read-only: served by another Hoglake");
    expect(within(panel()).getAllByText("remote")).toHaveLength(1);
  });

  it("has no filter box while loading or on a catalog with no namespaces", async () => {
    const { release } = mockFetchHolding(
      happyHandler,
      (url) => url === `${base}/namespaces`,
    );
    // A filter in the URL, as a link or Back can carry one here.
    renderApp("/catalogs/analytics?ns=x");

    await screen.findByText("data_path");
    expect(heading("Namespaces")).toBeInTheDocument();
    expect(screen.queryByLabelText("filter namespaces")).not.toBeInTheDocument();

    release(jsonResponse([]));
    // Not "0 of 0": there is nothing for the filter to be a part of.
    expect(await findHeading("Namespaces (0)")).toBeInTheDocument();
    expect(screen.getByText("No namespaces yet.")).toBeInTheDocument();
    expect(screen.queryByLabelText("filter namespaces")).not.toBeInTheDocument();
  });

  it("reads the filter from ?ns= and writes it back without adding history", async () => {
    mockFetch((url) => {
      if (url.startsWith(`${base}/namespaces/team_120/`)) return jsonResponse([]);
      return manyHandler(url);
    });
    renderWithNav("/catalogs/analytics?ns=m_12");
    const user = userEvent.setup();

    expect(await findHeading("Namespaces (2 of 123)")).toBeInTheDocument();
    expect(filterBox()).toHaveValue("m_12");

    await user.type(filterBox(), "0");
    expect(screen.getByTestId("url")).toHaveTextContent("/catalogs/analytics?ns=m_120");
    expect(names()).toEqual(["team_120"]);

    // Into a namespace and Back: the filter is still applied.
    await user.click(screen.getByRole("link", { name: "team_120" }));
    expect(screen.getByTestId("url")).toHaveTextContent(
      "/catalogs/analytics/namespaces/team_120",
    );
    await user.click(screen.getByRole("button", { name: "test-back" }));
    expect(await findHeading("Namespaces (1 of 123)")).toBeInTheDocument();
    expect(filterBox()).toHaveValue("m_120");
    expect(names()).toEqual(["team_120"]);

    // The keystroke replaced the entry it was typed on: there is nothing
    // further back. Pushed, this Back would return to "?ns=m_12".
    await user.click(screen.getByRole("button", { name: "test-back" }));
    expect(screen.getByTestId("url")).toHaveTextContent("/catalogs/analytics?ns=m_120");

    // An emptied box drops the parameter rather than leaving "?ns=".
    await user.clear(filterBox());
    expect(screen.getByTestId("url")).toHaveTextContent(/^\/catalogs\/analytics$/);
  });

  it("clears the filter and the cap when the catalog changes", async () => {
    const scratch = "/v1/catalogs/scratch";
    mockFetch((url) => {
      if (url === scratch) return jsonResponse(catalogsFixture[1]);
      if (url === `${scratch}/options`) return jsonResponse(catalogOptionsNoExpiryFixture);
      if (url === `${scratch}/namespaces`) return jsonResponse(teams(120));
      if (url.startsWith(`${scratch}/snapshots`))
        return jsonResponse({ snapshots: [], has_more: false });
      return manyHandler(url);
    });
    renderWithNav("/catalogs/analytics");
    const user = userEvent.setup();

    await findHeading("Namespaces (123)");
    await user.click(showMore());
    expect(names()).toHaveLength(100);

    // Same route, new :catalog — the page component stays mounted, and
    // with no filter on either side only the key resets the cap.
    await user.click(screen.getByRole("link", { name: "test-scratch" }));
    expect(await findHeading("Namespaces (120)")).toBeInTheDocument();
    expect(names()).toHaveLength(50);
    expect(filterBox()).toHaveValue("");

    // And back, this time leaving a filter and an expanded list behind.
    await user.type(filterBox(), "team_");
    await user.click(showMore());
    expect(names()).toHaveLength(100);
    expect(screen.getByTestId("url")).toHaveTextContent("/catalogs/scratch?ns=team_");
    await user.click(screen.getByRole("link", { name: "test-analytics" }));
    expect(await findHeading("Namespaces (123)")).toBeInTheDocument();
    expect(filterBox()).toHaveValue("");
    expect(names()).toHaveLength(50);
  });

  it("filters to a namespace it has just created, so the new row is on screen", async () => {
    let list = many;
    mockFetch((url, init) => {
      if (url === `${base}/namespaces` && init?.method === "POST") {
        list = [...many, { name: "zebra" }];
        return jsonResponse({ name: "zebra" }, 201);
      }
      return namespacesOf(list)(url);
    });
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await findHeading("Namespaces (123)");
    // Under a filter the new name does not match, and past the cap anyway.
    await user.type(filterBox(), "team_");
    await user.type(screen.getByLabelText("name"), "zebra");
    await user.click(screen.getByRole("button", { name: "Create" }));

    expect(await findHeading("Namespaces (1 of 124)")).toBeInTheDocument();
    expect(filterBox()).toHaveValue("zebra");
    expect(names()).toEqual(["zebra"]);
  });

  it("shows a created namespace before the listing is fetched again", async () => {
    let posted = false;
    const { release } = mockFetchHolding(
      (url, init) => {
        if (url === `${base}/namespaces` && init?.method === "POST") {
          posted = true;
          return jsonResponse({ name: "zebra" }, 201);
        }
        return manyHandler(url);
      },
      // The refetch the create triggers, not the first load.
      (url, init) => url === `${base}/namespaces` && init?.method !== "POST" && posted,
    );
    renderApp("/catalogs/analytics");
    const user = userEvent.setup();

    await findHeading("Namespaces (123)");
    await user.type(screen.getByLabelText("name"), "zebra");
    await user.click(screen.getByRole("button", { name: "Create" }));

    // The refetch is still out: the row is there and no "no match" shows.
    expect(await findHeading("Namespaces (1 of 124)")).toBeInTheDocument();
    expect(names()).toEqual(["zebra"]);
    expect(screen.queryByText("No namespaces match.")).not.toBeInTheDocument();

    release(jsonResponse([...many, { name: "zebra" }]));
    await pause(20);
    expect(names()).toEqual(["zebra"]);
  });

  it("leaves the URL alone when a create answers after the page was left", async () => {
    const { fetchMock, release } = mockFetchHolding(
      (url) =>
        url.startsWith(`${base}/namespaces/Events/`) ? jsonResponse([]) : manyHandler(url),
      (url, init) => url === `${base}/namespaces` && init?.method === "POST",
    );
    renderWithNav("/catalogs/analytics");
    const user = userEvent.setup();

    await findHeading("Namespaces (123)");
    await user.type(screen.getByLabelText("name"), "zebra");
    await user.click(screen.getByRole("button", { name: "Create" }));
    await waitFor(() =>
      expect(
        fetchMock.mock.calls.some((c) => (c[1] as RequestInit | undefined)?.method === "POST"),
      ).toBe(true),
    );

    // Away to a namespace while the POST is still out.
    await user.click(screen.getByRole("link", { name: "Events" }));
    const there = "/catalogs/analytics/namespaces/Events";
    expect(screen.getByTestId("url")).toHaveTextContent(there);

    release(jsonResponse({ name: "zebra" }, 201));
    await pause(50);
    expect(screen.getByTestId("url")).toHaveTextContent(new RegExp(`^${there}$`));
  });
});
