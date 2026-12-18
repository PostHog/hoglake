import { describe, expect, it, vi } from "vitest";
import {
  ApiError,
  buildUrl,
  createCatalog,
  getTable,
  getView,
  listConsumerOffsets,
  listFiles,
  listSnapshots,
  listViews,
  lookupPartition,
  planScan,
} from "../src/api/client";
import {
  catalogsFixture,
  conflictError,
  filesFixture,
  notFoundError,
  scanFixture,
  snapshotsPage1,
  tableFixture,
  trinoViewFixture,
  viewsFixture,
} from "./fixtures";
import { jsonResponse, mockFetch } from "./helpers";

describe("buildUrl", () => {
  it("prefixes /v1 and omits empty query", () => {
    expect(buildUrl("/catalogs")).toBe("/v1/catalogs");
  });

  it("serializes defined query params and drops undefined ones", () => {
    expect(buildUrl("/catalogs/c/snapshots", { after: 42, limit: undefined })).toBe(
      "/v1/catalogs/c/snapshots?after=42",
    );
  });
});

describe("api client", () => {
  it("lists a namespace's views and returns the stored definitions untouched", async () => {
    const fetchMock = mockFetch(() => jsonResponse(viewsFixture));
    const views = await listViews("c", "ns");
    expect(fetchMock).toHaveBeenCalledWith("/v1/catalogs/c/namespaces/ns/views", expect.anything());
    // `sql` is a string holding JSON: it must come back as that string,
    // not parsed, and not rewritten by the int64 reviver.
    expect(views).toEqual(viewsFixture);
    expect(views[0].sql).toBe(trinoViewFixture.sql);
  });

  it("percent-encodes every path segment of the view routes", async () => {
    const fetchMock = mockFetch(() => jsonResponse(trinoViewFixture));
    await listViews("c/1", "n s?");
    await getView("c/1", "n s?", "v/../#x%");
    expect(fetchMock.mock.calls.map((c) => c[0])).toEqual([
      "/v1/catalogs/c%2F1/namespaces/n%20s%3F/views",
      "/v1/catalogs/c%2F1/namespaces/n%20s%3F/views/v%2F..%2F%23x%25",
    ]);
  });

  it("raises a typed 404 for a view that does not exist", async () => {
    mockFetch(() => jsonResponse(notFoundError, 404));
    await expect(getView("c", "ns", "gone")).rejects.toMatchObject({
      name: "ApiError",
      status: 404,
      error: "not_found",
    });
  });

  it("requests bounded table metadata without historical totals", async () => {
    const fetchMock = mockFetch(() => jsonResponse(tableFixture));
    await getTable("c", "ns", "t", "9007199254740993", { totals: false });
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/catalogs/c/namespaces/ns/tables/t?snapshot=9007199254740993&totals=false",
      expect.anything(),
    );
  });

  it("preserves the full nullable tuple, scope and cursor for exact lookup", async () => {
    const fetchMock = mockFetch(() => jsonResponse({}));
    const values = [null, "", "null", "a:/&+😀"];
    await lookupPartition("c/1", "ns", "t", {
      specId: "9007199254740993", values, snapshot: "9007199254740995", cursor: "opaque-_", limit: 100,
    });
    const url = new URL(fetchMock.mock.calls[0][0] as string, "http://localhost");
    expect(url.pathname).toBe("/v1/catalogs/c%2F1/namespaces/ns/tables/t/partitions/lookup");
    expect(url.searchParams.has("values")).toBe(false);
    expect(fetchMock.mock.calls[0][1]).toMatchObject({
      method: "POST", body: JSON.stringify(values), headers: { "Content-Type": "application/json" },
    });
    expect(url.searchParams.get("spec_id")).toBe("9007199254740993");
    expect(url.searchParams.get("snapshot")).toBe("9007199254740995");
    expect(url.searchParams.get("cursor")).toBe("opaque-_");
    expect(url.searchParams.get("limit")).toBe("100");
  });

  it("retains typed lookup refusals and Retry-After", async () => {
    mockFetch(() => new Response(JSON.stringify({
      error: "partition_lookup_unavailable", detail: "Try again", reason: "busy",
    }), { status: 503, headers: { "Retry-After": "1" } }));
    await expect(lookupPartition("c", "ns", "t", { specId: "1", values: [null] }))
      .rejects.toMatchObject({ status: 503, reason: "busy", retryAfter: "1" });
  });

  it("hits GET /v1/catalogs and returns the parsed body as-is (snake_case)", async () => {
    const fetchMock = mockFetch((url) =>
      url === "/v1/catalogs" ? jsonResponse(catalogsFixture) : undefined,
    );
    const catalogs = await import("../src/api/client").then((m) =>
      m.listCatalogs(),
    );
    expect(catalogs).toEqual(catalogsFixture);
    expect(catalogs[0].data_path).toBe("s3://hog-lake/analytics");
    expect(catalogs[0].head_snapshot_id).toBe("4211");
    expect(fetchMock).toHaveBeenCalledOnce();
  });

  it("percent-encodes path segments", async () => {
    const fetchMock = mockFetch(() => jsonResponse(tableFixture));
    await getTable("my catalog", "ns/1", "tab#le");
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/catalogs/my%20catalog/namespaces/ns%2F1/tables/tab%23le",
      expect.anything(),
    );
  });

  it("appends ?snapshot= for time travel on table, files, and scan", async () => {
    const fetchMock = mockFetch((url) => {
      if (url.endsWith("/files?snapshot=4100")) return jsonResponse(filesFixture);
      if (url.endsWith("/scan?snapshot=4100")) return jsonResponse(scanFixture);
      if (url.endsWith("/tables/pageviews?snapshot=4100"))
        return jsonResponse(tableFixture);
      return undefined;
    });
    await getTable("analytics", "events", "pageviews", "4100");
    await listFiles("analytics", "events", "pageviews", "4100");
    await planScan("analytics", "events", "pageviews", "4100");
    expect(fetchMock).toHaveBeenCalledTimes(3);
  });

  it("passes after/limit to the snapshots endpoint", async () => {
    const fetchMock = mockFetch(() => jsonResponse(snapshotsPage1));
    const page = await listSnapshots("analytics", { after: "4208", limit: 50 });
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/catalogs/analytics/snapshots?after=4208&limit=50",
      expect.anything(),
    );
    expect(page.has_more).toBe(true);
  });

  it("passes before/limit for descending pagination", async () => {
    const fetchMock = mockFetch(() => jsonResponse(snapshotsPage1));
    await listSnapshots("analytics", { before: "4212", limit: 50 });
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/catalogs/analytics/snapshots?before=4212&limit=50",
      expect.anything(),
    );
  });

  it("refuses to combine before with a non-zero after (server 422)", async () => {
    const fetchMock = mockFetch(() => jsonResponse(snapshotsPage1));
    expect(() =>
      listSnapshots("analytics", { before: "4212", after: "7" }),
    ).toThrow(/mutually exclusive/);
    expect(fetchMock).not.toHaveBeenCalled();
    // after=0 is the spec's "unset" — allowed alongside before.
    await listSnapshots("analytics", { before: "4212", after: "0" });
    expect(fetchMock).toHaveBeenCalledWith(
      "/v1/catalogs/analytics/snapshots?after=0&before=4212",
      expect.anything(),
    );
  });

  it("POSTs snake_case request bodies untouched", async () => {
    const fetchMock = mockFetch(() => jsonResponse(catalogsFixture[0], 201));
    await createCatalog({ name: "analytics", data_path: "s3://hog-lake/analytics" });
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe("/v1/catalogs");
    expect(init?.method).toBe("POST");
    expect(JSON.parse(init?.body as string)).toEqual({
      name: "analytics",
      data_path: "s3://hog-lake/analytics",
    });
  });

  it("unwraps ApiError {error, detail} bodies with the HTTP status", async () => {
    mockFetch(() => jsonResponse(notFoundError, 404));
    const err = await listConsumerOffsets("nope", "c1").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    const apiErr = err as ApiError;
    expect(apiErr.status).toBe(404);
    expect(apiErr.error).toBe("not_found");
    expect(apiErr.detail).toBe("catalog 'nope' does not exist");
    expect(apiErr.message).toBe("not_found: catalog 'nope' does not exist");
  });

  it("unwraps 409 conflicts", async () => {
    mockFetch(() => jsonResponse(conflictError, 409));
    const err = await createCatalog({
      name: "analytics",
      data_path: "s3://x",
    }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(409);
    expect((err as ApiError).error).toBe("conflict");
  });

  it("survives non-JSON error bodies", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("<html>bad gateway</html>", { status: 502 })),
    );
    const err = await getTable("a", "b", "c").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(502);
    expect((err as ApiError).error).toBe("HTTP 502");
  });
});
