import { describe, expect, it } from "vitest";
import {
  TRINO_DECODE_MAX_CHARS,
  decodeTrinoDefinition,
  textOf,
  trinoDefinition,
} from "../src/lib/views";
import { plainViewFixture, trinoDefinitionFixture, trinoViewFixture } from "./fixtures";

const doc = (patch: Record<string, unknown>) =>
  JSON.stringify({ ...trinoDefinitionFixture, ...patch });

describe("decodeTrinoDefinition", () => {
  it("decodes the connector's document and drops the keys it does not read", () => {
    expect(decodeTrinoDefinition(trinoViewFixture.sql)).toEqual({
      originalSql: trinoDefinitionFixture.originalSql,
      catalog: "analytics",
      schema: "events",
      comment: "pageviews per day\nrebuilt from the raw table",
      columns: [
        { name: "day", type: "timestamp(6) with time zone", comment: "UTC day" },
        { name: "views", type: "bigint", comment: undefined },
      ],
    });
  });

  it("reads null and absent optional fields as absent", () => {
    const minimal = JSON.stringify({ originalSql: "SELECT 1", columns: [] });
    expect(decodeTrinoDefinition(minimal)).toEqual({
      originalSql: "SELECT 1",
      catalog: undefined,
      schema: undefined,
      comment: undefined,
      columns: [],
    });
    expect(decodeTrinoDefinition(doc({ catalog: null, schema: null, comment: null }))).toMatchObject({
      catalog: undefined,
      schema: undefined,
      comment: undefined,
    });
  });

  it.each([
    ["plain SQL", "SELECT 1"],
    ["empty text", ""],
    ["truncated JSON", '{"originalSql":"SELECT 1","columns":['],
    ["a JSON array", "[1,2,3]"],
    ["a JSON string", '"SELECT 1"'],
    ["JSON null", "null"],
    ["an object without originalSql", JSON.stringify({ columns: [] })],
    ["a non-string originalSql", doc({ originalSql: { text: "SELECT 1" } })],
    ["missing columns", JSON.stringify({ originalSql: "SELECT 1" })],
    ["columns that are not an array", doc({ columns: "a,b" })],
    ["a column that is not an object", doc({ columns: ["a"] })],
    ["a column without a type", doc({ columns: [{ name: "a" }] })],
    ["a non-string column name", doc({ columns: [{ name: 1, type: "bigint" }] })],
    ["a non-string column comment", doc({ columns: [{ name: "a", type: "bigint", comment: 7 }] })],
    ["a non-string catalog", doc({ catalog: 1 })],
    ["a non-string schema", doc({ schema: ["events"] })],
    ["a non-string comment", doc({ comment: { text: "x" } })],
  ])("refuses %s", (_what, sql) => {
    expect(decodeTrinoDefinition(sql)).toBeNull();
  });

  it.each([[undefined], [null], [42], [{ originalSql: "SELECT 1", columns: [] }]])(
    "refuses a value that is not text (%j)",
    (value) => {
      expect(decodeTrinoDefinition(value)).toBeNull();
    },
  );

  it("does not parse a definition past the size cap", () => {
    const big = doc({ originalSql: "x".repeat(TRINO_DECODE_MAX_CHARS) });
    expect(big.length).toBeGreaterThan(TRINO_DECODE_MAX_CHARS);
    expect(decodeTrinoDefinition(big)).toBeNull();
  });

  it("takes nothing from the document's prototype keys", () => {
    const sql = '{"__proto__":{"originalSql":"SELECT 1","columns":[]}}';
    expect(decodeTrinoDefinition(sql)).toBeNull();
    expect(({} as Record<string, unknown>).originalSql).toBeUndefined();
  });
});

describe("trinoDefinition", () => {
  it("decodes only a trino view, whatever the dialect's case", () => {
    expect(trinoDefinition(trinoViewFixture)?.originalSql).toBe(trinoDefinitionFixture.originalSql);
    expect(trinoDefinition({ ...trinoViewFixture, dialect: "Trino" })).not.toBeNull();
    // The same JSON under another dialect is that writer's text, not ours.
    expect(trinoDefinition({ ...trinoViewFixture, dialect: "spark" })).toBeNull();
    expect(trinoDefinition(plainViewFixture)).toBeNull();
  });

  it("survives a view whose fields are missing", () => {
    expect(trinoDefinition({} as never)).toBeNull();
    expect(trinoDefinition({ dialect: null, sql: null } as never)).toBeNull();
  });
});

describe("textOf", () => {
  it("keeps non-empty strings only", () => {
    expect(textOf("a")).toBe("a");
    expect(textOf("")).toBeUndefined();
    expect(textOf(null)).toBeUndefined();
    expect(textOf(undefined)).toBeUndefined();
    expect(textOf({ toString: () => "a" })).toBeUndefined();
  });
});
