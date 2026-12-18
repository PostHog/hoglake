// Reading a view's stored definition.
//
// The server stores a view's `sql` verbatim and never parses it, so what
// comes back is whatever the writer sent. The Trino connector stores a
// JSON document there (its view definition: the SQL as written, the
// catalog and schema it resolves unqualified names in, and the output
// columns); any other writer stores SQL text. Nothing on the wire says
// which, so the document is recognised by its SHAPE and anything that
// does not match is shown as the stored text.

import type { View } from "../api/types";

export interface TrinoViewColumn {
  name: string;
  type: string;
  comment?: string;
}

export interface TrinoViewDefinition {
  originalSql: string;
  /** Catalog unqualified names in the SQL resolve in; absent when none. */
  catalog?: string;
  /** Schema unqualified names in the SQL resolve in; absent when none. */
  schema?: string;
  comment?: string;
  columns: TrinoViewColumn[];
}

/**
 * Longest stored text the console parses. The server accepts far larger
 * definitions, and JSON.parse of one blocks the page for as long as it
 * runs; past this size the view is shown as its stored text, which loses
 * the layout and none of the content.
 */
export const TRINO_DECODE_MAX_CHARS = 1024 * 1024;

/** A non-empty string, or undefined for anything else the wire held. */
export function textOf(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** An optional field: a string, or null/absent. Anything else is a mismatch. */
function optionalText(value: unknown): { ok: boolean; text?: string } {
  if (value === undefined || value === null) return { ok: true };
  if (typeof value === "string") return { ok: true, text: value === "" ? undefined : value };
  return { ok: false };
}

/**
 * The Trino view definition held in [sql], or null when [sql] is not one.
 *
 * Strict on purpose: a field of the wrong type rejects the whole
 * document, because a half-decoded definition would show some of the
 * stored text as if it were all of it. Keys this does not read (the
 * connector also writes `owner`, `runAsInvoker` and `path`) are ignored.
 */
export function decodeTrinoDefinition(sql: unknown): TrinoViewDefinition | null {
  if (typeof sql !== "string" || sql.length > TRINO_DECODE_MAX_CHARS) return null;
  // Plain SQL never starts with a brace, so it is refused without a parse.
  if (!sql.trimStart().startsWith("{")) return null;
  let doc: unknown;
  try {
    doc = JSON.parse(sql);
  } catch {
    return null;
  }
  if (!isRecord(doc) || typeof doc.originalSql !== "string") return null;
  if (!Array.isArray(doc.columns)) return null;

  const catalog = optionalText(doc.catalog);
  const schema = optionalText(doc.schema);
  const comment = optionalText(doc.comment);
  if (!catalog.ok || !schema.ok || !comment.ok) return null;

  const columns: TrinoViewColumn[] = [];
  for (const column of doc.columns as unknown[]) {
    if (!isRecord(column)) return null;
    if (typeof column.name !== "string" || typeof column.type !== "string") return null;
    const columnComment = optionalText(column.comment);
    if (!columnComment.ok) return null;
    columns.push({ name: column.name, type: column.type, comment: columnComment.text });
  }

  return {
    originalSql: doc.originalSql,
    catalog: catalog.text,
    schema: schema.text,
    comment: comment.text,
    columns,
  };
}

export function isTrinoDialect(dialect: unknown): boolean {
  return typeof dialect === "string" && dialect.toLowerCase() === "trino";
}

/**
 * [view]'s definition decoded, or null to show its stored text.
 *
 * Only a `trino` view is decoded: another dialect's writer that happens
 * to store JSON means something by it this console does not know.
 */
export function trinoDefinition(view: Pick<View, "dialect" | "sql">): TrinoViewDefinition | null {
  return isTrinoDialect(view.dialect) ? decodeTrinoDefinition(view.sql) : null;
}
