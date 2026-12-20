import { useMemo, useState } from "react";
import { useParams } from "react-router-dom";
import { useQuery } from "@tanstack/react-query";
import { getView } from "../api/client";
import type { View } from "../api/types";
import { ClampedText } from "../components/ClampedText";
import { CopyButton } from "../components/CopyButton";
import { ErrorBox } from "../components/ErrorBox";
import { KindIcon } from "../components/KindIcon";
import { SkeletonBlock } from "../components/Skeleton";
import { formatCount } from "../lib/format";
import { useSchemaKind } from "../lib/remote";
import { TRINO_DECODE_MAX_CHARS, isTrinoDialect, textOf, trinoDefinition } from "../lib/views";
import type { TrinoViewDefinition } from "../lib/views";

/** Same clamp as the table page's comment: one field in a description list. */
const COMMENT_CLAMP = 120;

/**
 * Characters of a definition put on screen at once. A stored definition
 * has no useful upper bound, and a text node of tens of megabytes stalls
 * layout; the rest is one click away and the copy button always takes
 * the whole text.
 */
const DEFINITION_DISPLAY_MAX = 200_000;

/**
 * The first DEFINITION_DISPLAY_MAX characters of [text], one shorter when
 * the cut would fall between the two halves of a surrogate pair: half a
 * pair renders as a replacement character.
 */
function clipDefinition(text: string): string {
  const last = text.charCodeAt(DEFINITION_DISPLAY_MAX - 1);
  const splitsPair = last >= 0xd800 && last <= 0xdbff;
  return text.slice(0, splitsPair ? DEFINITION_DISPLAY_MAX - 1 : DEFINITION_DISPLAY_MAX);
}

/**
 * A definition as text: monospace, wrapped, scrolling inside its own box
 * so a long one does not push the rest of the page away. Text content
 * only: it is user data, never HTML.
 */
function DefinitionText({ title, text, copyLabel }: { title: string; text: string; copyLabel: string }) {
  const [all, setAll] = useState(false);
  const clipped = !all && text.length > DEFINITION_DISPLAY_MAX;
  const shown = clipped ? clipDefinition(text) : text;
  return (
    <div className="view-definition">
      <h3>
        {title}
        {text !== "" && <CopyButton text={text} label={copyLabel} />}
      </h3>
      {text === "" ? (
        <p className="empty">Empty.</p>
      ) : (
        // A named, focusable region, so a keyboard can reach the box and
        // scroll it.
        <pre className="mono view-definition-text" role="region" tabIndex={0} aria-label={title}>
          {shown}
        </pre>
      )}
      {clipped && (
        <p className="subtle">
          Showing the first {formatCount(shown.length)} of {formatCount(text.length)}{" "}
          characters.{" "}
          <button type="button" className="ghost clamp-toggle" onClick={() => setAll(true)}>
            show all
          </button>
        </p>
      )}
    </div>
  );
}

function ViewColumns({ columns }: { columns: TrinoViewDefinition["columns"] }) {
  return (
    <div className="view-definition">
      <h3>
        Columns <span className="subtle">{columns.length}</span>
      </h3>
      {columns.length === 0 ? (
        <p className="empty">No columns.</p>
      ) : (
        <table className="data-table">
          <thead>
            <tr>
              <th>column</th>
              <th>type</th>
              <th>comment</th>
            </tr>
          </thead>
          <tbody>
            {columns.map((c, i) => (
              // Column names are wire data and may repeat.
              <tr key={i}>
                <td className="mono">{c.name}</td>
                <td className="mono">{c.type}</td>
                <td className="col-comment">{c.comment ?? "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

function ViewDetail({ view }: { view: View }) {
  const definition = useMemo(() => trinoDefinition(view), [view]);
  const uuid = textOf(view.view_uuid);
  // The route answers `sql` as a string; anything else reads as empty
  // rather than reaching a text node as an object.
  const stored = typeof view.sql === "string" ? view.sql : "";
  return (
    <>
      <dl className="stats-header">
        <div>
          <dt>dialect</dt>
          <dd className="mono">{textOf(view.dialect) ?? "—"}</dd>
        </div>
        <div>
          <dt>view_uuid</dt>
          <dd className="mono">
            {uuid === undefined ? (
              "—"
            ) : (
              <>
                {uuid} <CopyButton text={uuid} label="view_uuid" />
              </>
            )}
          </dd>
        </div>
        {definition && (
          <>
            <div>
              <dt>default_catalog</dt>
              <dd className="mono">{definition.catalog ?? "—"}</dd>
            </div>
            <div>
              <dt>default_schema</dt>
              <dd className="mono">{definition.schema ?? "—"}</dd>
            </div>
            <div>
              <dt>comment</dt>
              <dd>
                {definition.comment ? (
                  <ClampedText
                    text={definition.comment}
                    className="table-comment"
                    maxChars={COMMENT_CLAMP}
                  />
                ) : (
                  "—"
                )}
              </dd>
            </div>
          </>
        )}
      </dl>
      {definition ? (
        <>
          <DefinitionText title="SQL" text={definition.originalSql} copyLabel="SQL" />
          <ViewColumns columns={definition.columns} />
        </>
      ) : (
        <>
          {isTrinoDialect(view.dialect) && stored !== "" && (
            <p className="subtle">
              {stored.length > TRINO_DECODE_MAX_CHARS
                ? `Too large to decode (over ${formatCount(TRINO_DECODE_MAX_CHARS)} characters): showing the stored text.`
                : "Not a Trino view definition document: showing the stored text."}
            </p>
          )}
          <DefinitionText title="Stored definition" text={stored} copyLabel="definition" />
        </>
      )}
    </>
  );
}

export function ViewPage() {
  const { catalog, namespace, view } = useParams();
  // A remote schema's host does not serve views, so the view is requested
  // only once the schema is known to be local (src/lib/remote.ts).
  const kind = useSchemaKind(catalog, namespace);
  const { data, isPending, isError, error } = useQuery({
    queryKey: ["view", catalog, namespace, view],
    queryFn: () => getView(catalog!, namespace!, view!),
    enabled: Boolean(catalog && namespace && view) && kind.local,
  });
  if (!catalog || !namespace || !view) return null;

  return (
    <section>
      <h2>
        <KindIcon kind="view" decorative />
        {view} <span className="subtle">view</span>
      </h2>
      {kind.remote ? (
        <p className="empty">Views are not available for a remote schema.</p>
      ) : kind.error ? (
        <ErrorBox error={kind.error} />
      ) : isError ? (
        <ErrorBox error={error} />
      ) : isPending ? (
        <SkeletonBlock />
      ) : (
        <ViewDetail view={data} />
      )}
    </section>
  );
}
