export type ObjectKind = "table" | "view";

const LABELS: Record<ObjectKind, string> = { table: "Table", view: "View" };

/**
 * The mark that tells a table from a view: a grid for a table, a pair of
 * glasses for a view.
 *
 * The two share one name scope and sit side by side on the namespace
 * page, so the same mark follows each of them to its own page. It is
 * never the only signal. Where no word beside it says the kind (a list
 * row, the breadcrumb leaf) the wrapper is the image and carries the
 * name; where one does (a page heading that already reads "view") pass
 * `decorative` and the mark is hidden from assistive technology rather
 * than announced twice.
 */
export function KindIcon({ kind, decorative }: { kind: ObjectKind; decorative?: boolean }) {
  const icon = kind === "table" ? <TableIcon /> : <ViewIcon />;
  if (decorative) {
    return (
      <span className="kind-icon" aria-hidden="true">
        {icon}
      </span>
    );
  }
  return (
    <span className="kind-icon" role="img" aria-label={LABELS[kind]} title={LABELS[kind]}>
      {icon}
    </span>
  );
}

/*
 * Inline SVG in currentColor, like the copy button's icons: the stroke
 * takes the active theme's text token, so neither needs a palette of its
 * own. Always aria-hidden; the wrapper above holds the accessible name.
 */
function TableIcon() {
  return (
    <svg
      viewBox="0 0 16 16"
      width="14"
      height="14"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.3"
      aria-hidden="true"
      focusable="false"
    >
      <rect x="1.75" y="2.75" width="12.5" height="10.5" rx="1.25" />
      <path d="M1.75 6.25h12.5M1.75 9.75h12.5M6 6.25v7" />
    </svg>
  );
}

function ViewIcon() {
  return (
    <svg
      viewBox="0 0 16 16"
      width="14"
      height="14"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.3"
      strokeLinecap="round"
      aria-hidden="true"
      focusable="false"
    >
      <circle cx="4.25" cy="9.75" r="2.5" />
      <circle cx="11.75" cy="9.75" r="2.5" />
      <path d="M6.75 9.25a1.4 1.4 0 0 1 2.5 0M1.75 9.5l1-4.25M14.25 9.5l-1-4.25" />
    </svg>
  );
}
