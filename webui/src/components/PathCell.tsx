import { CopyButton } from "./CopyButton";

/**
 * A storage path, truncated from the LEFT so the distinguishing end stays
 * visible, with an icon button that copies the whole thing.
 *
 * The truncation is `direction: rtl` on the text alone, never on the
 * cell: applying it to the cell would flip the button to the wrong side,
 * and the button has to sit after the path to be found.
 *
 * The path itself sits in a left-to-right isolate. Without one the rtl
 * span reorders a trailing `/` (a catalog data_path is a prefix and may
 * end in one) to the front, so `s3://bucket/prefix/` reads as
 * `/s3://bucket/prefix`.
 */
export function PathCell({ path, label }: { path: string; label?: string }) {
  return (
    <td className="path-cell">
      <span className="mono path-text" title={path}>
        <bdi dir="ltr">{path}</bdi>
      </span>
      <CopyButton text={path} label={label ?? "path"} />
    </td>
  );
}
