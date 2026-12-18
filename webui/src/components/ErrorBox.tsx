import type { ReactNode } from "react";
import { ApiError } from "../api/client";
import { openSignIn, proxyAuthEnabled } from "../lib/auth";

/**
 * A failed request, as the API worded it.
 *
 * [what] names the thing that failed, for a page that shows one box for
 * a request among several ("Views could not be loaded"); without it the
 * box's position on the page says so. [children] follow the error on the
 * same line, for a box that speaks for more than one failure.
 */
export function ErrorBox({
  error,
  what,
  children,
}: {
  error: unknown;
  what?: string;
  children?: ReactNode;
}) {
  if (error instanceof ApiError) {
    return (
      <div className="error-box" role="alert">
        {what && <span>{what}</span>}
        <span className="error-status">{error.status}</span>
        <strong>{error.error}</strong>
        {error.detail && <span className="error-detail">{error.detail}</span>}
        {children}
        {error.status === 401 && !proxyAuthEnabled() && (
          <button type="button" className="theme-toggle auth-button" onClick={openSignIn}>
            sign in
          </button>
        )}
      </div>
    );
  }
  const message = error instanceof Error ? error.message : String(error);
  return (
    <div className="error-box" role="alert">
      <strong>{what ?? "Request failed"}</strong>
      <span className="error-detail">{message}</span>
      {children}
    </div>
  );
}
