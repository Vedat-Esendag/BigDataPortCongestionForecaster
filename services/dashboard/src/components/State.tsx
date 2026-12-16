import type { ReactNode } from "react";

// The states every data block can be in. Errors say what failed and offer a retry; empty states
// say what is missing and what to do. No apologies, no vague "something went wrong".

export function Loading({ what }: { what: string }) {
  return (
    <p className="loading" role="status">
      Loading {what}
    </p>
  );
}

export function Failed({ error, retry, title }: { error: string; retry?: () => void; title?: string }) {
  return (
    <div className="message error" role="alert">
      <strong>{title ?? "Could not load this part"}</strong>
      {error}
      {retry && (
        <div>
          <button type="button" className="btn" onClick={retry}>
            Try again
          </button>
        </div>
      )}
    </div>
  );
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="message" role="status">
      <strong>{title}</strong>
      {children}
    </div>
  );
}
