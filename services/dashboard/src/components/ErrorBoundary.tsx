import { Component, useEffect, useRef, type ReactNode } from "react";

// When a component throws while it is drawn, React takes the whole app off the screen. A boundary
// keeps the error to the part inside it and shows `fallback` there, until `resetKey` changes (the
// address, or the vessel): then it tries again, so the menu still works after an error.

interface Props {
  resetKey: string | number;
  fallback: ReactNode;
  children: ReactNode;
}

interface State {
  failed: boolean;
  resetKey: string | number;
}

export class ErrorBoundary extends Component<Props, State> {
  state: State = { failed: false, resetKey: this.props.resetKey };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  static getDerivedStateFromProps({ resetKey }: Props, state: State) {
    return resetKey === state.resetKey ? null : { failed: false, resetKey };
  }

  render() {
    return this.state.failed ? this.props.fallback : this.props.children;
  }
}

export function PageFailed() {
  return (
    <div className="message error" role="alert">
      <strong>This page could not be shown.</strong>
      <button type="button" className="btn" onClick={() => window.location.reload()}>
        Reload
      </button>
    </div>
  );
}

// In place of the vessel panel: the same dialog, with the same keys. The close button is all there is
// to focus.
export function VesselFailed({ onClose }: { onClose: () => void }) {
  const close = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    close.current?.focus();
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
      if (e.key === "Tab") {
        e.preventDefault();
        close.current?.focus();
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [onClose]);
  return (
    <>
      <div className="scrim" onClick={onClose} aria-hidden="true" />
      <aside className="panel" role="dialog" aria-modal="true" aria-label="Vessel details">
        <div className="panel-head">
          <button ref={close} type="button" className="close" onClick={onClose} aria-label="Close vessel details">
            ×
          </button>
        </div>
        <div className="panel-body">
          <div className="message error" role="alert">
            <strong>This vessel could not be shown.</strong>
          </div>
        </div>
      </aside>
    </>
  );
}
