import { useEffect, useRef, useState } from "react";

interface HelpTipProps {
  title: string;
  body: string;
  uri?: string;
  docPath?: string;
}

const DOCS_BASE = "https://rahuldave.com/MahaCata/";

export function HelpTip({ title, body, uri, docPath }: HelpTipProps) {
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLSpanElement | null>(null);

  useEffect(() => {
    if (!open) return;
    function onDocClick(ev: MouseEvent) {
      if (rootRef.current && !rootRef.current.contains(ev.target as Node)) {
        setOpen(false);
      }
    }
    function onKey(ev: KeyboardEvent) {
      if (ev.key === "Escape") setOpen(false);
    }
    document.addEventListener("mousedown", onDocClick);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDocClick);
      document.removeEventListener("keydown", onKey);
    };
  }, [open]);

  return (
    <span ref={rootRef} className="relative inline-flex items-center align-middle">
      <button
        type="button"
        aria-label={`Help: ${title}`}
        aria-expanded={open}
        title={title}
        onClick={(e) => {
          e.stopPropagation();
          setOpen((v) => !v);
        }}
        onKeyDown={(e) => {
          if (e.key === "Enter" || e.key === " ") {
            e.stopPropagation();
          }
        }}
        className="ml-1.5 inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-full border border-slate-600 bg-slate-900 text-[10px] font-bold leading-none text-slate-300 transition hover:border-indigo-400 hover:bg-indigo-950 hover:text-indigo-200 focus:outline-none focus:ring-1 focus:ring-indigo-400"
      >
        ?
      </button>
      {open && (
        <div
          role="dialog"
          aria-label={title}
          onClick={(e) => e.stopPropagation()}
          className="absolute left-0 top-6 z-40 w-72 rounded-xl border border-indigo-700/70 bg-slate-900/95 p-3 text-left text-xs font-normal normal-case tracking-normal text-slate-200 shadow-2xl backdrop-blur"
        >
          <div className="flex items-start justify-between gap-2">
            <p className="font-semibold text-indigo-200">{title}</p>
            <button
              type="button"
              aria-label="Close help"
              onClick={() => setOpen(false)}
              className="text-slate-400 hover:text-white"
            >
              &times;
            </button>
          </div>
          <p className="mt-1.5 leading-relaxed text-slate-300">{body}</p>
          {uri && (
            <code className="mt-2 block break-all rounded border border-slate-800 bg-slate-950 px-2 py-1 font-mono text-[11px] text-emerald-300">
              {uri}
            </code>
          )}
          {docPath && (
            <a
              href={`${DOCS_BASE}${docPath}`}
              target="_blank"
              rel="noreferrer"
              className="mt-2 inline-block text-[11px] font-medium text-indigo-400 hover:text-indigo-300 hover:underline"
            >
              Read docs &rarr;
            </a>
          )}
        </div>
      )}
    </span>
  );
}
