import { useEffect, useRef, useState } from "react";
import { ApiError, cancelExecution, streamSse } from "../api";
import type { LiveFeedItem } from "../types";
import { runPath } from "../urlState";

interface LiveFeedPanelProps {
  title: string;
  streamUrl: string;
  jobId?: string | null;
  onNavigate?: (path: string) => void;
  onAuthExpired: () => void;
  onFinished?: (doneItem?: LiveFeedItem) => void;
  onClose?: () => void;
}

export function LiveFeedPanel({
  title,
  streamUrl,
  jobId,
  onNavigate,
  onAuthExpired,
  onFinished,
  onClose,
}: LiveFeedPanelProps) {
  const [items, setItems] = useState<LiveFeedItem[]>([]);
  const [doneItem, setDoneItem] = useState<LiveFeedItem | null>(null);
  const [detectedRunId, setDetectedRunId] = useState<string | null>(null);
  const [streaming, setStreaming] = useState(true);
  const [cancelling, setCancelling] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const onAuthExpiredRef = useRef(onAuthExpired);
  const onFinishedRef = useRef(onFinished);
  onAuthExpiredRef.current = onAuthExpired;
  onFinishedRef.current = onFinished;

  useEffect(() => {
    const controller = new AbortController();
    setItems([]);
    setDoneItem(null);
    setDetectedRunId(null);
    setStreaming(true);
    setError(null);

    let lastDone: LiveFeedItem | undefined;
    void streamSse(
      streamUrl,
      {
        onItem: (item) => {
          setItems((prev) => [...prev, item]);
          if (item.run_id) {
            setDetectedRunId(item.run_id);
          }
          if (item.type === "done") {
            lastDone = item;
            setDoneItem(item);
            setStreaming(false);
          }
        },
        onDone: () => {
          setStreaming(false);
          onFinishedRef.current?.(lastDone);
        },
        onError: (err) => {
          setStreaming(false);
          if (err instanceof ApiError && err.status === 401) {
            onAuthExpiredRef.current();
            return;
          }
          setError(err.message);
        },
      },
      { signal: controller.signal },
    );

    return () => {
      controller.abort();
    };
  }, [streamUrl]);

  async function handleCancel() {
    if (!jobId) return;
    setCancelling(true);
    try {
      await cancelExecution(jobId);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Cancel failed.");
    } finally {
      setCancelling(false);
    }
  }

  const textDeltas = items
    .filter((it) => it.type === "text" && typeof it.text === "string")
    .map((it) => it.text ?? "")
    .join("");
  const logLines = items
    .filter((it) => it.type === "log" && typeof it.text === "string")
    .map((it) => it.text ?? "")
    .join("");
  const eventItems = items.filter((it) => it.type === "event");

  return (
    <section className="space-y-3 rounded-xl border border-indigo-800/70 bg-slate-900 p-5 text-xs">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <span
            className={`h-2 w-2 rounded-full ${
              streaming
                ? "animate-pulse bg-emerald-400"
                : doneItem?.status === "completed"
                  ? "bg-emerald-500"
                  : "bg-amber-400"
            }`}
          />
          <h3 className="text-sm font-semibold text-white">{title}</h3>
          {doneItem?.status && (
            <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-slate-200">
              {doneItem.status}
            </span>
          )}
        </div>
        <div className="flex items-center gap-2">
          {detectedRunId && onNavigate && (
            <button
              type="button"
              onClick={() => onNavigate(runPath(detectedRunId))}
              className="rounded-lg border border-indigo-600 px-2.5 py-1 font-mono text-[11px] text-indigo-300 hover:bg-indigo-950"
            >
              Open Run {detectedRunId}
            </button>
          )}
          {jobId && streaming && (
            <button
              type="button"
              disabled={cancelling}
              onClick={() => void handleCancel()}
              className="rounded-lg border border-rose-700 px-2.5 py-1 font-medium text-rose-300 hover:bg-rose-950 disabled:opacity-50"
            >
              {cancelling ? "Cancelling..." : "Cancel Job"}
            </button>
          )}
          {onClose && (
            <button
              type="button"
              onClick={onClose}
              className="rounded-lg border border-slate-700 px-2.5 py-1 text-slate-300 hover:border-slate-500"
            >
              Close
            </button>
          )}
        </div>
      </div>

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-3 py-2 text-rose-200">
          {error}
        </div>
      )}

      {textDeltas && (
        <div>
          <p className="mb-1 text-[11px] font-semibold uppercase tracking-wider text-slate-400">Model Answer</p>
          <pre className="max-h-60 overflow-auto whitespace-pre-wrap rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-emerald-200">
            {textDeltas}
          </pre>
        </div>
      )}

      {logLines && (
        <div>
          <p className="mb-1 text-[11px] font-semibold uppercase tracking-wider text-slate-400">Live Output</p>
          <pre className="max-h-72 overflow-auto whitespace-pre-wrap rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-[11px] text-slate-200">
            {logLines}
          </pre>
        </div>
      )}

      {eventItems.length > 0 && (
        <div>
          <p className="mb-1 text-[11px] font-semibold uppercase tracking-wider text-slate-400">
            Streamed Evidence Events ({eventItems.length})
          </p>
          <div className="max-h-56 overflow-auto rounded-lg border border-slate-800 bg-slate-950/80 p-2 font-mono text-[11px]">
            {eventItems.map((ev, i) => (
              <div key={`${ev.n ?? i}-${ev.seq ?? i}`} className="flex items-center justify-between gap-3 py-1">
                <span className="text-indigo-300">
                  #{ev.n} {ev.event}
                </span>
                <span className="text-slate-400">{ev.component || ""}</span>
                <span className="text-slate-500">{ev.time || ""}</span>
              </div>
            ))}
          </div>
        </div>
      )}

      {items.length === 0 && streaming && <p className="text-slate-400">Waiting for worker events...</p>}
    </section>
  );
}
