import type { WaitSseEvent } from "./types.ts";

type WaitEventListener = (event: WaitSseEvent) => void;
type WaitStatusListener = (connected: boolean) => void;

/**
 * Per-tab fan-out bus fed by the single `/api/v1/waits/events` SSE stream in `AppShell`.
 * Prevents `WaitsView` and `EvidenceWorkspace` from opening duplicate permanent HTTP/1.1 streams.
 */
export class WaitEventsBus {
  private readonly eventListeners = new Set<WaitEventListener>();
  private readonly statusListeners = new Set<WaitStatusListener>();
  private connected = false;

  subscribe(listener: WaitEventListener): () => void {
    this.eventListeners.add(listener);
    return () => {
      this.eventListeners.delete(listener);
    };
  }

  subscribeStatus(listener: WaitStatusListener): () => void {
    this.statusListeners.add(listener);
    listener(this.connected);
    return () => {
      this.statusListeners.delete(listener);
    };
  }

  getConnected(): boolean {
    return this.connected;
  }

  setConnected(next: boolean): void {
    if (this.connected === next) return;
    this.connected = next;
    for (const listener of Array.from(this.statusListeners)) {
      listener(next);
    }
  }

  publish(event: WaitSseEvent): void {
    for (const listener of Array.from(this.eventListeners)) {
      listener(event);
    }
  }
}

export const waitEventsBus = new WaitEventsBus();
