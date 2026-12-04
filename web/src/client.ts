import { ALL_EVENT_TYPES } from './types.ts';
import type {
  SessionSnapshot,
  SidearEvent,
  SinkConfig,
  SpeakerProfile,
  SpeakerUpdateRequest,
} from './types.ts';
import type { SidearStore } from './store.ts';

export function resolveSinkConfig(search: string = window.location.search): SinkConfig {
  const params = new URLSearchParams(search);
  const rawApi = (params.get('api') ?? '').trim().replace(/\/+$/, '');
  const rawSession = (params.get('session') ?? 'default').trim() || 'default';
  return {
    apiBase: rawApi,
    sessionId: rawSession,
  };
}

function buildWsBase(apiBase: string): string {
  if (apiBase) {
    if (apiBase.startsWith('https://')) return `wss://${apiBase.slice('https://'.length)}`;
    if (apiBase.startsWith('http://')) return `ws://${apiBase.slice('http://'.length)}`;
    if (apiBase.startsWith('wss://') || apiBase.startsWith('ws://')) return apiBase;
  }
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${window.location.host}`;
}

export class SidearClient {
  private readonly config: SinkConfig;
  private readonly store: SidearStore;

  private ws: WebSocket | null = null;
  private sse: EventSource | null = null;
  private abortController: AbortController | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private attempt = 0;
  private wsConsecutiveFailures = 0;
  private stopped = false;

  constructor(config: SinkConfig, store: SidearStore) {
    this.config = config;
    this.store = store;
  }

  private get encodedSession(): string {
    return encodeURIComponent(this.config.sessionId);
  }

  private snapshotUrl(): string {
    return `${this.config.apiBase}/api/sessions/${this.encodedSession}/snapshot`;
  }

  private wsEventsUrl(sinceSeq: number): string {
    return `${buildWsBase(this.config.apiBase)}/ws/sessions/${this.encodedSession}/events?since_seq=${sinceSeq}`;
  }

  private sseEventsUrl(sinceSeq: number): string {
    return `${this.config.apiBase}/api/sessions/${this.encodedSession}/events?since_seq=${sinceSeq}`;
  }

  private speakerUpdateUrl(speakerId: string): string {
    return `${this.config.apiBase}/api/sessions/${this.encodedSession}/speakers/${encodeURIComponent(speakerId)}`;
  }

  start(): void {
    this.stopped = false;
    this.attempt = 0;
    this.wsConsecutiveFailures = 0;
    void this.connectCycle();
  }

  reconnect(): void {
    this.stopped = false;
    this.attempt = 0;
    this.wsConsecutiveFailures = 0;
    this.teardownStreams();
    void this.connectCycle();
  }

  stop(): void {
    this.stopped = true;
    this.teardownStreams();
  }

  async updateSpeaker(
    speakerId: string,
    payload: SpeakerUpdateRequest,
  ): Promise<{ event?: SidearEvent; speaker?: Partial<SpeakerProfile> | null } | null> {
    const res = await fetch(this.speakerUpdateUrl(speakerId), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });

    if (!res.ok) {
      let detail = `HTTP ${res.status}`;
      try {
        const errBody = (await res.json()) as { detail?: unknown; message?: unknown };
        if (typeof errBody.detail === 'string') detail = errBody.detail;
        else if (typeof errBody.message === 'string') detail = errBody.message;
      } catch {
        // Ignore non-JSON error body
      }
      throw new Error(`Could not update speaker (${detail})`);
    }

    try {
      const body = (await res.json()) as Record<string, unknown>;
      if (body && typeof body === 'object' && ('event' in body || 'speaker' in body)) {
        return body as { event?: SidearEvent; speaker?: Partial<SpeakerProfile> | null };
      }
      return { speaker: body as Partial<SpeakerProfile> };
    } catch {
      return null;
    }
  }

  private teardownStreams(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.abortController) {
      this.abortController.abort();
      this.abortController = null;
    }
    if (this.ws) {
      this.ws.onopen = null;
      this.ws.onmessage = null;
      this.ws.onerror = null;
      this.ws.onclose = null;
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close();
      }
      this.ws = null;
    }
    if (this.sse) {
      this.sse.close();
      this.sse = null;
    }
  }

  private async connectCycle(): Promise<void> {
    if (this.stopped) return;
    this.teardownStreams();

    this.store.setTransport({
      kind: this.attempt === 0 ? 'connecting' : 'reconnecting',
      detail:
        this.attempt === 0
          ? 'Connecting to Sidear core…'
          : `Reconnecting to Sidear core (attempt ${this.attempt})…`,
      attempt: this.attempt,
    });

    const controller = new AbortController();
    this.abortController = controller;

    try {
      const res = await fetch(this.snapshotUrl(), {
        signal: controller.signal,
        headers: { Accept: 'application/json' },
      });
      if (!res.ok) {
        throw new Error(`Snapshot returned HTTP ${res.status}`);
      }
      const snapshot = (await res.json()) as SessionSnapshot;
      if (this.stopped || controller.signal.aborted) return;
      this.store.applySnapshot(snapshot);
    } catch (err) {
      if (this.stopped || controller.signal.aborted) return;
      const reason = err instanceof Error ? err.message : 'Unable to reach Sidear core';
      this.scheduleReconnect(reason);
      return;
    }

    if (this.stopped) return;

    if (this.wsConsecutiveFailures >= 2) {
      this.openSseStream();
    } else {
      this.openWebSocketStream();
    }
  }

  private openWebSocketStream(): void {
    const url = this.wsEventsUrl(this.store.lastSeq);
    let opened = false;
    let settled = false;

    let socket: WebSocket;
    try {
      socket = new WebSocket(url);
    } catch {
      this.wsConsecutiveFailures += 1;
      this.openSseStream();
      return;
    }

    this.ws = socket;

    socket.onopen = () => {
      if (this.ws !== socket || this.stopped) return;
      opened = true;
      this.attempt = 0;
      this.wsConsecutiveFailures = 0;
      this.store.setTransport({
        kind: 'ws',
        detail: 'Live via WebSocket',
        attempt: 0,
      });
    };

    socket.onmessage = (msg) => {
      if (this.ws !== socket || this.stopped) return;
      this.handleRawEventPayload(msg.data);
    };

    socket.onerror = () => {
      // Wait for onclose to decide fallback/reconnect
    };

    socket.onclose = () => {
      if (this.ws !== socket || this.stopped || settled) return;
      settled = true;
      this.ws = null;

      if (!opened) {
        this.wsConsecutiveFailures += 1;
        this.openSseStream();
      } else {
        this.scheduleReconnect('WebSocket connection closed');
      }
    };
  }

  private openSseStream(): void {
    if (this.stopped || typeof EventSource === 'undefined') {
      this.scheduleReconnect('Live stream unavailable');
      return;
    }

    const url = this.sseEventsUrl(this.store.lastSeq);
    const source = new EventSource(url);
    this.sse = source;

    const handleSseMessage = (ev: MessageEvent<string>) => {
      if (this.sse !== source || this.stopped) return;
      this.handleRawEventPayload(ev.data);
    };

    source.onopen = () => {
      if (this.sse !== source || this.stopped) return;
      this.attempt = 0;
      this.store.setTransport({
        kind: 'sse',
        detail: 'Live via SSE fallback',
        attempt: 0,
      });
    };

    source.onmessage = handleSseMessage;
    for (const eventType of ALL_EVENT_TYPES) {
      source.addEventListener(eventType, handleSseMessage as EventListener);
    }

    source.onerror = () => {
      if (this.sse !== source || this.stopped) return;
      source.close();
      this.sse = null;
      this.wsConsecutiveFailures = 0;
      this.scheduleReconnect('Event stream interrupted');
    };
  }

  private handleRawEventPayload(raw: unknown): void {
    if (typeof raw !== 'string' || !raw.trim()) return;
    try {
      const parsed = JSON.parse(raw) as SidearEvent;
      if (parsed && typeof parsed === 'object' && typeof parsed.type === 'string') {
        this.store.applyEvent(parsed);
      }
    } catch {
      // Ignore non-JSON keepalive frames
    }
  }

  private scheduleReconnect(reason: string): void {
    if (this.stopped) return;
    this.teardownStreams();
    this.attempt += 1;
    const baseMs = Math.min(10_000, 800 * Math.pow(1.8, Math.min(this.attempt - 1, 5)));
    const jitterMs = Math.round(Math.random() * 350);
    const delayMs = Math.round(baseMs + jitterMs);

    this.store.setTransport({
      kind: this.attempt >= 4 ? 'error' : 'reconnecting',
      detail: `${reason} — retrying in ${(delayMs / 1000).toFixed(1)}s`,
      attempt: this.attempt,
    });

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connectCycle();
    }, delayMs);
  }
}
