import type { SessionSnapshot, SidearEvent, SidearStore, SpeakerUpdateRequest } from './store.ts';

const SSE_EVENTS = ['transcript.delta', 'transcript.final', 'speaker.updated', 'state.patch', 'card.emit', 'media.out'];
export type SinkConfig = { apiBase: string; sessionId: string };

export function resolveSinkConfig(search = window.location.search): SinkConfig {
  const params = new URLSearchParams(search);
  return {
    apiBase: (params.get('api') ?? '').trim().replace(/\/+$/, ''),
    sessionId: (params.get('session') ?? 'default').trim() || 'default',
  };
}

export class SidearClient {
  private ws?: WebSocket;
  private sse?: EventSource;
  private abort?: AbortController;
  private timer?: ReturnType<typeof setTimeout>;
  private gen = 0;
  private attempt = 0;

  constructor(private readonly config: SinkConfig, private readonly store: SidearStore) {}

  private url(path: string, ws = false): string {
    const api = this.config.apiBase;
    const wsRoot = /^https?:\/\//.test(api)
      ? api.replace(/^http/, 'ws')
      : api || `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}`;
    return `${ws ? wsRoot : api}${ws ? '/ws' : '/api'}/sessions/${encodeURIComponent(this.config.sessionId)}${path}`;
  }

  start(): void {
    this.stop();
    this.attempt = 0;
    void this.connect();
  }

  stop(): void {
    this.gen += 1;
    clearTimeout(this.timer);
    this.abort?.abort();
    this.ws?.close();
    this.sse?.close();
    this.timer = this.abort = this.ws = this.sse = undefined;
  }

  // Returns void intentionally: ordered WS/SSE delivers speaker.updated so lastSeq never skips ahead.
  async updateSpeaker(speakerId: string, payload: SpeakerUpdateRequest): Promise<void> {
    const res = await fetch(this.url(`/speakers/${encodeURIComponent(speakerId)}`), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    if (!res.ok) {
      const err = (await res.json().catch(() => null)) as { detail?: string; message?: string } | null;
      throw new Error(`Could not update speaker (${err?.detail ?? err?.message ?? `HTTP ${res.status}`})`);
    }
  }

  private async connect(): Promise<void> {
    this.stop();
    const gen = this.gen;
    this.store.setTransport(
      this.attempt === 0 ? 'connecting' : 'reconnecting',
      this.attempt === 0 ? 'Connecting…' : `Reconnecting (attempt ${this.attempt})…`,
    );
    this.abort = new AbortController();
    try {
      const res = await fetch(this.url('/snapshot'), { signal: this.abort.signal });
      if (gen !== this.gen) return;
      if (res.status === 404) {
        return this.store.setTransport('not_found', `Session "${this.config.sessionId}" not found (HTTP 404).`);
      }
      if (!res.ok) throw new Error(`Snapshot HTTP ${res.status}`);
      const snap = (await res.json()) as SessionSnapshot;
      if (gen === this.gen) this.store.applySnapshot(snap);
    } catch (err) {
      if (gen === this.gen) this.retry(err instanceof Error ? err.message : 'Unable to reach server');
      return;
    }
    if (gen === this.gen) this.openWs(gen);
  }

  private onFrame(gen: number, raw: unknown): void {
    if (gen !== this.gen || typeof raw !== 'string' || !raw.trim()) return;
    try {
      const ev = JSON.parse(raw) as Partial<SidearEvent>;
      if (typeof ev?.type === 'string') this.store.applyEvent(ev as SidearEvent);
    } catch {
      // Ignore keepalive frames
    }
  }

  private openWs(gen: number): void {
    let opened = false;
    const socket = new WebSocket(this.url(`/events?since_seq=${this.store.lastSeq}`, true));
    this.ws = socket;
    socket.onopen = () => {
      if (gen !== this.gen) return;
      opened = true;
      this.attempt = 0;
      this.store.setTransport('ws', 'Live via WebSocket');
    };
    socket.onmessage = (ev) => this.onFrame(gen, ev.data);
    socket.onclose = (ev) => {
      if (gen !== this.gen) return;
      this.ws = undefined;
      if (ev.code === 4404) this.store.setTransport('not_found', `Session "${this.config.sessionId}" not found (WS 4404).`);
      else if (!opened) this.openSse(gen);
      else this.retry('WebSocket closed');
    };
  }

  private openSse(gen: number): void {
    const src = new EventSource(this.url(`/events?since_seq=${this.store.lastSeq}`));
    this.sse = src;
    const onMsg = (ev: MessageEvent<string>) => this.onFrame(gen, ev.data);
    src.onopen = () => {
      if (gen !== this.gen) return;
      this.attempt = 0;
      this.store.setTransport('sse', 'Live via SSE fallback');
    };
    src.onmessage = onMsg;
    for (const t of SSE_EVENTS) src.addEventListener(t, onMsg as EventListener);
    src.onerror = () => gen === this.gen && this.retry('Event stream interrupted');
  }

  private retry(reason: string): void {
    this.stop();
    const gen = this.gen;
    this.attempt += 1;
    const delay = Math.round(Math.min(10_000, 800 * Math.pow(1.8, Math.min(this.attempt - 1, 5))) + Math.random() * 350);
    this.store.setTransport(this.attempt >= 4 ? 'error' : 'reconnecting', `${reason} — retrying in ${(delay / 1000).toFixed(1)}s`);
    this.timer = setTimeout(() => gen === this.gen && void this.connect(), delay);
  }
}
