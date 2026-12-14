import {
  LIVE_EVENT_TYPES,
  type MediaStopRequest,
  type SessionSnapshot,
  type SidearEvent,
  type SidearStore,
  type SpeakerUpdateRequest,
  type UserInputRequest,
} from './store.ts';

export type SinkConfig = { apiBase: string; sessionId: string; apiError?: string };

const badApi = (s: string) => `Invalid ?api= value "${s}" (use /path or http(s):// URL).`;

function formatErrorDetail(raw: unknown): string | null {
  if (typeof raw === 'string') return raw.trim() || null;
  if (Array.isArray(raw)) {
    const parts = raw.map((item) => {
      if (typeof item === 'string') return item.trim();
      const msg = item && typeof item === 'object' ? (item as { msg?: unknown }).msg : undefined;
      return typeof msg === 'string' && msg.trim() ? msg.trim() : JSON.stringify(item) ?? '';
    }).filter(Boolean);
    return parts.length ? parts.join('; ') : null;
  }
  return raw != null && typeof raw === 'object' ? JSON.stringify(raw) : raw == null ? null : String(raw);
}

function parseApiBase(raw: string): { apiBase: string; apiError?: string } {
  const s = raw.trim();
  if (!s) return { apiBase: '' };
  if (/[\s\u0000-\u001f\u007f]/.test(s)) return { apiBase: '', apiError: badApi(s) };
  if (s.startsWith('/')) {
    return /^\/[/\\]/.test(s) || /[?#]/.test(s) ? { apiBase: '', apiError: badApi(s) } : { apiBase: s.replace(/\/+$/, '') };
  }
  if (/^https?:\/\//i.test(s)) {
    try {
      const u = new URL(s);
      if ((u.protocol === 'http:' || u.protocol === 'https:') && !u.search && !u.hash && !u.username && !u.password) {
        return { apiBase: `${u.origin}${u.pathname}`.replace(/\/+$/, '') };
      }
    } catch { /* fall through */ }
  }
  return { apiBase: '', apiError: badApi(s) };
}

export function resolveSinkConfig(search = globalThis.location?.search ?? ''): SinkConfig {
  const params = new URLSearchParams(search);
  return { ...parseApiBase(params.get('api') ?? ''), sessionId: (params.get('session') ?? 'default').trim() || 'default' };
}

export class SidearClient {
  private readonly config: SinkConfig;
  private readonly store: SidearStore;
  private ws?: WebSocket;
  private sse?: EventSource;
  private abort?: AbortController;
  private timer?: ReturnType<typeof setTimeout>;
  private gen = 0;
  private attempt = 0;

  constructor(config: SinkConfig, store: SidearStore) {
    this.config = config.apiError ? config : { ...config, ...parseApiBase(config.apiBase) };
    this.store = store;
  }

  private url(path: string, ws = false): string {
    const api = this.config.apiBase;
    const loc = globalThis.location;
    const wsOrigin = `${loc?.protocol === 'https:' ? 'wss:' : 'ws:'}//${loc?.host || 'localhost'}`;
    const wsRoot = /^https?:\/\//.test(api) ? api.replace(/^http/, 'ws') : `${wsOrigin}${api}`;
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

  mediaUrl(mediaId: string): string {
    if (this.config.apiError) throw new Error(this.config.apiError);
    return this.url(`/media/${encodeURIComponent(mediaId)}`);
  }

  exportUrl(format: 'md' | 'json' = 'md'): string {
    if (this.config.apiError) throw new Error(this.config.apiError);
    return this.url(`/export?format=${encodeURIComponent(format)}`);
  }

  private fetchSnapshot(signal: AbortSignal): Promise<Response> {
    return fetch(this.url('/snapshot'), { signal, cache: 'no-store' });
  }

  async readAsrMode(signal: AbortSignal): Promise<string | undefined> {
    const res = await this.fetchSnapshot(signal);
    if (!res.ok) return undefined;
    const snap = await res.json() as SessionSnapshot;
    return typeof snap.asr_mode === 'string' ? snap.asr_mode : undefined;
  }

  private async postJson(path: string, body: unknown, action: string): Promise<void> {
    if (this.config.apiError) throw new Error(this.config.apiError);
    const res = await fetch(this.url(path), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!res.ok) {
      const err = (await res.json().catch(() => null)) as { detail?: unknown; message?: unknown } | null;
      const reason = formatErrorDetail(err?.detail) ?? formatErrorDetail(err?.message) ?? `HTTP ${res.status}`;
      throw new Error(`Could not ${action} (${reason})`);
    }
  }

  // Mutations return void intentionally: ordered WS/SSE delivers state updates so lastSeq never skips ahead.
  async updateSpeaker(speakerId: string, payload: SpeakerUpdateRequest): Promise<void> {
    await this.postJson(`/speakers/${encodeURIComponent(speakerId)}`, payload, 'update speaker');
  }

  async reassignSegmentSpeaker(segId: string, speakerId: string): Promise<void> {
    const trimmedSeg = segId.trim();
    const trimmedSpeaker = speakerId.trim();
    if (!trimmedSeg) throw new Error('Segment ID is required.');
    if (!trimmedSpeaker) throw new Error('Speaker ID is required.');
    await this.postJson(
      `/segments/${encodeURIComponent(trimmedSeg)}/speaker`,
      { speaker_id: trimmedSpeaker },
      'reassign segment speaker',
    );
  }

  async sendUserInput(text: string, opts?: Omit<UserInputRequest, 'text'>): Promise<void> {
    const trimmed = text.trim();
    if (!trimmed) throw new Error('Input text is required.');
    const body: UserInputRequest = { text: trimmed, modality: opts?.modality ?? 'text' };
    if (opts?.target) body.target = opts.target;
    if (opts?.reply_to) body.reply_to = opts.reply_to;
    await this.postJson('/inputs', body, 'send input');
  }

  async stopMedia(opts?: MediaStopRequest): Promise<void> {
    const body: { channel?: string; media_id?: string } = {};
    if (opts?.channel) body.channel = opts.channel;
    if (opts?.media_id) body.media_id = opts.media_id;
    await this.postJson('/media/stop', body, 'stop media');
  }

  private async connect(): Promise<void> {
    this.stop();
    const gen = this.gen;
    if (this.config.apiError) return this.store.setTransport('error', this.config.apiError);
    this.store.setTransport(
      this.attempt === 0 ? 'connecting' : 'reconnecting',
      this.attempt === 0 ? 'Connecting…' : `Reconnecting (attempt ${this.attempt})…`,
    );
    this.abort = new AbortController();
    try {
      const res = await this.fetchSnapshot(this.abort.signal);
      if (gen !== this.gen) return;
      if (res.status === 404) return this.store.setTransport('not_found', `Session "${this.config.sessionId}" not found (HTTP 404).`);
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
    } catch { /* Ignore keepalive frames */ }
  }

  private openWs(gen: number): void {
    let opened = false;
    let socket: WebSocket;
    try { socket = new WebSocket(this.url(`/events?since_seq=${this.store.lastSeq}`, true)); }
    catch { return this.openSse(gen); }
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
    let src: EventSource;
    try { src = new EventSource(this.url(`/events?since_seq=${this.store.lastSeq}`)); }
    catch (err) { return this.retry(err instanceof Error ? err.message : 'Unable to open event stream'); }
    this.sse = src;
    const onMsg = (ev: MessageEvent<string>) => this.onFrame(gen, ev.data);
    src.onopen = () => {
      if (gen !== this.gen) return;
      this.attempt = 0;
      this.store.setTransport('sse', 'Live via SSE fallback');
    };
    src.onmessage = onMsg;
    for (const t of LIVE_EVENT_TYPES) src.addEventListener(t, onMsg as EventListener);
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
