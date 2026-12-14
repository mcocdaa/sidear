import { DEFAULT_DESKTOP_CONFIG, type DesktopConfig, type HostBridge } from './hostBridge.ts';
import {
  LIVE_EVENT_TYPES,
  type MediaStopRequest,
  type QualityMarker,
  type QualitySnapshot,
  type QualityTrackMetrics,
  type SessionSnapshot,
  type SidearEvent,
  type SidearStore,
  type SpeakerUpdateRequest,
  type UserInputRequest,
} from './store.ts';

export type SinkConfig = {
  apiBase: string;
  sessionId: string;
  apiError?: string;
};

export interface HealthResponse {
  status: string;
  version?: string;
}

export interface ServerCapabilitiesInfo {
  pairing: boolean;
  diagnostics: boolean;
}

export interface CreateSessionResult {
  session_id: string;
}

export interface CreateSessionOptions extends RequestTargetOverride {
  diagnostics?: boolean;
}

export interface SessionInviteResult {
  code: string;
  expires_in: number;
}

export interface BrowserPairResult {
  role: string;
  session_id?: string | null;
  device_id?: string | null;
}

export interface LocationLike {
  hash?: string;
  pathname?: string;
  search?: string;
}

export interface HistoryLike {
  replaceState?: (data: unknown, unused: string, url?: string | URL | null) => void;
}

export interface BrowserPairApplyOptions {
  loc?: LocationLike | null;
  hist?: HistoryLike | null;
  override?: RequestTargetOverride;
  isMounted?: () => boolean;
}

export interface RedeemBrowserPairResult {
  paired: BrowserPairResult;
  persistedUrl: string | null;
  applied: boolean;
}

export interface ClientRequestError extends Error {
  status?: number;
}

export interface RequestTargetOverride {
  apiBase?: string;
}

export interface PrepareSessionOptions {
  pendingSessionId?: string | null;
  diagnostics?: boolean;
  override?: RequestTargetOverride;
  generateId?: () => string;
}

export interface PrepareSessionResult {
  sessionId: string;
  snapshot: SessionSnapshot;
  created: boolean;
}

export interface PrepareSessionError extends ClientRequestError {
  retrySessionId?: string | null;
  conflictSnapshot?: SessionSnapshot | null;
  conflictSessionId?: string | null;
}

interface RawHttpResult {
  status: number;
  ok: boolean;
  body: unknown;
  text: string;
}

const badApi = (s: string) => `Invalid ?api= value "${s}" (use /path or http(s):// URL).`;
const AUTH_REQUIRED_DETAIL = 'Pairing required — scan or enter a fresh invite link.';
const FORBIDDEN_DETAIL = 'Access denied (read-only).';
const SENSITIVE_URL_PARAMS = new Set(['pair', 'code', 'token', 'auth', 'access_token']);

function isObj(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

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

function extractBodyReason(body: unknown, text: string): string | null {
  if (body !== undefined) {
    if (isObj(body)) {
      return formatErrorDetail(body['detail']) ?? formatErrorDetail(body['message']);
    }
    return null;
  }
  const trimmed = text.trim();
  if (trimmed && !trimmed.startsWith('<')) return trimmed.slice(0, 200);
  return null;
}

export function generateSessionId(): string {
  const cryptoApi = globalThis.crypto;
  if (cryptoApi && typeof cryptoApi.randomUUID === 'function') {
    return `call-${cryptoApi.randomUUID()}`;
  }
  if (cryptoApi && typeof cryptoApi.getRandomValues === 'function') {
    const bytes = new Uint8Array(16);
    cryptoApi.getRandomValues(bytes);
    const hex = [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('');
    return `call-${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  }
  return `call-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

export function extractHashPairCode(
  locationLike?: LocationLike | null,
  historyLike?: HistoryLike | null,
): string | null {
  const loc = locationLike === undefined ? globalThis.location : locationLike;
  const hist = historyLike === undefined ? globalThis.history : historyLike;
  const rawHash = typeof loc?.hash === 'string' ? loc.hash : '';
  if (!rawHash || rawHash === '#') return null;

  const fragment = rawHash.startsWith('#') ? rawHash.slice(1) : rawHash;
  const params = new URLSearchParams(fragment);
  const code = params.get('pair')?.trim() || '';
  if (!code) return null;

  const cleanUrl = `${loc?.pathname || '/'}${loc?.search || ''}`;
  try {
    hist?.replaceState?.(null, '', cleanUrl);
  } catch {
    /* Ignore opaque origin replaceState restrictions */
  }
  return code;
}

export function persistBrowserSessionInUrl(
  sessionId: string,
  loc?: LocationLike | null,
  hist?: HistoryLike | null,
): string | null {
  const trimmed = typeof sessionId === 'string' ? sessionId.trim() : '';
  if (!trimmed) return null;

  const targetLoc = loc === undefined ? globalThis.location : loc;
  const targetHist = hist === undefined ? globalThis.history : hist;
  if (!targetLoc) return null;

  const rawSearch = typeof targetLoc.search === 'string' ? targetLoc.search : '';
  const params = new URLSearchParams(rawSearch);
  const keysToDelete = new Set<string>();
  for (const key of params.keys()) {
    if (SENSITIVE_URL_PARAMS.has(key.toLowerCase())) {
      keysToDelete.add(key);
    }
  }
  for (const key of keysToDelete) {
    params.delete(key);
  }
  params.set('session', trimmed);

  const rawPathname = typeof targetLoc.pathname === 'string' && targetLoc.pathname ? targetLoc.pathname : '/';
  const pathname = rawPathname.replace(/^\/{2,}/, '/');
  const nextUrl = `${pathname}?${params.toString()}`;
  try {
    targetHist?.replaceState?.(null, '', nextUrl);
  } catch {
    return null;
  }
  return nextUrl;
}

export function applyBrowserPairResult(
  client: SidearClient,
  paired: BrowserPairResult,
  opts?: Pick<BrowserPairApplyOptions, 'loc' | 'hist'>,
): string | null {
  const sessionId = typeof paired.session_id === 'string' ? paired.session_id.trim() : '';
  if (sessionId) {
    const persistedUrl = client.isDesktopHost
      ? null
      : persistBrowserSessionInUrl(sessionId, opts?.loc, opts?.hist);
    client.reconfigure({ sessionId });
    return persistedUrl;
  }
  client.start();
  return null;
}

export async function redeemBrowserPairCode(
  client: SidearClient,
  code: string,
  opts?: BrowserPairApplyOptions,
): Promise<RedeemBrowserPairResult> {
  const paired = await client.pairBrowser(code, opts?.override);
  if (opts?.isMounted && !opts.isMounted()) {
    return { paired, persistedUrl: null, applied: false };
  }
  const persistedUrl = applyBrowserPairResult(client, paired, opts);
  return { paired, persistedUrl, applied: true };
}

export function parseApiBase(raw: string): { apiBase: string; apiError?: string } {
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

function normalizeQualityMarker(raw: unknown): QualityMarker | null {
  if (!isObj(raw)) return null;
  const markerId = typeof raw['marker_id'] === 'string' && raw['marker_id'].trim()
    ? raw['marker_id'].trim()
    : `marker_${Date.now()}`;
  const reason = typeof raw['reason'] === 'string' && raw['reason'].trim() ? raw['reason'].trim() : 'manual';
  const status = typeof raw['status'] === 'string' && raw['status'].trim() ? raw['status'].trim() : 'pending';
  const segId = typeof raw['seg_id'] === 'string' && raw['seg_id'].trim() ? raw['seg_id'].trim() : null;
  const error = typeof raw['error'] === 'string' && raw['error'].trim() ? raw['error'].trim() : null;
  return { marker_id: markerId, reason, status, seg_id: segId, error };
}

function normalizeQualitySnapshot(raw: unknown): QualitySnapshot {
  const obj = isObj(raw) ? raw : {};
  const tracks: Record<string, QualityTrackMetrics> = {};
  if (isObj(obj['tracks'])) {
    for (const [name, entry] of Object.entries(obj['tracks'])) {
      if (!isObj(entry)) continue;
      const lastAudio = typeof entry['last_audio_age_sec'] === 'number' && Number.isFinite(entry['last_audio_age_sec'])
        ? entry['last_audio_age_sec']
        : null;
      const lastFinal = typeof entry['last_final_age_sec'] === 'number' && Number.isFinite(entry['last_final_age_sec'])
        ? entry['last_final_age_sec']
        : null;
      const failures = typeof entry['failures'] === 'number' && Number.isFinite(entry['failures'])
        ? entry['failures']
        : undefined;
      tracks[name] = {
        last_audio_age_sec: lastAudio,
        last_final_age_sec: lastFinal,
        finals: typeof entry['finals'] === 'number' && Number.isFinite(entry['finals']) ? entry['finals'] : 0,
        speakers: typeof entry['speakers'] === 'number' && Number.isFinite(entry['speakers']) ? entry['speakers'] : 0,
        unresolved: typeof entry['unresolved'] === 'number' && Number.isFinite(entry['unresolved']) ? entry['unresolved'] : 0,
        ...(failures !== undefined ? { failures } : {}),
        ...(typeof entry['stalled'] === 'boolean' ? { stalled: entry['stalled'] } : {}),
      };
    }
  }
  const markers: QualityMarker[] = [];
  if (Array.isArray(obj['markers'])) {
    for (const item of obj['markers']) {
      const m = normalizeQualityMarker(item);
      if (m) markers.push(m);
    }
  }
  return {
    diagnostics: obj['diagnostics'] === true,
    tracks,
    markers,
  };
}

export async function prepareSessionForCapture(
  client: SidearClient,
  opts: PrepareSessionOptions = {},
): Promise<PrepareSessionResult> {
  const candidateId = opts.pendingSessionId?.trim() || (opts.generateId ?? generateSessionId)();
  let resolvedId: string;

  try {
    const res = await client.createSession(candidateId, {
      ...(opts.override ?? {}),
      diagnostics: Boolean(opts.diagnostics),
    });
    resolvedId = res.session_id || candidateId;
  } catch (err) {
    const reqErr = err as ClientRequestError | undefined;
    const status = reqErr?.status;
    if (status === 409) {
      const conflictSnap = await client.getSnapshot(candidateId, undefined, opts.override).catch(() => null);
      const detail = conflictSnap
        ? `status: ${conflictSnap.status ?? 'unknown'}, ASR: ${conflictSnap.asr_mode ?? 'unknown'}`
        : 'HTTP 409';
      const conflictErr = new Error(
        `Session "${candidateId}" already exists (${detail}). Start again to generate a fresh session ID.`,
      ) as PrepareSessionError;
      conflictErr.status = 409;
      conflictErr.retrySessionId = null;
      conflictErr.conflictSnapshot = conflictSnap;
      conflictErr.conflictSessionId = candidateId;
      throw conflictErr;
    }
    const isTransient = status === undefined || status >= 500 || status === 408;
    const wrapped = (err instanceof Error ? err : new Error('Could not create session.')) as PrepareSessionError;
    wrapped.retrySessionId = isTransient ? candidateId : null;
    throw wrapped;
  }

  const snapshot = await client.getSnapshot(resolvedId, undefined, opts.override);
  if (snapshot.status !== 'running') {
    const statusErr = new Error(
      `Cannot start capture: session "${resolvedId}" is ${snapshot.status ?? 'unknown'} (must be running).`,
    ) as PrepareSessionError;
    statusErr.retrySessionId = null;
    throw statusErr;
  }
  const asrMode = typeof snapshot.asr_mode === 'string' ? snapshot.asr_mode.trim().toLowerCase() : '';
  if (!asrMode || asrMode === 'none') {
    const asrErr = new Error(
      `Cannot start capture: server has no ASR engine active (asr_mode=${asrMode || 'missing'}). Configure an ASR backend on the server before capturing.`,
    ) as PrepareSessionError;
    asrErr.retrySessionId = null;
    throw asrErr;
  }

  return { sessionId: resolvedId, snapshot, created: true };
}

export class SidearClient {
  private config: SinkConfig;
  private readonly store: SidearStore;
  private readonly bridge?: HostBridge;
  private ws?: WebSocket;
  private sse?: EventSource;
  private abort?: AbortController;
  private timer?: ReturnType<typeof setTimeout>;
  private nativeUnlisten?: () => void;
  private nativeSubscribed = false;
  private nativeSubQueue: Promise<void> = Promise.resolve();
  private gen = 0;
  private attempt = 0;

  constructor(config: SinkConfig, store: SidearStore, bridge?: HostBridge) {
    this.config = config.apiError ? { ...config } : { ...config, ...parseApiBase(config.apiBase) };
    this.store = store;
    this.bridge = bridge;
  }

  get isDesktopHost(): boolean {
    return Boolean(this.bridge?.isDesktopHost);
  }

  private get isDesktop(): boolean {
    return this.isDesktopHost;
  }

  getConfig(): Readonly<SinkConfig> {
    return { ...this.config };
  }

  private assertNotViewer(action: string): void {
    if (this.store.isViewer) {
      throw new Error(`Read-only viewer cannot ${action}.`);
    }
  }

  private assertCanEditSpeakers(action: string): void {
    this.assertNotViewer(action);
    if (this.config.apiError) throw new Error(this.config.apiError);
    if (!this.store.capabilities.editSpeakers) {
      throw new Error(`Cannot ${action}: speaker editing is disabled.`);
    }
  }

  private assertCanSendInput(action: string): void {
    this.assertNotViewer(action);
    if (this.config.apiError) throw new Error(this.config.apiError);
    if (!this.store.capabilities.sendInput) {
      throw new Error(`Cannot ${action}: sending input is disabled.`);
    }
  }

  private assertNotReadOnly(action: string): void {
    this.assertNotViewer(action);
    if (this.config.apiError) throw new Error(this.config.apiError);
    if (this.store.capabilities.readOnly) {
      throw new Error(`Cannot ${action} in read-only mode.`);
    }
  }

  private resolveTarget(override?: RequestTargetOverride): { apiBase: string; apiError?: string } {
    if (override?.apiBase !== undefined) {
      const parsed = parseApiBase(override.apiBase);
      return { apiBase: parsed.apiBase, ...(parsed.apiError ? { apiError: parsed.apiError } : {}) };
    }
    return {
      apiBase: this.config.apiBase,
      ...(this.config.apiError ? { apiError: this.config.apiError } : {}),
    };
  }

  private sessionApiPath(path: string, sessionId = this.config.sessionId): string {
    return `/api/sessions/${encodeURIComponent(sessionId)}${path}`;
  }

  private url(path: string, ws = false): string {
    const api = this.config.apiBase;
    const loc = globalThis.location;
    const wsOrigin = `${loc?.protocol === 'https:' ? 'wss:' : 'ws:'}//${loc?.host || 'localhost'}`;
    const wsRoot = /^https?:\/\//.test(api) ? api.replace(/^http/, 'ws') : `${wsOrigin}${api}`;
    return `${ws ? wsRoot : api}${ws ? '/ws' : '/api'}/sessions/${encodeURIComponent(this.config.sessionId)}${path}`;
  }

  private async requestRaw(
    method: string,
    apiPath: string,
    opts?: { body?: unknown; signal?: AbortSignal; override?: RequestTargetOverride },
  ): Promise<RawHttpResult> {
    const target = this.resolveTarget(opts?.override);
    if (target.apiError) throw new Error(target.apiError);

    if (this.isDesktop && this.bridge) {
      const res = await this.bridge.serverRequest({
        serverUrl: target.apiBase,
        method,
        path: apiPath,
        ...(opts?.body !== undefined ? { body: opts.body } : {}),
      });
      return {
        status: res.status,
        ok: res.ok,
        body: res.body,
        text: typeof res.text === 'string' ? res.text : '',
      };
    }

    const init: RequestInit = {
      method,
      cache: 'no-store',
      credentials: 'same-origin',
      ...(opts?.signal ? { signal: opts.signal } : {}),
      ...(opts?.body !== undefined ? { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(opts.body) } : {}),
    };
    const res = await fetch(`${target.apiBase}${apiPath}`, init);
    const text = await res.text();
    let body: unknown = undefined;
    if (text.trim()) {
      try { body = JSON.parse(text); } catch { /* Non-JSON response */ }
    }
    return { status: res.status, ok: res.ok, body, text };
  }

  private toRequestError(res: RawHttpResult, action: string): ClientRequestError {
    const reason = extractBodyReason(res.body, res.text) ?? `HTTP ${res.status}`;
    const error = new Error(`Could not ${action} (${reason})`) as ClientRequestError;
    error.status = res.status;
    return error;
  }

  private teardownLocal(): void {
    this.gen += 1;
    clearTimeout(this.timer);
    this.abort?.abort();
    this.ws?.close();
    this.sse?.close();
    this.nativeUnlisten?.();
    this.timer = this.abort = this.ws = this.sse = this.nativeUnlisten = undefined;
  }

  private enqueueNativeSub(op: () => Promise<void>): Promise<void> {
    const next = this.nativeSubQueue.then(op, op);
    this.nativeSubQueue = next.catch(() => undefined);
    return next;
  }

  private enqueueNativeUnsubscribe(expectedGen: number): void {
    const bridge = this.bridge;
    if (!this.nativeSubscribed || !bridge?.isDesktopHost) return;
    this.nativeSubscribed = false;
    void this.enqueueNativeSub(async () => {
      if (expectedGen !== this.gen) return;
      try {
        await bridge.unsubscribeSessionEvents();
      } catch {
        /* Ignore teardown unsubscribe errors */
      }
    });
  }

  reconfigure(next: Partial<SinkConfig>): void {
    const prevApiBase = this.config.apiBase;
    const prevSessionId = this.config.sessionId;

    const parsedApi = next.apiBase !== undefined
      ? parseApiBase(next.apiBase)
      : (this.config.apiError ? { apiBase: '', apiError: this.config.apiError } : { apiBase: this.config.apiBase });

    const nextSessionId = next.sessionId !== undefined
      ? (next.sessionId.trim() || 'default')
      : this.config.sessionId;

    const nextConfig: SinkConfig = {
      apiBase: parsedApi.apiBase,
      sessionId: nextSessionId,
      ...(parsedApi.apiError ? { apiError: parsedApi.apiError } : {}),
    };

    const targetChanged = nextConfig.apiBase !== prevApiBase || nextConfig.sessionId !== prevSessionId;

    this.teardownLocal();
    this.config = nextConfig;
    if (targetChanged) {
      this.store.resetSession(nextConfig.sessionId);
    }
    this.attempt = 0;
    void this.connect(this.gen);
  }

  start(): void {
    this.teardownLocal();
    this.attempt = 0;
    void this.connect(this.gen);
  }

  stop(): void {
    this.teardownLocal();
    this.enqueueNativeUnsubscribe(this.gen);
  }

  mediaUrl(mediaId: string): string {
    this.assertNotViewer('access media');
    if (this.config.apiError) throw new Error(this.config.apiError);
    return this.url(`/media/${encodeURIComponent(mediaId)}`);
  }

  exportUrl(format: 'md' | 'json' = 'md'): string {
    this.assertNotViewer('export session');
    if (this.config.apiError) throw new Error(this.config.apiError);
    return this.url(`/export?format=${encodeURIComponent(format)}`);
  }

  async fetchExportText(format: 'md' | 'json' = 'md'): Promise<string> {
    this.assertNotViewer('export session');
    const res = await this.requestRaw('GET', this.sessionApiPath(`/export?format=${encodeURIComponent(format)}`));
    if (!res.ok) throw this.toRequestError(res, 'export session');
    return res.text;
  }

  async getSnapshot(sessionId?: string, signal?: AbortSignal, override?: RequestTargetOverride): Promise<SessionSnapshot> {
    const id = (sessionId ?? this.config.sessionId).trim();
    if (!id) throw new Error('Session ID is required.');
    const res = await this.requestRaw('GET', this.sessionApiPath('/snapshot', id), { signal, override });
    if (!res.ok) throw this.toRequestError(res, 'read session snapshot');
    if (!isObj(res.body)) throw new Error('Invalid session snapshot response.');
    return res.body as unknown as SessionSnapshot;
  }

  async readAsrMode(signal: AbortSignal): Promise<string | undefined> {
    const res = await this.requestRaw('GET', this.sessionApiPath('/snapshot'), { signal });
    if (!res.ok || !isObj(res.body)) return undefined;
    const mode = res.body['asr_mode'];
    return typeof mode === 'string' ? mode : undefined;
  }

  async checkHealth(signal?: AbortSignal, override?: RequestTargetOverride): Promise<HealthResponse> {
    const res = await this.requestRaw('GET', '/api/health', { signal, override });
    if (!res.ok) throw this.toRequestError(res, 'check server health');
    return res.body as HealthResponse;
  }

  async checkCapabilities(signal?: AbortSignal, override?: RequestTargetOverride): Promise<ServerCapabilitiesInfo> {
    const res = await this.requestRaw('GET', '/api/capabilities', { signal, override });
    if (!res.ok) throw this.toRequestError(res, 'check server capabilities');
    if (!isObj(res.body)) throw new Error('Invalid server capabilities response.');
    return {
      pairing: res.body['pairing'] === true,
      diagnostics: res.body['diagnostics'] === true,
    };
  }

  async listSessions(signal?: AbortSignal, override?: RequestTargetOverride): Promise<string[]> {
    this.assertNotViewer('list sessions');
    const res = await this.requestRaw('GET', '/api/sessions', { signal, override });
    if (!res.ok) throw this.toRequestError(res, 'list sessions');
    const data = isObj(res.body) ? res.body : {};
    return Array.isArray(data['sessions']) ? data['sessions'].filter((s): s is string => typeof s === 'string') : [];
  }

  async createSession(sessionId: string, options?: CreateSessionOptions): Promise<CreateSessionResult> {
    this.assertNotViewer('create session');
    const trimmed = typeof sessionId === 'string' ? sessionId.trim() : '';
    if (!trimmed) throw new Error('Session ID is required.');
    const body = {
      session_id: trimmed,
      diagnostics: Boolean(options?.diagnostics),
    };
    const res = await this.requestRaw('POST', '/api/sessions', { body, override: options });
    if (!res.ok) throw this.toRequestError(res, 'create session');
    return res.body as CreateSessionResult;
  }

  async finishSession(sessionId?: string, override?: RequestTargetOverride): Promise<SessionSnapshot> {
    this.assertNotViewer('finish session');
    const id = (sessionId ?? this.config.sessionId).trim();
    if (!id) throw new Error('Session ID is required.');
    const res = await this.requestRaw('POST', this.sessionApiPath('/finish', id), { override });
    if (!res.ok) throw this.toRequestError(res, 'finish session');
    if (!isObj(res.body)) throw new Error('Invalid finish session response.');
    const snap = res.body as unknown as SessionSnapshot;
    if (!override?.apiBase && id === this.config.sessionId) {
      this.store.applySnapshot(snap);
    }
    return snap;
  }

  async deleteSession(sessionId?: string, override?: RequestTargetOverride): Promise<{ ok: boolean; session_id: string }> {
    this.assertNotViewer('delete session');
    const id = (sessionId ?? this.config.sessionId).trim();
    if (!id) throw new Error('Session ID is required.');
    const res = await this.requestRaw('DELETE', `/api/sessions/${encodeURIComponent(id)}`, { override });
    if (!res.ok) throw this.toRequestError(res, 'delete session');
    return res.body as { ok: boolean; session_id: string };
  }

  async releaseDesktopSession(): Promise<DesktopConfig> {
    const { sessionId, apiBase } = this.config;
    const idleId = DEFAULT_DESKTOP_CONFIG.session_id;
    if (!this.bridge?.isDesktopHost || sessionId === idleId
      || this.store.sessionId !== sessionId || this.store.sessionStatus !== 'finished') {
      throw new Error('Only a finished desktop call can be released.');
    }
    const saved = await this.bridge.loadConfig();
    if (saved.session_id !== sessionId || parseApiBase(saved.server_url).apiBase !== apiBase) {
      throw new Error('Desktop session changed. Reload before releasing.');
    }
    try {
      await this.deleteSession(sessionId, { apiBase });
    } catch (err) {
      // Retrying after a lost response or a failed preferences write.
      if ((err as ClientRequestError | undefined)?.status !== 404) throw err;
    }
    const idle = await this.bridge.saveConfig({ ...saved, session_id: idleId });
    this.reconfigure({ apiBase: idle.server_url, sessionId: idle.session_id });
    return idle;
  }

  async fetchQuality(signal?: AbortSignal, override?: RequestTargetOverride): Promise<QualitySnapshot> {
    this.assertNotViewer('read session quality');
    const res = await this.requestRaw('GET', this.sessionApiPath('/quality'), { signal, override });
    if (!res.ok) throw this.toRequestError(res, 'read session quality');
    return normalizeQualitySnapshot(res.body);
  }

  async createSessionInvite(sessionId?: string, override?: RequestTargetOverride): Promise<SessionInviteResult> {
    this.assertNotViewer('create viewer invite');
    const id = (sessionId ?? this.config.sessionId).trim();
    if (!id) throw new Error('Session ID is required.');
    const res = await this.requestRaw('POST', this.sessionApiPath('/invites', id), { override });
    if (!res.ok) throw this.toRequestError(res, 'create viewer invite');
    const obj = isObj(res.body) ? res.body : {};
    const code = typeof obj['code'] === 'string' ? obj['code'].trim() : '';
    if (!code) throw new Error('Server returned an empty invite code.');
    const expiresIn = typeof obj['expires_in'] === 'number' && Number.isFinite(obj['expires_in'])
      ? obj['expires_in']
      : 120;
    return { code, expires_in: expiresIn };
  }

  async pairBrowser(code: string, override?: RequestTargetOverride): Promise<BrowserPairResult> {
    const trimmed = code.trim();
    if (!trimmed) throw new Error('Pairing code is required.');
    const res = await this.requestRaw('POST', '/api/pair', {
      body: { code: trimmed },
      override,
    });
    if (!res.ok) throw this.toRequestError(res, 'pair browser');
    const obj = isObj(res.body) ? res.body : {};
    return {
      role: typeof obj['role'] === 'string' ? obj['role'] : 'viewer',
      session_id: typeof obj['session_id'] === 'string' ? obj['session_id'] : null,
      device_id: typeof obj['device_id'] === 'string' ? obj['device_id'] : null,
    };
  }

  private async postJson(path: string, body: unknown, action: string): Promise<void> {
    const res = await this.requestRaw('POST', this.sessionApiPath(path), { body });
    if (!res.ok) throw this.toRequestError(res, action);
  }

  // Mutations return void intentionally: ordered WS/SSE delivers state updates so lastSeq never skips ahead.
  async updateSpeaker(speakerId: string, payload: SpeakerUpdateRequest): Promise<void> {
    this.assertCanEditSpeakers('update speaker');
    await this.postJson(`/speakers/${encodeURIComponent(speakerId)}`, payload, 'update speaker');
  }

  async reassignSegmentSpeaker(segId: string, speakerId: string): Promise<void> {
    this.assertCanEditSpeakers('reassign segment speaker');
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

  async flagSegmentAnomaly(segId?: string, note?: string): Promise<QualityMarker> {
    this.assertNotViewer('mark anomaly');
    if (this.config.apiError) throw new Error(this.config.apiError);
    if (segId !== undefined && !segId.trim()) {
      throw new Error('Segment ID is required.');
    }
    if (!this.store.capabilities.flagAnomaly) {
      throw new Error('Diagnostics anomaly flagging is not enabled for this session.');
    }
    const body: { seg_id?: string; note?: string } = {};
    if (segId !== undefined) body.seg_id = segId.trim();
    const trimmedNote = note?.trim();
    if (trimmedNote) body.note = trimmedNote;

    const res = await this.requestRaw('POST', this.sessionApiPath('/markers'), { body });
    if (!res.ok) {
      const detail = extractBodyReason(res.body, res.text);
      let msg: string;
      if (res.status === 409) {
        msg = `Cannot mark issue: diagnostics is off, session ended, or no recent audio is available (${detail ?? 'HTTP 409'}).`;
      } else if (res.status === 410) {
        msg = `Audio expired from diagnostic buffer — mark issues within 15 seconds (${detail ?? 'HTTP 410'}).`;
      } else if (res.status === 429) {
        msg = `Diagnostic marker limit reached for this session (${detail ?? 'HTTP 429'}).`;
      } else if (res.status === 404) {
        msg = `Segment not found or not finalized yet (${detail ?? 'HTTP 404'}).`;
      } else {
        throw this.toRequestError(res, 'mark issue');
      }
      const err = new Error(msg) as ClientRequestError;
      err.status = res.status;
      throw err;
    }

    return normalizeQualityMarker(res.body) ?? {
      marker_id: `marker_${Date.now()}`,
      reason: 'manual',
      status: 'pending',
      seg_id: body.seg_id ?? null,
      error: null,
    };
  }

  async sendUserInput(text: string, opts?: Omit<UserInputRequest, 'text'>): Promise<void> {
    this.assertCanSendInput('send input');
    const trimmed = text.trim();
    if (!trimmed) throw new Error('Input text is required.');
    const body: UserInputRequest = { text: trimmed, modality: opts?.modality ?? 'text' };
    if (opts?.target) body.target = opts.target;
    if (opts?.reply_to) body.reply_to = opts.reply_to;
    await this.postJson('/inputs', body, 'send input');
  }

  async stopMedia(opts?: MediaStopRequest): Promise<void> {
    this.assertNotReadOnly('stop media');
    const body: { channel?: string; media_id?: string } = {};
    if (opts?.channel) body.channel = opts.channel;
    if (opts?.media_id) body.media_id = opts.media_id;
    await this.postJson('/media/stop', body, 'stop media');
  }

  private async connect(gen: number): Promise<void> {
    if (gen !== this.gen) return;
    if (this.config.apiError) {
      this.enqueueNativeUnsubscribe(gen);
      return this.store.setTransport('error', this.config.apiError);
    }

    if (this.isDesktop && this.bridge) {
      await this.connectDesktop(gen);
      return;
    }

    this.store.setTransport(
      this.attempt === 0 ? 'connecting' : 'reconnecting',
      this.attempt === 0 ? 'Connecting…' : `Reconnecting (attempt ${this.attempt})…`,
    );
    this.abort = new AbortController();
    try {
      const res = await this.requestRaw('GET', this.sessionApiPath('/snapshot'), { signal: this.abort.signal });
      if (gen !== this.gen) return;
      if (res.status === 401) return this.store.setTransport('auth_required', AUTH_REQUIRED_DETAIL);
      if (res.status === 403) return this.store.setTransport('forbidden', FORBIDDEN_DETAIL);
      if (res.status === 404) return this.store.setTransport('not_found', `Session "${this.config.sessionId}" not found (HTTP 404).`);
      if (!res.ok) throw new Error(`Snapshot HTTP ${res.status}`);
      if (!isObj(res.body)) throw new Error('Invalid snapshot response');
      const snap = res.body as unknown as SessionSnapshot;
      if (gen === this.gen) {
        this.store.applySnapshot(snap);
        if (snap.status === 'finished') {
          this.attempt = 0;
          this.store.setTransport('ws', 'Session finished');
          return;
        }
      }
    } catch (err) {
      if (gen === this.gen) this.retry(err instanceof Error ? err.message : 'Unable to reach server');
      return;
    }
    if (gen === this.gen) this.openWs(gen);
  }

  private async connectDesktop(gen: number): Promise<void> {
    const bridge = this.bridge;
    if (!bridge || gen !== this.gen) return;
    const serverUrl = this.config.apiBase;
    const sessionId = this.config.sessionId;
    if (!serverUrl) {
      this.enqueueNativeUnsubscribe(gen);
      this.store.setTransport('connecting', 'Waiting for desktop server configuration…');
      return;
    }
    this.store.setTransport('connecting', 'Connecting…');

    await this.enqueueNativeSub(async () => {
      if (gen !== this.gen) return;
      try {
        const unlisten = await bridge.subscribeNativeSession({
          onSnapshot: (snap) => {
            if (gen !== this.gen) return;
            this.store.applySnapshot(snap);
          },
          onEvent: (ev) => {
            if (gen !== this.gen) return;
            this.store.applyEvent(ev);
          },
          onTransport: (t) => {
            if (gen !== this.gen) return;
            const detail = t.detail
              || (t.kind === 'auth_required'
                ? AUTH_REQUIRED_DETAIL
                : t.kind === 'forbidden'
                  ? FORBIDDEN_DETAIL
                  : '');
            this.store.setTransport(t.kind, detail);
          },
        });
        if (gen !== this.gen) {
          unlisten();
          return;
        }
        this.nativeUnlisten = unlisten;
        this.nativeSubscribed = true;
        await bridge.subscribeSessionEvents({ serverUrl, sessionId });
      } catch (err) {
        if (gen === this.gen) {
          this.nativeUnlisten?.();
          this.nativeUnlisten = undefined;
          this.nativeSubscribed = false;
          this.store.setTransport('error', err instanceof Error ? err.message : 'Unable to subscribe to session events.');
        }
      }
    });
  }

  private onFrame(gen: number, raw: unknown): void {
    if (gen !== this.gen || typeof raw !== 'string' || !raw.trim()) return;
    try {
      const ev = JSON.parse(raw) as Partial<SidearEvent>;
      if (typeof ev?.type === 'string') this.store.applyEvent(ev as SidearEvent);
    } catch { /* Ignore keepalive frames */ }
  }

  private async handleStreamEnded(gen: number, reason: string, streamKind: 'ws' | 'sse'): Promise<void> {
    if (gen !== this.gen) return;
    this.ws?.close();
    this.sse?.close();
    this.ws = this.sse = undefined;
    this.abort?.abort();
    const ac = new AbortController();
    this.abort = ac;

    try {
      const res = await this.requestRaw('GET', this.sessionApiPath('/snapshot'), { signal: ac.signal });
      if (gen !== this.gen) return;
      if (res.status === 401) {
        this.store.setTransport('auth_required', AUTH_REQUIRED_DETAIL);
        return;
      }
      if (res.status === 403) {
        this.store.setTransport('forbidden', FORBIDDEN_DETAIL);
        return;
      }
      if (res.status === 404) {
        this.store.setTransport('not_found', `Session "${this.config.sessionId}" not found (HTTP 404).`);
        return;
      }
      if (res.ok && isObj(res.body)) {
        const snap = res.body as unknown as SessionSnapshot;
        this.store.applySnapshot(snap);
        if (snap.status === 'finished') {
          this.attempt = 0;
          this.store.setTransport(streamKind, 'Session finished');
          return;
        }
      }
    } catch {
      if (gen !== this.gen) return;
      /* Fall through to reconnect backoff */
    }
    if (gen === this.gen) this.retry(reason);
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
      if (ev.code === 4401) this.store.setTransport('auth_required', AUTH_REQUIRED_DETAIL);
      else if (ev.code === 4403) this.store.setTransport('forbidden', FORBIDDEN_DETAIL);
      else if (ev.code === 4404) this.store.setTransport('not_found', `Session "${this.config.sessionId}" not found (WS 4404).`);
      else if (ev.code === 1000 || opened) void this.handleStreamEnded(gen, 'WebSocket closed', 'ws');
      else this.openSse(gen);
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
    src.onerror = () => {
      if (gen !== this.gen) return;
      src.close();
      this.sse = undefined;
      void this.handleStreamEnded(gen, 'Event stream interrupted', 'sse');
    };
  }

  private retry(reason: string): void {
    this.teardownLocal();
    const gen = this.gen;
    this.attempt += 1;
    const delay = Math.round(Math.min(10_000, 800 * Math.pow(1.8, Math.min(this.attempt - 1, 5))) + Math.random() * 350);
    this.store.setTransport(this.attempt >= 4 ? 'error' : 'reconnecting', `${reason} — retrying in ${(delay / 1000).toFixed(1)}s`);
    this.timer = setTimeout(() => {
      if (gen !== this.gen) return;
      this.teardownLocal();
      void this.connect(this.gen);
    }, delay);
  }
}
