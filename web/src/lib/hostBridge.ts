import type { SessionSnapshot, SidearEvent, TransportKind, TransportState } from '../state/store.ts';

export type AudioDeviceKind = 'loopback' | 'mic';

export interface AudioDevice {
  id: string;
  name: string;
  kind: AudioDeviceKind;
  is_default: boolean;
}

export function captureWarnings(config: DesktopConfig, devices: AudioDevice[], mode: string): string[] {
  const warnings = [];
  if (!mode || mode === 'none') warnings.push('No running ASR detected.');
  if (!config.sys && !config.mic) warnings.push('Select an audio source.');
  const visible = (kind: AudioDeviceKind, id?: string | null) =>
    devices.some((device) => device.kind === kind && (!id || id === device.id));
  if (config.sys && !visible('loopback', config.sys_device)) warnings.push('Check system audio device.');
  if (config.mic && !visible('mic', config.mic_device)) warnings.push('Check microphone.');
  if (config.sys && config.mic && !config.aec) warnings.push('Echo cancellation is off.');
  return warnings;
}

export type TrackState = 'idle' | 'healthy' | 'reopening' | 'failed';

export interface TrackTelemetry {
  enabled: boolean;
  state: TrackState;
  rms: number;
  peak: number;
  active: boolean;
  error?: string | null;
}

export interface TelemetrySnapshot {
  running: boolean;
  server_url: string;
  session_id: string;
  aec_active: boolean;
  sys: TrackTelemetry;
  mic: TrackTelemetry;
  error?: string | null;
}

export interface DesktopConfig {
  server_url: string;
  session_id: string;
  has_auth_token?: boolean;
  paired_server_url?: string | null;
  sys: boolean;
  mic: boolean;
  sys_device?: string | null;
  mic_device?: string | null;
  aec: boolean;
  play: boolean;
  ptt: boolean;
  ptt_key: string;
  duck?: number | null;
}

export type DesktopPairingState =
  | { status: 'unpaired' }
  | { status: 'paired_match'; pairedServerUrl: string }
  | { status: 'paired_mismatch'; pairedServerUrl: string; targetOrigin: string }
  | { status: 'paired_unbound'; pairedServerUrl: string | null };

export interface ServerCheckResult {
  ok: boolean;
  version?: string | null;
  sessions: string[];
  pairing?: boolean;
  diagnostics?: boolean;
  error?: string | null;
}

export interface ServerHttpResponse {
  status: number;
  ok: boolean;
  body?: unknown;
  text: string;
}

export interface ServerRequestParams {
  serverUrl: string;
  method: string;
  path: string;
  body?: unknown;
}

export interface SubscribeSessionEventsParams {
  serverUrl: string;
  sessionId: string;
}

export interface PairDesktopParams {
  serverUrl: string;
  code: string;
}

export interface DesktopPairResult {
  role: string;
  session_id?: string | null;
  device_id?: string | null;
  paired: boolean;
}

export interface NativeSessionHandlers {
  onSnapshot: (snap: SessionSnapshot) => void;
  onEvent: (ev: SidearEvent) => void;
  onTransport: (t: TransportState) => void;
}

export interface HostInfo {
  platform: string;
  version: string;
  supports_capture: boolean;
}

export type TauriUnlisten = () => void;

export interface TauriEvent<T = unknown> {
  event?: string;
  payload: T;
}

export interface TauriGlobal {
  core?: {
    invoke?: <T = unknown>(cmd: string, args?: Record<string, unknown>) => Promise<T>;
  };
  event?: {
    listen?: <T = unknown>(
      event: string,
      handler: (event: TauriEvent<T>) => void,
    ) => Promise<TauriUnlisten> | TauriUnlisten;
  };
}

export interface HostBridge {
  readonly isDesktopHost: boolean;
  getHostInfo(): Promise<HostInfo>;
  listAudioDevices(): Promise<AudioDevice[]>;
  loadConfig(): Promise<DesktopConfig>;
  saveConfig(config: DesktopConfig): Promise<DesktopConfig>;
  checkServer(serverUrl: string): Promise<ServerCheckResult>;
  startCapture(config: DesktopConfig): Promise<TelemetrySnapshot>;
  stopCapture(): Promise<TelemetrySnapshot>;
  getCaptureStatus(): Promise<TelemetrySnapshot>;
  subscribeTelemetry(listener: (snapshot: TelemetrySnapshot) => void): () => void;
  serverRequest(req: ServerRequestParams): Promise<ServerHttpResponse>;
  subscribeSessionEvents(req: SubscribeSessionEventsParams): Promise<void>;
  unsubscribeSessionEvents(): Promise<void>;
  pairDesktop(req: PairDesktopParams): Promise<DesktopPairResult>;
  clearDesktopAuth(): Promise<void>;
  subscribeNativeSession(handlers: NativeSessionHandlers): Promise<() => void>;
}

export interface LocalCaptureAlert {
  id: string;
  kind: 'error' | 'warning';
  title: string;
  detail: string;
  source: string;
}

export const DEFAULT_DESKTOP_CONFIG: DesktopConfig = {
  server_url: 'http://127.0.0.1:8765',
  session_id: 'default',
  has_auth_token: false,
  paired_server_url: null,
  sys: true,
  mic: true,
  sys_device: null,
  mic_device: null,
  aec: true,
  play: false,
  ptt: false,
  ptt_key: 'F9',
  duck: null,
};

export function serverOriginKey(rawUrl: string | null | undefined): string | null {
  if (typeof rawUrl !== 'string') return null;
  const trimmed = rawUrl.trim();
  if (!trimmed || !/^https?:\/\//i.test(trimmed)) return null;
  try {
    const parsed = new URL(trimmed);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return null;
    return parsed.origin;
  } catch {
    return null;
  }
}

export function describeDesktopPairingState(
  serverUrl: string,
  hasAuthToken?: boolean,
  pairedServerUrl?: string | null,
): DesktopPairingState {
  if (!hasAuthToken) return { status: 'unpaired' };
  const trimmedPaired = pairedServerUrl?.trim() || null;
  const pairedOrigin = serverOriginKey(trimmedPaired);
  const targetOrigin = serverOriginKey(serverUrl);
  if (pairedOrigin && targetOrigin) {
    if (pairedOrigin === targetOrigin) {
      return { status: 'paired_match', pairedServerUrl: trimmedPaired! };
    }
    return { status: 'paired_mismatch', pairedServerUrl: trimmedPaired!, targetOrigin };
  }
  return { status: 'paired_unbound', pairedServerUrl: trimmedPaired };
}

const BROWSER_HOST_INFO: HostInfo = {
  platform: 'web',
  version: '0.0.0',
  supports_capture: false,
};

const DESKTOP_ONLY_ERROR = 'Desktop capture host is unavailable in browser mode.';

export function createIdleTelemetry(serverUrl = '', sessionId = 'default'): TelemetrySnapshot {
  return {
    running: false,
    server_url: serverUrl,
    session_id: sessionId,
    aec_active: false,
    sys: { enabled: false, state: 'idle', rms: 0, peak: 0, active: false, error: null },
    mic: { enabled: false, state: 'idle', rms: 0, peak: 0, active: false, error: null },
    error: null,
  };
}

export function clampUnit(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) return 0;
  return Math.min(1, Math.max(0, value));
}

export function perceptualMeterLevel(rms: unknown): number {
  const linear = clampUnit(rms);
  if (linear <= 0) return 0;
  // Square-root curve keeps quiet conversational RMS (-36..-18 dBFS) visually legible on a 0..1 meter.
  return Math.min(1, Math.sqrt(linear));
}

export function extractLocalCaptureAlerts(telemetry: TelemetrySnapshot | null | undefined): LocalCaptureAlert[] {
  if (!telemetry) return [];
  const alerts: LocalCaptureAlert[] = [];
  const topErr = telemetry.error?.trim();
  if (topErr) {
    alerts.push({
      id: 'local-capture-error',
      kind: 'error',
      title: 'Capture fault',
      detail: topErr,
      source: 'desktop-host',
    });
  }
  if (telemetry.sys.state === 'failed') {
    alerts.push({
      id: 'local-capture-sys',
      kind: 'error',
      title: 'System audio capture failed',
      detail: telemetry.sys.error?.trim() || 'Loopback capture stopped unexpectedly.',
      source: 'desktop-host',
    });
  } else if (telemetry.sys.state === 'reopening') {
    alerts.push({
      id: 'local-capture-sys-reopening',
      kind: 'warning',
      title: 'Reconnecting system audio',
      detail: telemetry.sys.error?.trim() || 'Recovering system loopback device...',
      source: 'desktop-host',
    });
  }
  if (telemetry.mic.state === 'failed') {
    alerts.push({
      id: 'local-capture-mic',
      kind: 'error',
      title: 'Microphone capture failed',
      detail: telemetry.mic.error?.trim() || 'Microphone capture stopped unexpectedly.',
      source: 'desktop-host',
    });
  } else if (telemetry.mic.state === 'reopening') {
    alerts.push({
      id: 'local-capture-mic-reopening',
      kind: 'warning',
      title: 'Reconnecting microphone',
      detail: telemetry.mic.error?.trim() || 'Recovering microphone device...',
      source: 'desktop-host',
    });
  }
  return alerts;
}

function resolveTauriGlobal(tauriObj?: TauriGlobal | null): TauriGlobal | null {
  if (tauriObj !== undefined) return tauriObj;
  return (globalThis as { __TAURI__?: TauriGlobal }).__TAURI__ ?? null;
}

export function isTauriRuntime(tauriObj?: TauriGlobal | null): boolean {
  const target = resolveTauriGlobal(tauriObj);
  return Boolean(target?.core?.invoke) && typeof target?.core?.invoke === 'function';
}

const VALID_TRANSPORT_KINDS = new Set<TransportKind>([
  'connecting',
  'ws',
  'sse',
  'reconnecting',
  'error',
  'not_found',
  'auth_required',
  'forbidden',
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function unwrapSnapshotPayload(payload: unknown): SessionSnapshot | null {
  if (!isRecord(payload)) return null;
  if ('snapshot' in payload && isRecord(payload['snapshot']) && !('segments' in payload)) {
    return payload['snapshot'] as unknown as SessionSnapshot;
  }
  return payload as unknown as SessionSnapshot;
}

function unwrapEventPayload(payload: unknown): SidearEvent | null {
  if (!isRecord(payload)) return null;
  if ('event' in payload && isRecord(payload['event']) && typeof payload['type'] !== 'string') {
    const inner = payload['event'];
    return typeof inner['type'] === 'string' ? (inner as unknown as SidearEvent) : null;
  }
  return typeof payload['type'] === 'string' ? (payload as unknown as SidearEvent) : null;
}

function unwrapTransportPayload(payload: unknown): TransportState | null {
  if (!isRecord(payload)) return null;
  const rawKind = typeof payload['kind'] === 'string'
    ? payload['kind']
    : typeof payload['status'] === 'string'
      ? payload['status']
      : '';
  const kind: TransportKind = VALID_TRANSPORT_KINDS.has(rawKind as TransportKind)
    ? (rawKind as TransportKind)
    : 'error';
  const detail = typeof payload['detail'] === 'string' ? payload['detail'] : '';
  return { kind, detail };
}

export function createHostBridge(tauriObj?: TauriGlobal | null): HostBridge {
  const tauri = resolveTauriGlobal(tauriObj);
  const invoke = tauri?.core?.invoke;
  if (typeof invoke !== 'function') {
    return {
      isDesktopHost: false,
      getHostInfo: async () => ({ ...BROWSER_HOST_INFO }),
      listAudioDevices: async () => [],
      loadConfig: async () => ({ ...DEFAULT_DESKTOP_CONFIG }),
      saveConfig: async () => { throw new Error(DESKTOP_ONLY_ERROR); },
      checkServer: async () => ({ ok: false, version: null, sessions: [], pairing: false, diagnostics: false, error: DESKTOP_ONLY_ERROR }),
      startCapture: async () => { throw new Error(DESKTOP_ONLY_ERROR); },
      stopCapture: async () => createIdleTelemetry(),
      getCaptureStatus: async () => createIdleTelemetry(),
      subscribeTelemetry: () => () => undefined,
      serverRequest: async () => { throw new Error(DESKTOP_ONLY_ERROR); },
      subscribeSessionEvents: async () => { throw new Error(DESKTOP_ONLY_ERROR); },
      unsubscribeSessionEvents: async () => undefined,
      pairDesktop: async () => { throw new Error(DESKTOP_ONLY_ERROR); },
      clearDesktopAuth: async () => undefined,
      subscribeNativeSession: async () => () => undefined,
    };
  }

  return {
    isDesktopHost: true,
    getHostInfo: () => invoke<HostInfo>('get_host_info'),
    listAudioDevices: () => invoke<AudioDevice[]>('list_audio_devices'),
    loadConfig: () => invoke<DesktopConfig>('load_client_config'),
    saveConfig: (config: DesktopConfig) => invoke<DesktopConfig>('save_client_config', { config }),
    checkServer: (serverUrl: string) => invoke<ServerCheckResult>('check_server', { serverUrl }),
    startCapture: (config: DesktopConfig) => invoke<TelemetrySnapshot>('start_capture', { config }),
    stopCapture: () => invoke<TelemetrySnapshot>('stop_capture'),
    getCaptureStatus: () => invoke<TelemetrySnapshot>('get_capture_status'),
    subscribeTelemetry(listener: (snapshot: TelemetrySnapshot) => void): () => void {
      const listen = tauri?.event?.listen;
      if (typeof listen !== 'function') return () => undefined;
      let disposed = false;
      const unlisteners: TauriUnlisten[] = [];

      const register = (eventName: string) => {
        let pending: Promise<TauriUnlisten> | TauriUnlisten;
        try {
          pending = listen<TelemetrySnapshot>(eventName, (ev) => {
            if (!disposed && ev?.payload) listener(ev.payload);
          });
        } catch {
          return;
        }
        void Promise.resolve(pending).then(
          (unlisten) => {
            if (typeof unlisten !== 'function') return;
            if (disposed) {
              try { unlisten(); } catch { /* ignore cleanup errors */ }
            } else {
              unlisteners.push(unlisten);
            }
          },
          () => { /* ignore subscription failures */ },
        );
      };

      register('sidear://telemetry');
      register('sidear://status');

      return () => {
        disposed = true;
        for (const unlisten of unlisteners.splice(0)) {
          try { unlisten(); } catch { /* ignore cleanup errors */ }
        }
      };
    },
    serverRequest: (req: ServerRequestParams) => invoke<ServerHttpResponse>('server_request', {
      serverUrl: req.serverUrl,
      method: req.method,
      path: req.path,
      ...(req.body !== undefined ? { body: req.body } : {}),
    }),
    subscribeSessionEvents: (req: SubscribeSessionEventsParams) => invoke<void>('subscribe_session_events', {
      serverUrl: req.serverUrl,
      sessionId: req.sessionId,
    }),
    unsubscribeSessionEvents: () => invoke<void>('unsubscribe_session_events'),
    pairDesktop: (req: PairDesktopParams) => invoke<DesktopPairResult>('pair_desktop', {
      serverUrl: req.serverUrl,
      code: req.code.trim(),
    }),
    clearDesktopAuth: () => invoke<void>('clear_desktop_auth'),
    async subscribeNativeSession(handlers: NativeSessionHandlers): Promise<() => void> {
      const listen = tauri?.event?.listen;
      if (typeof listen !== 'function') return () => undefined;
      let disposed = false;
      const unlisteners: TauriUnlisten[] = [];

      const cleanup = () => {
        disposed = true;
        for (const unlisten of unlisteners.splice(0)) {
          try { unlisten(); } catch { /* ignore cleanup errors */ }
        }
      };

      try {
        const registered = await Promise.all([
          Promise.resolve(listen<unknown>('sidear://session-snapshot', (ev) => {
            if (disposed) return;
            const snap = unwrapSnapshotPayload(ev?.payload);
            if (snap) handlers.onSnapshot(snap);
          })),
          Promise.resolve(listen<unknown>('sidear://session-event', (ev) => {
            if (disposed) return;
            const parsed = unwrapEventPayload(ev?.payload);
            if (parsed) handlers.onEvent(parsed);
          })),
          Promise.resolve(listen<unknown>('sidear://session-transport', (ev) => {
            if (disposed) return;
            const state = unwrapTransportPayload(ev?.payload);
            if (state) handlers.onTransport(state);
          })),
        ]);
        for (const unlisten of registered) {
          if (typeof unlisten === 'function') {
            if (disposed) {
              try { unlisten(); } catch { /* ignore cleanup errors */ }
            } else {
              unlisteners.push(unlisten);
            }
          }
        }
      } catch (err) {
        cleanup();
        throw err;
      }

      return cleanup;
    },
  };
}
