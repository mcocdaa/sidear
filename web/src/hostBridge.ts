export type AudioDeviceKind = 'loopback' | 'mic';

export interface AudioDevice {
  id: string;
  name: string;
  kind: AudioDeviceKind;
  is_default: boolean;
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
  auth_token?: string | null;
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

export interface ServerCheckResult {
  ok: boolean;
  version?: string | null;
  sessions: string[];
  error?: string | null;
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
  checkServer(serverUrl: string, authToken?: string | null): Promise<ServerCheckResult>;
  startCapture(config: DesktopConfig): Promise<TelemetrySnapshot>;
  stopCapture(): Promise<TelemetrySnapshot>;
  getCaptureStatus(): Promise<TelemetrySnapshot>;
  subscribeTelemetry(listener: (snapshot: TelemetrySnapshot) => void): () => void;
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
  auth_token: null,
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
      checkServer: async () => ({ ok: false, version: null, sessions: [], error: DESKTOP_ONLY_ERROR }),
      startCapture: async () => { throw new Error(DESKTOP_ONLY_ERROR); },
      stopCapture: async () => createIdleTelemetry(),
      getCaptureStatus: async () => createIdleTelemetry(),
      subscribeTelemetry: () => () => undefined,
    };
  }

  return {
    isDesktopHost: true,
    getHostInfo: () => invoke<HostInfo>('get_host_info'),
    listAudioDevices: () => invoke<AudioDevice[]>('list_audio_devices'),
    loadConfig: () => invoke<DesktopConfig>('load_client_config'),
    saveConfig: (config: DesktopConfig) => invoke<DesktopConfig>('save_client_config', { config }),
    checkServer: (serverUrl: string, authToken?: string | null) => invoke<ServerCheckResult>('check_server', {
      serverUrl,
      authToken: authToken?.trim() || null,
    }),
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
  };
}
