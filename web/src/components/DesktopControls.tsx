import { useEffect, useId, useRef, useState } from 'preact/hooks';
import { getAudioSourceSpec, SourceLevelGlyph } from './audioSources.tsx';
import {
  parseApiBase,
  prepareSessionForCapture,
  type PrepareSessionError,
  type ServerCapabilitiesInfo,
  type SidearClient,
} from '../lib/client.ts';
import {
  DEFAULT_DESKTOP_CONFIG,
  createIdleTelemetry,
  describeDesktopPairingState,
  perceptualMeterLevel,
  captureWarnings,
  type AudioDevice,
  type DesktopConfig,
  type HostBridge,
  type HostInfo,
  type ServerCheckResult,
  type TelemetrySnapshot,
  type TrackTelemetry,
} from '../lib/hostBridge.ts';
import {
  IconAlert,
  IconCheck,
  IconChevronDown,
  IconClose,
  IconCopy,
  IconDownload,
  IconInfo,
  IconKey,
  IconMinus,
  IconMoon,
  IconPlay,
  IconPlus,
  IconRefresh,
  IconShare,
  IconStop,
  IconSun,
  IconTrash,
  IconVolumeOff,
  IconVolumeOn,
} from './icons.tsx';
import { bindDialogLightDismiss, showToast } from '../lib/overlay.ts';
import type { SidearStore } from '../state/store.ts';

const SHORTCUTS: ReadonlyArray<readonly [string, string]> = [
  ['F', 'Toggle Focus Mode'],
  ['R', 'Toggle AI Assistant'],
  ['+ / -', 'Adjust caption size'],
  ['End', 'Jump to latest caption'],
  ['Esc', 'Exit Focus Mode or close panel'],
];

type BusyAction = 'start' | 'stop' | 'finish' | 'release' | 'save' | 'test' | 'devices' | 'pair' | 'clear_auth' | 'invite';

interface ActiveInvite {
  url: string;
  sessionId: string;
  expiresAt: number;
}

export interface DesktopMenuState {
  running: boolean;
  busy: boolean;
  canStart: boolean;
}

export interface ViewSettingsProps {
  fontIdx: number;
  fontMaxIdx: number;
  scale: number;
  isDark: boolean;
  webAudio: boolean;
  isViewer: boolean;
  healthy: boolean;
  canExport: boolean;
  exportMdUrl: string | null;
  exportFile: string;
  useAuthenticatedExport: boolean;
  onStepFont: (delta: number) => void;
  onSetTheme: (dark: boolean) => void;
  onToggleWebAudio: () => void;
  onAuthenticatedExport: () => void;
  onCopySessionId: () => void;
}

interface DesktopControlsProps {
  bridge: HostBridge;
  client: SidearClient;
  store: SidearStore;
  telemetry: TelemetrySnapshot | null;
  open: boolean;
  startTrigger?: number;
  view: ViewSettingsProps;
  onTelemetry: (snapshot: TelemetrySnapshot) => void;
  onOpenChange: (open: boolean) => void;
  onMenuStateChange?: (state: DesktopMenuState) => void;
}

function normalizeServerUrl(raw: string): { url: string; error?: string } {
  const trimmed = raw.trim();
  if (!trimmed) return { url: '', error: 'Server URL is required (e.g. http://127.0.0.1:8765).' };
  const parsed = parseApiBase(trimmed);
  if (parsed.apiError || !/^https?:\/\//i.test(parsed.apiBase)) {
    return { url: '', error: 'Server URL must be an http:// or https:// address.' };
  }
  return { url: parsed.apiBase };
}

function normalizeConfigForCompare(cfg: DesktopConfig): DesktopConfig {
  return {
    server_url: cfg.server_url.trim().replace(/\/+$/, ''),
    session_id: cfg.session_id.trim() || 'default',
    has_auth_token: Boolean(cfg.has_auth_token),
    paired_server_url: cfg.paired_server_url?.trim() || null,
    sys: Boolean(cfg.sys),
    mic: Boolean(cfg.mic),
    sys_device: cfg.sys_device?.trim() || null,
    mic_device: cfg.mic_device?.trim() || null,
    aec: Boolean(cfg.sys && cfg.mic && cfg.aec),
    play: Boolean(cfg.play),
    ptt: Boolean(cfg.ptt),
    ptt_key: cfg.ptt_key.trim() || 'F9',
    duck: cfg.duck ?? null,
  };
}

function configsEqual(a: DesktopConfig, b: DesktopConfig): boolean {
  const na = normalizeConfigForCompare(a);
  const nb = normalizeConfigForCompare(b);
  return na.server_url === nb.server_url
    && na.sys === nb.sys
    && na.mic === nb.mic
    && na.sys_device === nb.sys_device
    && na.mic_device === nb.mic_device
    && na.aec === nb.aec
    && na.play === nb.play
    && na.ptt === nb.ptt
    && na.ptt_key === nb.ptt_key
    && na.duck === nb.duck;
}

function meterPercent(track: TrackTelemetry): number {
  return Math.round(perceptualMeterLevel(track.rms) * 100);
}

function formatCountdown(remainingSec: number): string {
  const clamped = Math.max(0, Math.ceil(remainingSec));
  const m = Math.floor(clamped / 60);
  const s = clamped % 60;
  return m > 0 ? `${m}m ${String(s).padStart(2, '0')}s` : `${s}s`;
}

function trackFaultLabel(track: TrackTelemetry): string | null {
  if (!track.enabled) return 'Off';
  if (track.state === 'reopening') return 'Reconnecting';
  if (track.state === 'failed') return 'Failed';
  return null;
}

function LiveSourceButton({
  trackKey,
  track,
  running,
  onClick,
}: {
  trackKey: 'sys' | 'mic';
  track: TrackTelemetry;
  running: boolean;
  onClick: () => void;
}) {
  const spec = getAudioSourceSpec(trackKey);
  const level = running && track.enabled ? perceptualMeterLevel(track.rms) : 0;
  const pct = running && track.enabled ? meterPercent(track) : 0;
  const fault = trackFaultLabel(track);
  const tip = fault
    ? `${spec.label} · ${fault}${track.error ? ` — ${track.error}` : ''}`
    : running
      ? `${spec.label} · ${pct}%`
      : `${spec.label} · Ready`;
  const faultClass = track.state === 'failed'
    ? ' is-failed'
    : track.state === 'reopening'
      ? ' is-reopening'
      : '';

  return (
    <button
      type="button"
      class={`source-vol-btn${track.enabled ? '' : ' is-off'}${running && level > 0.02 ? ' is-live' : ''}${faultClass}`}
      style={{
        '--src-color': spec.color,
        '--lvl': level.toFixed(3),
      } as Record<string, string>}
      aria-label={tip}
      data-tip={tip}
      onClick={onClick}
    >
      <span class="source-vol-wash" aria-hidden="true" />
      <SourceLevelGlyph
        track={trackKey}
        level={level}
        enabled={track.enabled}
        state={track.state}
      />
    </button>
  );
}

function DetailedTrackRow({
  trackKey,
  track,
  running,
}: {
  trackKey: 'sys' | 'mic';
  track: TrackTelemetry;
  running: boolean;
}) {
  const spec = getAudioSourceSpec(trackKey);
  const level = running && track.enabled ? perceptualMeterLevel(track.rms) : 0;
  const pct = running && track.enabled ? meterPercent(track) : 0;
  const fault = trackFaultLabel(track);

  return (
    <div class="telemetry-row">
      <div class="telemetry-row-head">
        <span class="telemetry-track-label">
          <SourceLevelGlyph
            track={trackKey}
            level={level}
            enabled={track.enabled}
            state={track.state}
          />
          <strong>{spec.label}</strong>
        </span>
        {fault ? (
          <span class={`telemetry-state telemetry-state-${track.enabled ? track.state : 'idle'}`}>
            {fault}
          </span>
        ) : (
          <span class="tabular telemetry-pct">{pct}%</span>
        )}
      </div>
      <div class="telemetry-meter-line">
        <meter
          class="detail-meter"
          style={{ '--src-color': spec.color } as Record<string, string>}
          min={0}
          max={1}
          low={0.6}
          high={0.85}
          optimum={0.2}
          value={level}
          aria-label={`${spec.label} audio input level`}
        />
      </div>
      {track.error && <p class="form-error telemetry-err">{track.error}</p>}
    </div>
  );
}

export function DesktopControls({
  bridge,
  client,
  store,
  telemetry,
  open,
  startTrigger = 0,
  view,
  onTelemetry,
  onOpenChange,
  onMenuStateChange,
}: DesktopControlsProps) {
  const uid = useId();
  const dialogRef = useRef<HTMLDialogElement>(null);
  const mountedRef = useRef(true);
  const busyRef = useRef(false);
  const pendingNewSessionIdRef = useRef<string | null>(null);
  const saveFeedbackTimerRef = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const copyFeedbackTimerRef = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);

  const [savedConfig, setSavedConfig] = useState<DesktopConfig>(() => ({ ...DEFAULT_DESKTOP_CONFIG }));
  const [draft, setDraft] = useState<DesktopConfig>(() => ({ ...DEFAULT_DESKTOP_CONFIG }));
  const [hostInfo, setHostInfo] = useState<HostInfo | null>(null);
  const [devices, setDevices] = useState<AudioDevice[]>([]);
  const [serverCaps, setServerCaps] = useState<ServerCapabilitiesInfo>({ pairing: false, diagnostics: false });
  const [diagnosticsOptIn, setDiagnosticsOptIn] = useState(false);
  const [pairCode, setPairCode] = useState('');
  const [pairEditing, setPairEditing] = useState(false);
  const [pairStatus, setPairStatus] = useState<string | null>(null);
  const [activeInvite, setActiveInvite] = useState<ActiveInvite | null>(null);
  const [inviteNow, setInviteNow] = useState(() => Date.now());
  const [inviteCopied, setInviteCopied] = useState(false);
  const [pendingFinishSessionId, setPendingFinishSessionId] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<BusyAction | null>(null);
  const [checkResult, setCheckResult] = useState<ServerCheckResult | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [savedFeedback, setSavedFeedback] = useState(false);
  const [checkedMode, setCheckedMode] = useState<string | null>(null);

  const currentTelemetry = telemetry ?? createIdleTelemetry(draft.server_url, draft.session_id);
  const running = bridge.isDesktopHost && currentTelemetry.running;
  const busy = busyAction !== null;
  const aecEligible = draft.sys && draft.mic;
  const captureUnsupported = hostInfo !== null && !hostInfo.supports_capture;
  const isDirty = !configsEqual(draft, savedConfig);
  const canSave = !running && !busy && isDirty;
  const needsFinishRetry = bridge.isDesktopHost && !running && (pendingFinishSessionId !== null || store.sessionStatus === 'finishing');
  const canRelease = bridge.isDesktopHost && !running && store.sessionStatus === 'finished' && !store.isViewer
    && store.sessionId !== DEFAULT_DESKTOP_CONFIG.session_id;
  const canShareInvite = bridge.isDesktopHost
    && serverCaps.pairing
    && !store.isViewer
    && store.transport.kind !== 'auth_required'
    && store.transport.kind !== 'not_found'
    && store.sessionStatus !== 'finished'
    && (running || store.sessionStatus === 'running');
  const hasStoredAuth = Boolean(savedConfig.has_auth_token);
  const pairingState = describeDesktopPairingState(
    draft.server_url,
    savedConfig.has_auth_token,
    savedConfig.paired_server_url,
  );
  const showPairingSection = serverCaps.pairing || store.transport.kind === 'auth_required' || hasStoredAuth;

  const openDialog = () => onOpenChange(true);

  const closeDialog = () => {
    if (busyRef.current) return;
    if (dialogRef.current) {
      dialogRef.current.returnValue = '';
      if (dialogRef.current.open) dialogRef.current.close();
    }
    onOpenChange(false);
  };

  async function resolveCapabilities(serverUrl: string, check: ServerCheckResult) {
    if (check.pairing !== undefined || check.diagnostics !== undefined) {
      if (mountedRef.current) {
        setServerCaps({
          pairing: Boolean(check.pairing),
          diagnostics: Boolean(check.diagnostics),
        });
      }
      return;
    }
    try {
      const caps = await client.checkCapabilities(undefined, { apiBase: serverUrl });
      if (mountedRef.current) setServerCaps(caps);
    } catch {
      if (mountedRef.current) setServerCaps({ pairing: false, diagnostics: false });
    }
  }

  useEffect(() => {
    if (startTrigger > 0 && bridge.isDesktopHost && !running) {
      void handleStartCapture(true);
    }
  }, [startTrigger, bridge]);

  useEffect(() => {
    onMenuStateChange?.({
      running,
      busy,
      canStart: bridge.isDesktopHost && !running && !busy && !captureUnsupported,
    });
  }, [onMenuStateChange, bridge, running, busy, captureUnsupported]);

  useEffect(() => {
    if (!activeInvite) return;
    setInviteNow(Date.now());
    const id = setInterval(() => {
      if (mountedRef.current) setInviteNow(Date.now());
    }, 1000);
    return () => clearInterval(id);
  }, [activeInvite]);

  useEffect(() => {
    if (activeInvite && (activeInvite.sessionId !== store.sessionId || store.sessionStatus === 'finished')) {
      setActiveInvite(null);
    }
  }, [activeInvite, store.sessionId, store.sessionStatus]);

  useEffect(() => {
    mountedRef.current = true;
    if (!bridge.isDesktopHost) return;

    const unsubTelemetry = bridge.subscribeTelemetry((snap) => {
      if (mountedRef.current) onTelemetry(snap);
    });

    void (async () => {
      const [cfgRes, statusRes, infoRes, devRes] = await Promise.allSettled([
        bridge.loadConfig(),
        bridge.getCaptureStatus(),
        bridge.getHostInfo(),
        bridge.listAudioDevices(),
      ]);
      if (!mountedRef.current) return;

      const loadedCfg: DesktopConfig = cfgRes.status === 'fulfilled'
        ? { ...DEFAULT_DESKTOP_CONFIG, ...cfgRes.value }
        : { ...DEFAULT_DESKTOP_CONFIG };
      const loadedStatus = statusRes.status === 'fulfilled' ? statusRes.value : null;

      if (infoRes.status === 'fulfilled') setHostInfo(infoRes.value);
      if (devRes.status === 'fulfilled') setDevices(devRes.value);
      if (loadedStatus) onTelemetry(loadedStatus);

      const activeServer = loadedStatus?.running && loadedStatus.server_url
        ? loadedStatus.server_url
        : loadedCfg.server_url;
      const activeSession = loadedStatus?.running && loadedStatus.session_id
        ? loadedStatus.session_id
        : (loadedCfg.session_id || 'default');

      const mergedCfg: DesktopConfig = {
        ...loadedCfg,
        server_url: activeServer || DEFAULT_DESKTOP_CONFIG.server_url,
        session_id: activeSession || 'default',
      };
      setSavedConfig(mergedCfg);
      setDraft(mergedCfg);
      setDiagnosticsOptIn(false);

      const initialClientCfg = client.getConfig();
      const targetApi = initialClientCfg.apiBase || mergedCfg.server_url;
      const targetSession = initialClientCfg.apiBase ? initialClientCfg.sessionId : mergedCfg.session_id;
      client.reconfigure({
        apiBase: targetApi,
        sessionId: targetSession,
      });

      const norm = normalizeServerUrl(targetApi);
      if (norm.url) {
        void bridge.checkServer(norm.url).then(
          async (res) => {
            if (!mountedRef.current) return;
            setCheckResult(res);
            await resolveCapabilities(norm.url, res);
          },
          () => { /* Non-fatal background check */ },
        );
      }
    })();

    return () => {
      mountedRef.current = false;
      clearTimeout(saveFeedbackTimerRef.current);
      clearTimeout(copyFeedbackTimerRef.current);
      unsubTelemetry();
    };
  }, [bridge, client, onTelemetry]);

  useEffect(() => {
    const dlg = dialogRef.current;
    if (!dlg) return;
    if (open && !dlg.open) {
      dlg.returnValue = '';
      dlg.showModal();
    } else if (!open && dlg.open) {
      dlg.returnValue = '';
      dlg.close();
    }
    if (!open) return;
    return bindDialogLightDismiss(dlg, closeDialog);
  }, [open]);

  async function runBusy<T>(action: BusyAction, fn: () => Promise<T>): Promise<T | undefined> {
    if (busyRef.current) return undefined;
    busyRef.current = true;
    setBusyAction(action);
    setActionError(null);
    try {
      return await fn();
    } catch (err) {
      if (mountedRef.current) {
        setActionError(err instanceof Error ? err.message : 'Operation failed.');
      }
      return undefined;
    } finally {
      busyRef.current = false;
      if (mountedRef.current) setBusyAction(null);
    }
  }

  async function handleTestServer() {
    const norm = normalizeServerUrl(draft.server_url);
    if (norm.error) {
      setCheckResult({ ok: false, version: null, sessions: [], pairing: false, diagnostics: false, error: norm.error });
      return;
    }
    await runBusy('test', async () => {
      setCheckedMode(null);
      const res = await bridge.checkServer(norm.url);
      if (!mountedRef.current) return;
      setCheckResult(res);
      await resolveCapabilities(norm.url, res);
      if (!res.ok) return;
      const list = await bridge.listAudioDevices();
      if (!mountedRef.current) return;
      setDevices(list);
      const sid = res.sessions.includes('default') ? 'default' : draft.session_id;
      if (!res.sessions.includes(sid)) {
        throw new Error('Cannot verify transcription. Check pairing and the active session.');
      }
      const snap = await client.getSnapshot(sid, undefined, { apiBase: norm.url });
      if (!mountedRef.current) return;
      setCheckedMode(snap.status === 'running' ? snap.asr_mode?.trim() || 'none' : 'none');
    });
  }

  async function handleRefreshDevices() {
    await runBusy('devices', async () => {
      const list = await bridge.listAudioDevices();
      if (mountedRef.current) setDevices(list);
    });
  }

  async function handleSaveConfig() {
    const norm = normalizeServerUrl(draft.server_url);
    if (norm.error) {
      setActionError(norm.error);
      return;
    }
    const nextConfig: DesktopConfig = {
      ...normalizeConfigForCompare(draft),
      server_url: norm.url,
      session_id: savedConfig.session_id.trim() || 'default',
    };

    const persisted = await runBusy('save', async () => bridge.saveConfig(nextConfig));
    if (!persisted || !mountedRef.current) return;
    setSavedConfig(persisted);
    setDraft(persisted);
    if (!running) {
      client.reconfigure({
        apiBase: persisted.server_url,
        sessionId: persisted.session_id,
      });
    }
    setSavedFeedback(true);
    clearTimeout(saveFeedbackTimerRef.current);
    saveFeedbackTimerRef.current = setTimeout(() => {
      if (mountedRef.current) setSavedFeedback(false);
    }, 2000);
  }

  async function handlePairDesktop() {
    const norm = normalizeServerUrl(draft.server_url);
    if (norm.error) {
      setActionError(norm.error);
      return;
    }
    const trimmedCode = pairCode.trim();
    if (!trimmedCode) {
      setActionError('Enter a one-time pairing code from the server.');
      return;
    }
    setPairStatus(null);
    await runBusy('pair', async () => {
      const res = await bridge.pairDesktop({ serverUrl: norm.url, code: trimmedCode });
      if (!mountedRef.current) return;
      if (!res.paired) {
        throw new Error('Desktop pairing did not complete.');
      }
      setPairCode('');
      setPairEditing(false);
      const reloaded = await bridge.loadConfig().catch(() => ({
        ...savedConfig,
        has_auth_token: true,
        paired_server_url: norm.url,
      }));
      if (!mountedRef.current) return;
      const nextSaved: DesktopConfig = {
        ...DEFAULT_DESKTOP_CONFIG,
        ...reloaded,
        has_auth_token: reloaded.has_auth_token ?? true,
        paired_server_url: reloaded.paired_server_url ?? norm.url,
      };
      const nextDraft: DesktopConfig = {
        ...draft,
        server_url: norm.url,
        has_auth_token: nextSaved.has_auth_token,
        paired_server_url: nextSaved.paired_server_url,
      };
      setSavedConfig(nextSaved);
      setDraft(nextDraft);
      setPairStatus(`Paired (${res.role}${res.device_id ? ` · ${res.device_id}` : ''}).`);

      const check = await bridge.checkServer(norm.url);
      if (!mountedRef.current) return;
      setCheckResult(check);
      await resolveCapabilities(norm.url, check);

      client.reconfigure({
        apiBase: norm.url,
        sessionId: res.session_id || nextSaved.session_id,
      });
    });
  }

  async function handleClearAuth() {
    setPairStatus(null);
    await runBusy('clear_auth', async () => {
      await bridge.clearDesktopAuth();
      if (!mountedRef.current) return;
      const cleared: DesktopConfig = { ...draft, has_auth_token: false, paired_server_url: null };
      setSavedConfig((prev) => ({ ...prev, has_auth_token: false, paired_server_url: null }));
      setDraft(cleared);
      setPairStatus('Stored desktop credential cleared.');
      const norm = normalizeServerUrl(cleared.server_url);
      if (norm.url) {
        const check = await bridge.checkServer(norm.url).catch(() => null);
        if (mountedRef.current && check) {
          setCheckResult(check);
          await resolveCapabilities(norm.url, check);
        }
        client.reconfigure({ apiBase: norm.url, sessionId: cleared.session_id });
      }
    });
  }

  async function handleGenerateInvite(openPanel = false) {
    if (openPanel && !open) openDialog();
    const activeSid = (running ? currentTelemetry.session_id : store.sessionId) || client.getConfig().sessionId;
    const base = (client.getConfig().apiBase || draft.server_url).trim().replace(/\/+$/, '');
    if (!base) {
      setActionError('Server URL is required before sharing a mobile link.');
      return;
    }
    await runBusy('invite', async () => {
      const res = await client.createSessionInvite(activeSid);
      if (!mountedRef.current) return;
      setInviteCopied(false);
      setActiveInvite({
        url: `${base}/#pair=${encodeURIComponent(res.code)}`,
        sessionId: activeSid,
        expiresAt: Date.now() + res.expires_in * 1000,
      });
    });
  }

  function handleCopyInvite() {
    if (!activeInvite) return;
    void navigator.clipboard?.writeText(activeInvite.url).then(
      () => {
        if (!mountedRef.current) return;
        setInviteCopied(true);
        clearTimeout(copyFeedbackTimerRef.current);
        copyFeedbackTimerRef.current = setTimeout(() => {
          if (mountedRef.current) setInviteCopied(false);
        }, 2000);
      },
      () => {
        if (mountedRef.current) setActionError('Could not copy link to clipboard. Select and copy it manually.');
      },
    );
  }

  async function handleStartCapture(fromTopbar = false) {
    if (busyRef.current || running) return;
    if (captureUnsupported) {
      setActionError(`Audio capture is not supported on ${hostInfo?.platform ?? 'this platform'} yet.`);
      if (fromTopbar) openDialog();
      return;
    }
    const norm = normalizeServerUrl(draft.server_url);
    if (norm.error) {
      setActionError(norm.error);
      if (fromTopbar) openDialog();
      return;
    }
    if (!draft.sys && !draft.mic) {
      setActionError('Enable System Audio or Microphone before starting capture.');
      if (fromTopbar) openDialog();
      return;
    }

    const started = await runBusy('start', async () => {
      let prepared;
      try {
        prepared = await prepareSessionForCapture(client, {
          pendingSessionId: pendingNewSessionIdRef.current,
          diagnostics: serverCaps.diagnostics && diagnosticsOptIn,
          override: { apiBase: norm.url },
        });
      } catch (err) {
        const prepErr = err as PrepareSessionError | undefined;
        pendingNewSessionIdRef.current = prepErr?.retrySessionId ?? null;
        throw err;
      }

      pendingNewSessionIdRef.current = null;

      const nextConfig: DesktopConfig = {
        ...normalizeConfigForCompare(draft),
        server_url: norm.url,
        session_id: prepared.sessionId,
      };
      const persisted = await bridge.saveConfig(nextConfig);

      client.reconfigure({
        apiBase: persisted.server_url,
        sessionId: persisted.session_id,
      });
      store.applySnapshot(prepared.snapshot);

      const snap = await bridge.startCapture(persisted);
      return { persisted, snap };
    });

    if (!mountedRef.current) return;
    if (!started) {
      if (fromTopbar) openDialog();
      return;
    }
    setSavedConfig(started.persisted);
    setDraft(started.persisted);
    setDiagnosticsOptIn(false);
    setPendingFinishSessionId(null);
    setActiveInvite(null);
    onTelemetry(started.snap);
    if (open) closeDialog();
  }

  async function handleStopCapture() {
    if (busyRef.current || !running) return;
    const activeSid = currentTelemetry.session_id || client.getConfig().sessionId;
    await runBusy('stop', async () => {
      // 1. Send EOS on both tracks and close both audio WS connections completely first.
      const stoppedTelemetry = await bridge.stopCapture();
      if (mountedRef.current) onTelemetry(stoppedTelemetry);
      // 2. Finalize session on server and immediately apply the returned final snapshot.
      try {
        const finalSnap = await client.finishSession(activeSid);
        if (!mountedRef.current) return;
        store.applySnapshot(finalSnap);
        setPendingFinishSessionId(null);
        setDiagnosticsOptIn(false);
        setActiveInvite(null);
      } catch (err) {
        if (mountedRef.current) {
          setPendingFinishSessionId(activeSid);
        }
        const detail = err instanceof Error ? err.message : 'Request failed.';
        throw new Error(`Capture stopped, but finishing session failed (${detail}). Click Retry Finish to finalize captions.`);
      }
    });
  }

  async function handleRetryFinish() {
    const targetSid = pendingFinishSessionId || store.sessionId;
    if (!targetSid || busyRef.current || running) return;
    await runBusy('finish', async () => {
      const finalSnap = await client.finishSession(targetSid);
      if (!mountedRef.current) return;
      store.applySnapshot(finalSnap);
      setPendingFinishSessionId(null);
      setDiagnosticsOptIn(false);
      setActiveInvite(null);
    });
  }

  async function handleReleaseSession() {
    if (busyRef.current || !canRelease) return;
    const idle = await runBusy('release', () => client.releaseDesktopSession());
    if (!mountedRef.current) return;
    if (!idle) {
      openDialog();
      return;
    }
    setSavedConfig(idle);
    setDraft((prev) => ({ ...prev, session_id: idle.session_id }));
    setDiagnosticsOptIn(false);
    setPendingFinishSessionId(null);
    setActiveInvite(null);
    showToast('Session released', 'success');
  }

  const loopbackDevices = devices.filter((d) => d.kind === 'loopback');
  const micDevices = devices.filter((d) => d.kind === 'mic');
  const hasSavedSysDevice = Boolean(draft.sys_device && !loopbackDevices.some((d) => d.id === draft.sys_device));
  const hasSavedMicDevice = Boolean(draft.mic_device && !micDevices.some((d) => d.id === draft.mic_device));

  const topbarSysTrack: TrackTelemetry = running
    ? currentTelemetry.sys
    : { ...currentTelemetry.sys, enabled: draft.sys };
  const topbarMicTrack: TrackTelemetry = running
    ? currentTelemetry.mic
    : { ...currentTelemetry.mic, enabled: draft.mic };

  const inviteRemainingSec = activeInvite ? Math.max(0, Math.ceil((activeInvite.expiresAt - inviteNow) / 1000)) : 0;
  const inviteExpired = Boolean(activeInvite && inviteRemainingSec <= 0);

  const activeModeLabel = store.asrMode || 'Unavailable';
  const warnings = checkedMode ? captureWarnings(draft, devices, checkedMode) : [];

  return (
    <>
      {bridge.isDesktopHost && (
        <div class="desktop-strip" role="group" aria-label="Audio capture">
          <LiveSourceButton
            trackKey="sys"
            track={topbarSysTrack}
            running={running}
            onClick={openDialog}
          />
          <LiveSourceButton
            trackKey="mic"
            track={topbarMicTrack}
            running={running}
            onClick={openDialog}
          />

          {running ? (
            <button
              type="button"
              class="btn btn-stop desktop-cta"
              disabled={busy}
              aria-label="Stop capture"
              data-tip="Stop capture and finalize session"
              onClick={() => void handleStopCapture()}
            >
              <span class="live-pulse" aria-hidden="true" />
              <span>{busyAction === 'stop' ? 'Finishing…' : 'Stop'}</span>
            </button>
          ) : (
            <button
              type="button"
              class="btn btn-primary desktop-cta"
              disabled={busy || captureUnsupported}
              aria-label="Start capture"
              data-tip={captureUnsupported
                ? `Capture is unavailable on ${hostInfo?.platform ?? 'this platform'}`
                : 'Start a new capture session'}
              onClick={() => void handleStartCapture(true)}
            >
              <IconPlay />
              <span>{busyAction === 'start' ? 'Starting…' : 'Start'}</span>
            </button>
          )}

          {needsFinishRetry && (
            <button
              type="button"
              class="btn btn-stop"
              disabled={busy}
              aria-label="Retry finish session"
              data-tip="Retry finalizing the stopped session"
              onClick={() => void handleRetryFinish()}
            >
              <IconRefresh />
              <span>{busyAction === 'finish' ? 'Finishing…' : 'Retry Finish'}</span>
            </button>
          )}
          <span class="topbar-sep" aria-hidden="true" />
        </div>
      )}

      <dialog
        ref={dialogRef}
        class="drawer-dialog"
        aria-labelledby={`${uid}-title`}
        {...({ closedby: busy ? 'none' : 'any' } as Record<string, unknown>)}
        onCancel={(e) => { if (busyRef.current) e.preventDefault(); }}
        onClose={() => {
          if (dialogRef.current) dialogRef.current.returnValue = '';
          if (mountedRef.current && !busyRef.current) {
            onOpenChange(false);
          }
        }}
      >
        <div class="drawer-shell">
          <header class="drawer-head">
            <h1 id={`${uid}-title`}>Settings</h1>
            <button
              type="button"
              class="icon-btn icon-ghost"
              disabled={busy}
              onClick={closeDialog}
              aria-label="Close settings"
            >
              <IconClose />
            </button>
          </header>

          <div class="drawer-body">
            {bridge.isDesktopHost && captureUnsupported && (
              <p class="form-error" role="alert">
                Native audio capture is not yet available on {hostInfo?.platform ?? 'this OS'}. You can still view live captions.
              </p>
            )}
            {actionError && <p class="form-error" role="alert">{actionError}</p>}

            {bridge.isDesktopHost && activeInvite && (
              <section class="share-box" aria-label="Mobile viewer invite link">
                <div class="card-head">
                  <strong>Mobile viewer link</strong>
                  <span class={`tabular card-meta${inviteExpired ? ' text-err' : ''}`}>
                    {inviteExpired ? 'Expired' : `Expires in ${formatCountdown(inviteRemainingSec)}`}
                  </span>
                </div>
                <div class="input-action-row">
                  <input
                    type="text"
                    readOnly
                    value={activeInvite.url}
                    aria-label="Read-only mobile invite URL"
                    onClick={(e) => e.currentTarget.select()}
                  />
                  {inviteExpired ? (
                    <button type="button" class="btn" disabled={busy} onClick={() => void handleGenerateInvite(false)}>
                      <IconRefresh />
                      <span>New link</span>
                    </button>
                  ) : (
                    <button type="button" class="btn btn-primary" onClick={handleCopyInvite}>
                      {inviteCopied ? <IconCheck /> : <IconCopy />}
                      <span>{inviteCopied ? 'Copied' : 'Copy'}</span>
                    </button>
                  )}
                </div>
              </section>
            )}

            {bridge.isDesktopHost && (
              <>
                <section class="drawer-section" aria-label="Live audio input levels">
                  <div class="fieldset-toolbar">
                    <h2 class="section-label">Audio Input Levels</h2>
                    {running && currentTelemetry.aec_active && (
                      <span class="card-meta">AEC3 active</span>
                    )}
                  </div>
                  <DetailedTrackRow trackKey="sys" track={topbarSysTrack} running={running} />
                  <DetailedTrackRow trackKey="mic" track={topbarMicTrack} running={running} />
                </section>

                <fieldset class="drawer-section drawer-section-divided" disabled={running || busy}>
                  <div class="fieldset-toolbar">
                    <legend class="section-label">Audio Sources</legend>
                    <button
                      type="button"
                      class="btn btn-ghost btn-sm"
                      disabled={running || busy}
                      data-tip="Refresh audio devices"
                      onClick={() => void handleRefreshDevices()}
                    >
                      <IconRefresh class="inline-icon" />
                      <span>{busyAction === 'devices' ? 'Refreshing…' : 'Refresh'}</span>
                    </button>
                  </div>

                  <div class="source-row">
                    <label class="check-label">
                      <input
                        type="checkbox"
                        checked={draft.sys}
                        onChange={(e) => {
                          const checked = e.currentTarget.checked;
                          setDraft((prev) => ({ ...prev, sys: checked }));
                          setSavedFeedback(false);
                        }}
                      />
                      <span>System audio</span>
                    </label>
                    <select
                      class="source-select"
                      aria-label="System loopback device"
                      disabled={running || busy || !draft.sys}
                      value={draft.sys_device ?? ''}
                      onChange={(e) => {
                        setDraft((prev) => ({ ...prev, sys_device: e.currentTarget.value || null }));
                        setSavedFeedback(false);
                      }}
                    >
                      <option value="">Default System Loopback</option>
                      {hasSavedSysDevice && draft.sys_device && (
                        <option value={draft.sys_device}>{draft.sys_device} (Saved)</option>
                      )}
                      {loopbackDevices.map((d) => (
                        <option key={d.id} value={d.id}>
                          {d.is_default ? `${d.name} (Default)` : d.name}
                        </option>
                      ))}
                    </select>
                  </div>

                  <div class="source-row">
                    <label class="check-label">
                      <input
                        type="checkbox"
                        checked={draft.mic}
                        onChange={(e) => {
                          const checked = e.currentTarget.checked;
                          setDraft((prev) => ({ ...prev, mic: checked }));
                          setSavedFeedback(false);
                        }}
                      />
                      <span>Microphone</span>
                    </label>
                    <select
                      class="source-select"
                      aria-label="Microphone device"
                      disabled={running || busy || !draft.mic}
                      value={draft.mic_device ?? ''}
                      onChange={(e) => {
                        setDraft((prev) => ({ ...prev, mic_device: e.currentTarget.value || null }));
                        setSavedFeedback(false);
                      }}
                    >
                      <option value="">Default Microphone</option>
                      {hasSavedMicDevice && draft.mic_device && (
                        <option value={draft.mic_device}>{draft.mic_device} (Saved)</option>
                      )}
                      {micDevices.map((d) => (
                        <option key={d.id} value={d.id}>
                          {d.is_default ? `${d.name} (Default)` : d.name}
                        </option>
                      ))}
                    </select>
                  </div>

                  <label
                    class={`check-label check-dependent${aecEligible ? '' : ' is-dimmed'}`}
                    data-tip={aecEligible ? 'Cancel system audio echo from microphone input' : 'Enable both System Audio and Microphone to use AEC3'}
                  >
                    <input
                      type="checkbox"
                      disabled={running || busy || !aecEligible}
                      checked={aecEligible && draft.aec}
                      onChange={(e) => {
                        setDraft((prev) => ({ ...prev, aec: e.currentTarget.checked }));
                        setSavedFeedback(false);
                      }}
                    />
                    <span>Echo cancellation (AEC3)</span>
                  </label>

                  {serverCaps.diagnostics && (
                    <label
                      class="check-label"
                      data-tip="Off by default for every new session; never remembered across calls. Enable only with participant consent."
                    >
                      <input
                        type="checkbox"
                        disabled={running || busy}
                        checked={diagnosticsOptIn}
                        onChange={(e) => {
                          pendingNewSessionIdRef.current = null;
                          setDiagnosticsOptIn(e.currentTarget.checked);
                        }}
                      />
                      <span>Diagnostic audio samples (consent)</span>
                      <span class="tip-icon" aria-hidden="true"><IconInfo class="inline-icon" /></span>
                    </label>
                  )}
                </fieldset>

                <fieldset class="drawer-section drawer-section-divided" disabled={running || busy}>
                  <legend class="section-label">Connection</legend>

                  <div class="field">
                    <label for={`${uid}-server`}>Server URL</label>
                    <div class="input-action-row">
                      <input
                        id={`${uid}-server`}
                        type="url"
                        value={draft.server_url}
                        placeholder="http://127.0.0.1:8765"
                        onInput={(e) => {
                          pendingNewSessionIdRef.current = null;
                          setDraft((prev) => ({ ...prev, server_url: e.currentTarget.value }));
                          setCheckResult(null);
                          setCheckedMode(null);
                          setServerCaps({ pairing: false, diagnostics: false });
                          setDiagnosticsOptIn(false);
                          setPairStatus(null);
                          setSavedFeedback(false);
                        }}
                      />
                      <button
                        type="button"
                        class="btn"
                        disabled={running || busy}
                        onClick={() => void handleTestServer()}
                      >
                        {busyAction === 'test' ? 'Checking…' : 'Preflight'}
                      </button>
                    </div>
                    {checkedMode && (
                      <p class={warnings.length ? 'form-error' : 'check-ok'} role="status">
                        {warnings.length ? warnings.join(' ') : `ASR ${checkedMode} · Selected devices detected.`}
                        {' '}No audio captured. Cloud access untested.
                      </p>
                    )}
                    {checkResult && (
                      <p class={checkResult.ok ? 'check-ok' : 'form-error'} role={checkResult.ok ? 'status' : 'alert'}>
                        {checkResult.ok ? (
                          <>
                            <IconCheck class="inline-icon" />
                            <span>
                              Connected{checkResult.version ? ` v${checkResult.version}` : ''}
                              {serverCaps.pairing ? ' · Pairing' : ''}
                              {serverCaps.diagnostics ? ' · Diagnostics' : ''}
                            </span>
                          </>
                        ) : (
                          <span>{checkResult.error || 'Unable to reach server.'}</span>
                        )}
                      </p>
                    )}
                  </div>

                  {showPairingSection && (
                    <div class="drawer-subblock">
                      <div class="fieldset-toolbar">
                        <span class="pair-title">
                          <IconKey class="inline-icon" />
                          <strong>Desktop Pairing</strong>
                        </span>
                        <div class="drawer-foot-right">
                          {pairingState.status === 'paired_match' && !pairEditing && (
                            <button
                              type="button"
                              class="btn btn-ghost btn-sm"
                              disabled={running || busy}
                              onClick={() => setPairEditing(true)}
                            >
                              Re-pair
                            </button>
                          )}
                          {hasStoredAuth && (
                            <button
                              type="button"
                              class="btn btn-ghost btn-sm"
                              disabled={running || busy}
                              onClick={() => void handleClearAuth()}
                            >
                              {busyAction === 'clear_auth' ? 'Clearing…' : 'Clear'}
                            </button>
                          )}
                        </div>
                      </div>
                      {pairingState.status === 'paired_match' ? (
                        <p class="check-ok" role="status">
                          <IconCheck class="inline-icon" />
                          <span>Paired with {pairingState.pairedServerUrl}</span>
                        </p>
                      ) : pairingState.status === 'paired_mismatch' ? (
                        <p class="check-warn" role="status">
                          <IconAlert class="inline-icon" />
                          <span>Paired with {pairingState.pairedServerUrl} — does not match {pairingState.targetOrigin}</span>
                        </p>
                      ) : pairingState.status === 'paired_unbound' ? (
                        <p class="card-meta" role="status">
                          Stored credential ({pairingState.pairedServerUrl ?? 'unbound'}) — enter a valid server URL or pair again.
                        </p>
                      ) : (
                        <p class="card-meta" role="status">Not paired with this server.</p>
                      )}
                      {(pairingState.status !== 'paired_match' || pairEditing) && (
                        <div class="input-action-row">
                          <input
                            type="password"
                            autocomplete="off"
                            value={pairCode}
                            placeholder={pairingState.status === 'paired_match' ? 'New pairing code' : 'One-time pairing code'}
                            aria-label="Desktop pairing code"
                            onInput={(e) => setPairCode(e.currentTarget.value)}
                          />
                          <button
                            type="button"
                            class="btn"
                            disabled={running || busy || !pairCode.trim()}
                            onClick={() => void handlePairDesktop()}
                          >
                            {busyAction === 'pair' ? 'Pairing…' : 'Pair'}
                          </button>
                        </div>
                      )}
                      {pairStatus && (
                        <p class="check-ok" role="status">
                          <IconCheck class="inline-icon" />
                          <span>{pairStatus}</span>
                        </p>
                      )}
                    </div>
                  )}
                </fieldset>
              </>
            )}

            <section class={`drawer-section${bridge.isDesktopHost ? ' drawer-section-divided' : ''}`} aria-label="Appearance">
              <h2 class="section-label">Appearance</h2>

              <div class="setting-row">
                <span class="setting-label">Text size</span>
                <div class="font-stepper">
                  <button
                    type="button"
                    class="icon-btn icon-sm"
                    aria-label="Smaller text"
                    data-tip="Smaller (-)"
                    disabled={view.fontIdx === 0}
                    onClick={() => view.onStepFont(-1)}
                  >
                    <IconMinus />
                  </button>
                  <span class="tabular font-readout">{Math.round(view.scale * 100)}%</span>
                  <button
                    type="button"
                    class="icon-btn icon-sm"
                    aria-label="Larger text"
                    data-tip="Larger (+)"
                    disabled={view.fontIdx === view.fontMaxIdx}
                    onClick={() => view.onStepFont(1)}
                  >
                    <IconPlus />
                  </button>
                </div>
              </div>

              <div class="setting-row">
                <span class="setting-label">Theme</span>
                <div class="seg-toggle" role="group" aria-label="Theme">
                  <button
                    type="button"
                    class={`seg-toggle-btn${!view.isDark ? ' is-active' : ''}`}
                    aria-pressed={!view.isDark}
                    onClick={() => view.onSetTheme(false)}
                  >
                    <IconSun class="inline-icon" />
                    <span>Light</span>
                  </button>
                  <button
                    type="button"
                    class={`seg-toggle-btn${view.isDark ? ' is-active' : ''}`}
                    aria-pressed={view.isDark}
                    onClick={() => view.onSetTheme(true)}
                  >
                    <IconMoon class="inline-icon" />
                    <span>Dark</span>
                  </button>
                </div>
              </div>

              {!view.isViewer && (
                <div class="setting-row">
                  <span class="setting-label">Web Audio playback</span>
                  <button
                    type="button"
                    class={`btn btn-sm${view.webAudio ? ' btn-primary' : ''}`}
                    aria-pressed={view.webAudio}
                    onClick={view.onToggleWebAudio}
                  >
                    {view.webAudio ? <IconVolumeOn class="inline-icon" /> : <IconVolumeOff class="inline-icon" />}
                    <span>{view.webAudio ? 'On' : 'Muted'}</span>
                  </button>
                </div>
              )}
            </section>

            <section class="drawer-section drawer-section-divided" aria-label="Session">
              <h2 class="section-label">Session</h2>

              <dl class="info-list">
                <div class="info-row">
                  <dt>Session ID</dt>
                  <dd class="info-session">
                    <code>{store.sessionId}</code>
                    <button
                      type="button"
                      class="icon-btn icon-sm icon-ghost"
                      aria-label="Copy session ID"
                      data-tip="Copy session ID"
                      onClick={view.onCopySessionId}
                    >
                      <IconCopy />
                    </button>
                  </dd>
                </div>
                <div class="info-row">
                  <dt>Transcription</dt>
                  <dd><span role="status">{activeModeLabel}</span></dd>
                </div>
                <div class="info-row">
                  <dt>Connection</dt>
                  <dd>
                    {store.transport.detail}
                    {view.isViewer ? ' · Read-only' : ''}
                  </dd>
                </div>
                {hostInfo && (
                  <div class="info-row">
                    <dt>Client</dt>
                    <dd class="tabular">{hostInfo.platform} · v{hostInfo.version}</dd>
                  </div>
                )}
              </dl>

              {(view.canExport || canShareInvite || canRelease) && (
                <div class="session-actions-row">
                  {view.canExport && (
                    view.exportMdUrl && !view.useAuthenticatedExport ? (
                      <a class="btn btn-sm" href={view.exportMdUrl} download={view.exportFile}>
                        <IconDownload class="inline-icon" />
                        <span>Export Markdown</span>
                      </a>
                    ) : (
                      <button
                        type="button"
                        class="btn btn-sm"
                        disabled={!view.exportMdUrl}
                        onClick={view.onAuthenticatedExport}
                      >
                        <IconDownload class="inline-icon" />
                        <span>Export Markdown</span>
                      </button>
                    )
                  )}
                  {canShareInvite && (
                    <button
                      type="button"
                      class="btn btn-sm"
                      disabled={busy}
                      onClick={() => void handleGenerateInvite(false)}
                    >
                      <IconShare class="inline-icon" />
                      <span>{busyAction === 'invite' ? 'Sharing…' : 'Share link'}</span>
                    </button>
                  )}
                  {canRelease && (
                    <button
                      type="button"
                      class="btn btn-sm"
                      disabled={busy}
                      onClick={() => void handleReleaseSession()}
                    >
                      <IconTrash class="inline-icon" />
                      <span>{busyAction === 'release' ? 'Releasing…' : 'Release'}</span>
                    </button>
                  )}
                </div>
              )}

              <details class="shortcuts-details">
                <summary class="shortcuts-summary">
                  <span>Keyboard shortcuts</span>
                  <IconChevronDown class="inline-icon ai-chevron" />
                </summary>
                <dl class="shortcut-list">
                  {SHORTCUTS.map(([key, desc]) => (
                    <div key={key} class="shortcut-row">
                      <dt><kbd>{key}</kbd></dt>
                      <dd>{desc}</dd>
                    </div>
                  ))}
                </dl>
              </details>
            </section>
          </div>

          {bridge.isDesktopHost && (
            <footer class="drawer-foot">
              <div class="drawer-foot-left">
                {savedFeedback && (
                  <span class="check-ok" role="status">
                    <IconCheck class="inline-icon" />
                    <span>Saved</span>
                  </span>
                )}
              </div>
              <div class="drawer-foot-right">
                <button
                  type="button"
                  class="btn"
                  disabled={!canSave}
                  data-tip={running
                    ? 'Stop capture to save changes'
                    : !isDirty
                      ? 'No unsaved changes'
                      : 'Save settings'}
                  onClick={() => void handleSaveConfig()}
                >
                  {busyAction === 'save' ? 'Saving…' : 'Save'}
                </button>
                {needsFinishRetry && (
                  <button
                    type="button"
                    class="btn btn-stop"
                    disabled={busy}
                    onClick={() => void handleRetryFinish()}
                  >
                    <IconRefresh />
                    <span>{busyAction === 'finish' ? 'Finishing…' : 'Retry Finish'}</span>
                  </button>
                )}
                {running ? (
                  <button
                    type="button"
                    class="btn btn-stop"
                    disabled={busy}
                    onClick={() => void handleStopCapture()}
                  >
                    <IconStop />
                    <span>{busyAction === 'stop' ? 'Finishing…' : 'Stop'}</span>
                  </button>
                ) : (
                  <button
                    type="button"
                    class="btn btn-primary"
                    disabled={busy || captureUnsupported || (!draft.sys && !draft.mic)}
                    data-tip={!draft.sys && !draft.mic ? 'Enable at least one audio source' : undefined}
                    onClick={() => void handleStartCapture(false)}
                  >
                    <IconPlay />
                    <span>{busyAction === 'start' ? 'Starting…' : 'Start capture'}</span>
                  </button>
                )}
              </div>
            </footer>
          )}
        </div>
      </dialog>
    </>
  );
}
