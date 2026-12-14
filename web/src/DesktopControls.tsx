import { useEffect, useId, useRef, useState } from 'preact/hooks';
import {
  parseApiBase,
  prepareSessionForCapture,
  type PrepareSessionError,
  type ServerCapabilitiesInfo,
  type SidearClient,
} from './client.ts';
import {
  DEFAULT_DESKTOP_CONFIG,
  createIdleTelemetry,
  perceptualMeterLevel,
  type AudioDevice,
  type DesktopConfig,
  type HostBridge,
  type HostInfo,
  type ServerCheckResult,
  type TelemetrySnapshot,
  type TrackState,
  type TrackTelemetry,
} from './hostBridge.ts';
import {
  IconCheck,
  IconClose,
  IconCopy,
  IconKey,
  IconPlay,
  IconRefresh,
  IconShare,
  IconSliders,
  IconStop,
  IconTrash,
} from './icons.tsx';
import type { SidearStore } from './store.ts';

const NEW_SESSION_VALUE = '__new__';

const TRACK_STATE_LABELS: Record<TrackState, string> = {
  idle: 'Idle',
  healthy: 'Healthy',
  reopening: 'Reconnecting',
  failed: 'Failed',
};

type BusyAction = 'start' | 'stop' | 'finish' | 'release' | 'save' | 'test' | 'devices' | 'pair' | 'clear_auth' | 'invite';

interface ActiveInvite {
  url: string;
  sessionId: string;
  expiresAt: number;
}

interface DesktopControlsProps {
  bridge: HostBridge;
  client: SidearClient;
  store: SidearStore;
  telemetry: TelemetrySnapshot | null;
  openTrigger?: number;
  onTelemetry: (snapshot: TelemetrySnapshot) => void;
  onDialogOpenChange: (open: boolean) => void;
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
    auth_token: cfg.auth_token?.trim() || null,
    ...(cfg.has_auth_token !== undefined ? { has_auth_token: Boolean(cfg.has_auth_token) } : {}),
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
    && na.session_id === nb.session_id
    && na.auth_token === nb.auth_token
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

function trackDotClass(track: TrackTelemetry, running: boolean): string {
  if (!track.enabled) return 'track-dot track-dot-off';
  if (track.state === 'failed') return 'track-dot track-dot-failed';
  if (track.state === 'reopening') return 'track-dot track-dot-reopening';
  if (running && track.state === 'healthy') return track.active ? 'track-dot track-dot-active' : 'track-dot track-dot-healthy';
  return 'track-dot track-dot-idle';
}

function MiniTrackMeter({ label, track, running }: { label: string; track: TrackTelemetry; running: boolean }) {
  const level = running && track.enabled ? perceptualMeterLevel(track.rms) : 0;
  const pct = running && track.enabled ? meterPercent(track) : 0;
  const stateLabel = track.enabled ? TRACK_STATE_LABELS[track.state] : 'Off';
  const title = `${label}: ${stateLabel}${running && track.enabled ? ` (${pct}%)` : ''}${track.error ? ` - ${track.error}` : ''}`;

  return (
    <span class={`mini-track${track.enabled ? '' : ' is-off'}`} title={title}>
      <span class={trackDotClass(track, running)} aria-hidden="true" />
      <span class="mini-track-name">{label}</span>
      <meter
        class="mini-meter"
        min={0}
        max={1}
        low={0.6}
        high={0.85}
        optimum={0.2}
        value={level}
        aria-label={`${label} audio level`}
      />
      <span class="tabular mini-track-pct">{pct}%</span>
    </span>
  );
}

function DetailedTrackRow({ label, track, running }: { label: string; track: TrackTelemetry; running: boolean }) {
  const level = running && track.enabled ? perceptualMeterLevel(track.rms) : 0;
  const pct = running && track.enabled ? meterPercent(track) : 0;
  const stateText = track.enabled ? TRACK_STATE_LABELS[track.state] : 'Disabled';

  return (
    <div class="telemetry-row">
      <div class="telemetry-row-head">
        <span class="telemetry-track-label">
          <span class={trackDotClass(track, running)} aria-hidden="true" />
          <strong>{label}</strong>
        </span>
        <span class={`telemetry-state telemetry-state-${track.enabled ? track.state : 'idle'}`}>
          {stateText}
        </span>
      </div>
      <div class="telemetry-meter-line">
        <meter
          class="detail-meter"
          min={0}
          max={1}
          low={0.6}
          high={0.85}
          optimum={0.2}
          value={level}
          aria-label={`${label} audio input level`}
        />
        <span class="tabular telemetry-pct">{pct}%</span>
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
  openTrigger = 0,
  onTelemetry,
  onDialogOpenChange,
}: DesktopControlsProps) {
  const uid = useId();
  const dialogRef = useRef<HTMLDialogElement>(null);
  const mountedRef = useRef(true);
  const busyRef = useRef(false);
  const pendingNewSessionIdRef = useRef<string | null>(null);
  const saveFeedbackTimerRef = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const copyFeedbackTimerRef = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);

  const [dialogOpen, setDialogOpen] = useState(false);
  const [savedConfig, setSavedConfig] = useState<DesktopConfig>(() => ({ ...DEFAULT_DESKTOP_CONFIG }));
  const [draft, setDraft] = useState<DesktopConfig>(() => ({ ...DEFAULT_DESKTOP_CONFIG }));
  const [hostInfo, setHostInfo] = useState<HostInfo | null>(null);
  const [devices, setDevices] = useState<AudioDevice[]>([]);
  const [sessions, setSessions] = useState<string[]>([]);
  const [serverCaps, setServerCaps] = useState<ServerCapabilitiesInfo>({ pairing: false, diagnostics: false });
  const [sessionMode, setSessionMode] = useState<'existing' | 'new'>('new');
  const [newSessionId, setNewSessionId] = useState('');
  const [diagnosticsOptIn, setDiagnosticsOptIn] = useState(false);
  const [pairCode, setPairCode] = useState('');
  const [pairStatus, setPairStatus] = useState<string | null>(null);
  const [activeInvite, setActiveInvite] = useState<ActiveInvite | null>(null);
  const [inviteNow, setInviteNow] = useState(() => Date.now());
  const [inviteCopied, setInviteCopied] = useState(false);
  const [pendingFinishSessionId, setPendingFinishSessionId] = useState<string | null>(null);
  const [busyAction, setBusyAction] = useState<BusyAction | null>(null);
  const [checkResult, setCheckResult] = useState<ServerCheckResult | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [savedFeedback, setSavedFeedback] = useState(false);

  const currentTelemetry = telemetry ?? createIdleTelemetry(draft.server_url, draft.session_id);
  const running = currentTelemetry.running;
  const busy = busyAction !== null;
  const aecEligible = draft.sys && draft.mic;
  const captureUnsupported = hostInfo !== null && !hostInfo.supports_capture;
  const isDirty = !configsEqual(draft, savedConfig);
  const canSave = !running && !busy && isDirty;
  const needsFinishRetry = !running && (pendingFinishSessionId !== null || store.sessionStatus === 'finishing');
  const canRelease = !running && store.sessionStatus === 'finished' && !store.isViewer;
  const canShareInvite = serverCaps.pairing
    && !store.isViewer
    && store.transport.kind !== 'auth_required'
    && store.transport.kind !== 'not_found'
    && store.sessionStatus !== 'finished'
    && (running || store.sessionStatus === 'running');
  const hasStoredAuth = Boolean(savedConfig.has_auth_token || draft.auth_token);
  const showPairingSection = serverCaps.pairing || store.transport.kind === 'auth_required' || hasStoredAuth;

  const openDialog = () => {
    setDialogOpen(true);
    onDialogOpenChange(true);
  };

  const closeDialog = () => {
    if (busyRef.current) return;
    if (dialogRef.current) {
      dialogRef.current.returnValue = '';
      if (dialogRef.current.open) dialogRef.current.close();
    }
    setDialogOpen(false);
    onDialogOpenChange(false);
  };

  async function resolveCapabilities(serverUrl: string, authToken: string | null | undefined, check: ServerCheckResult) {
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
      const caps = await client.checkCapabilities(undefined, { apiBase: serverUrl, authToken: authToken ?? null });
      if (mountedRef.current) setServerCaps(caps);
    } catch {
      if (mountedRef.current) setServerCaps({ pairing: false, diagnostics: false });
    }
  }

  useEffect(() => {
    if (openTrigger > 0 && bridge.isDesktopHost) {
      openDialog();
    }
  }, [openTrigger, bridge]);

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
      setSessionMode(loadedStatus?.running ? 'existing' : 'new');
      setDiagnosticsOptIn(false);

      const initialClientCfg = client.getConfig();
      const targetApi = initialClientCfg.apiBase || mergedCfg.server_url;
      const targetSession = initialClientCfg.apiBase ? initialClientCfg.sessionId : mergedCfg.session_id;
      client.reconfigure({
        apiBase: targetApi,
        sessionId: targetSession,
        authToken: mergedCfg.auth_token ?? null,
      });

      const norm = normalizeServerUrl(targetApi);
      if (norm.url) {
        void bridge.checkServer(norm.url, mergedCfg.auth_token).then(
          async (res) => {
            if (!mountedRef.current) return;
            setCheckResult(res);
            if (res.ok) setSessions(res.sessions);
            await resolveCapabilities(norm.url, mergedCfg.auth_token, res);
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
    if (dialogOpen && !dlg.open) {
      dlg.returnValue = '';
      dlg.showModal();
    } else if (!dialogOpen && dlg.open) {
      dlg.returnValue = '';
      dlg.close();
    }
  }, [dialogOpen]);

  if (!bridge.isDesktopHost) return null;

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
      const res = await bridge.checkServer(norm.url, draft.auth_token);
      if (!mountedRef.current) return;
      setCheckResult(res);
      if (res.ok) {
        setSessions(res.sessions);
      }
      await resolveCapabilities(norm.url, draft.auth_token, res);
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
    const desiredSession = sessionMode === 'existing'
      ? (draft.session_id.trim() || 'default')
      : (savedConfig.session_id.trim() || 'default');
    const nextConfig: DesktopConfig = {
      ...normalizeConfigForCompare(draft),
      server_url: norm.url,
      session_id: desiredSession,
    };

    const persisted = await runBusy('save', async () => bridge.saveConfig(nextConfig));
    if (!persisted || !mountedRef.current) return;
    setSavedConfig(persisted);
    setDraft(persisted);
    if (!running) {
      client.reconfigure({
        apiBase: persisted.server_url,
        sessionId: persisted.session_id,
        authToken: persisted.auth_token ?? null,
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
      const reloaded = await bridge.loadConfig().catch(() => ({ ...draft, has_auth_token: true, auth_token: null }));
      if (!mountedRef.current) return;
      const merged: DesktopConfig = {
        ...DEFAULT_DESKTOP_CONFIG,
        ...reloaded,
        server_url: norm.url,
        has_auth_token: reloaded.has_auth_token ?? true,
        auth_token: null,
      };
      setSavedConfig(merged);
      setDraft(merged);
      setPairStatus(`Paired (${res.role}${res.device_id ? ` · ${res.device_id}` : ''}).`);

      const check = await bridge.checkServer(norm.url, null);
      if (!mountedRef.current) return;
      setCheckResult(check);
      if (check.ok) setSessions(check.sessions);
      await resolveCapabilities(norm.url, null, check);

      client.reconfigure({
        apiBase: norm.url,
        sessionId: res.session_id || merged.session_id,
        authToken: null,
      });
    });
  }

  async function handleClearAuth() {
    setPairStatus(null);
    await runBusy('clear_auth', async () => {
      await bridge.clearDesktopAuth();
      if (!mountedRef.current) return;
      const cleared: DesktopConfig = { ...draft, auth_token: null, has_auth_token: false };
      setSavedConfig((prev) => ({ ...prev, auth_token: null, has_auth_token: false }));
      setDraft(cleared);
      setPairStatus('Stored desktop credential cleared.');
      const norm = normalizeServerUrl(cleared.server_url);
      if (norm.url) {
        const check = await bridge.checkServer(norm.url, null).catch(() => null);
        if (mountedRef.current && check) {
          setCheckResult(check);
          setSessions(check.ok ? check.sessions : []);
          await resolveCapabilities(norm.url, null, check);
        }
        client.reconfigure({ apiBase: norm.url, sessionId: cleared.session_id, authToken: null });
      }
    });
  }

  async function handleGenerateInvite(openPanel = false) {
    if (openPanel && !dialogOpen) openDialog();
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
      const token = draft.auth_token?.trim() || null;
      let prepared;
      try {
        prepared = await prepareSessionForCapture(client, {
          mode: sessionMode,
          sessionId: sessionMode === 'new' ? newSessionId : draft.session_id,
          pendingNewSessionId: pendingNewSessionIdRef.current,
          diagnostics: serverCaps.diagnostics && diagnosticsOptIn,
          override: { apiBase: norm.url, authToken: token },
        });
      } catch (err) {
        const prepErr = err as PrepareSessionError | undefined;
        pendingNewSessionIdRef.current = prepErr?.retrySessionId ?? null;
        if (
          prepErr?.status === 409
          && prepErr.conflictSessionId
          && prepErr.conflictSnapshot?.status === 'running'
          && mountedRef.current
        ) {
          const conflictId = prepErr.conflictSessionId;
          setSessions((prev) => (prev.includes(conflictId) ? prev : [...prev, conflictId]));
        }
        throw err;
      }

      pendingNewSessionIdRef.current = null;

      const nextConfig: DesktopConfig = {
        ...normalizeConfigForCompare(draft),
        server_url: norm.url,
        session_id: prepared.sessionId,
        auth_token: token,
      };
      const persisted = await bridge.saveConfig(nextConfig);

      client.reconfigure({
        apiBase: persisted.server_url,
        sessionId: persisted.session_id,
        authToken: persisted.auth_token ?? null,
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
    setSessionMode('existing');
    setNewSessionId('');
    setDiagnosticsOptIn(false);
    setPendingFinishSessionId(null);
    setActiveInvite(null);
    setSessions((prev) => (prev.includes(started.persisted.session_id) ? prev : [...prev, started.persisted.session_id]));
    onTelemetry(started.snap);
    if (dialogOpen) closeDialog();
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
        setSessionMode('new');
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
      setSessionMode('new');
    });
  }

  async function handleReleaseSession() {
    if (busyRef.current || running || store.sessionStatus !== 'finished') return;
    const targetSid = store.sessionId;
    await runBusy('release', async () => {
      await client.deleteSession(targetSid);
      if (!mountedRef.current) return;
      client.stop();
      store.resetSession('default');
      store.setTransport('connecting', 'Session released — click Start for a new session.');
      setSessions((prev) => prev.filter((id) => id !== targetSid));
      setSessionMode('new');
      setDiagnosticsOptIn(false);
      setPendingFinishSessionId(null);
      setActiveInvite(null);
    });
  }

  const loopbackDevices = devices.filter((d) => d.kind === 'loopback');
  const micDevices = devices.filter((d) => d.kind === 'mic');
  const hasSavedSysDevice = Boolean(draft.sys_device && !loopbackDevices.some((d) => d.id === draft.sys_device));
  const hasSavedMicDevice = Boolean(draft.mic_device && !micDevices.some((d) => d.id === draft.mic_device));

  const sessionOptions = sessionMode === 'existing' && draft.session_id && !sessions.includes(draft.session_id)
    ? [draft.session_id, ...sessions]
    : sessions;
  const selectSessionValue = sessionMode === 'new' ? NEW_SESSION_VALUE : (draft.session_id || '');

  const topbarSysTrack: TrackTelemetry = running
    ? currentTelemetry.sys
    : { ...currentTelemetry.sys, enabled: draft.sys };
  const topbarMicTrack: TrackTelemetry = running
    ? currentTelemetry.mic
    : { ...currentTelemetry.mic, enabled: draft.mic };

  const inviteRemainingSec = activeInvite ? Math.max(0, Math.ceil((activeInvite.expiresAt - inviteNow) / 1000)) : 0;
  const inviteExpired = Boolean(activeInvite && inviteRemainingSec <= 0);

  return (
    <>
      <div class="desktop-strip" role="group" aria-label="Desktop audio capture">
        {running ? (
          <button
            type="button"
            class="btn btn-stop desktop-cta"
            disabled={busy}
            aria-label="Stop capture"
            title="Stop audio capture and finalize session"
            onClick={() => void handleStopCapture()}
          >
            <IconStop />
            <span>{busyAction === 'stop' ? 'Finishing…' : 'Stop'}</span>
          </button>
        ) : (
          <button
            type="button"
            class="btn btn-primary desktop-cta"
            disabled={busy || captureUnsupported}
            aria-label="Start capture"
            title={captureUnsupported
              ? `Capture is unavailable on ${hostInfo?.platform ?? 'this platform'}`
              : 'Start a verified capture session'}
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
            title="Retry finalizing the stopped session to flush final captions"
            onClick={() => void handleRetryFinish()}
          >
            <IconRefresh />
            <span>{busyAction === 'finish' ? 'Finishing…' : 'Retry Finish'}</span>
          </button>
        )}

        {canRelease && (
          <button
            type="button"
            class="btn"
            disabled={busy}
            aria-label="Release session"
            title="Release finished session from server memory (saved archive files stay on disk)"
            onClick={() => void handleReleaseSession()}
          >
            <IconTrash />
            <span class="btn-label">{busyAction === 'release' ? 'Releasing…' : 'Release session'}</span>
          </button>
        )}

        {canShareInvite && (
          <button
            type="button"
            class="btn"
            disabled={busy}
            aria-label="Share mobile link"
            title="Generate a one-time read-only mobile invite link"
            onClick={() => void handleGenerateInvite(true)}
          >
            <IconShare />
            <span class="btn-label">{busyAction === 'invite' ? 'Sharing…' : 'Share'}</span>
          </button>
        )}

        <div class="desktop-meters" aria-label="Audio input levels">
          <MiniTrackMeter label="SYS" track={topbarSysTrack} running={running} />
          <MiniTrackMeter label="MIC" track={topbarMicTrack} running={running} />
        </div>

        <button
          type="button"
          class="btn"
          aria-haspopup="dialog"
          aria-expanded={dialogOpen}
          aria-label="Capture and device settings"
          title="Server, session, pairing, and audio device settings"
          onClick={openDialog}
        >
          <IconSliders />
          <span class="btn-label">Capture</span>
        </button>
      </div>

      <dialog
        ref={dialogRef}
        class="speaker-dialog capture-dialog"
        aria-labelledby={`${uid}-title`}
        onCancel={(e) => { if (busyRef.current) e.preventDefault(); }}
        onClose={() => {
          if (dialogRef.current) dialogRef.current.returnValue = '';
          if (mountedRef.current && !busyRef.current) {
            setDialogOpen(false);
            onDialogOpenChange(false);
          }
        }}
        onClick={(e) => { if (e.target === dialogRef.current) closeDialog(); }}
      >
        <div class="dialog-form">
          <div class="dialog-head">
            <h2 id={`${uid}-title`}>Capture &amp; Devices</h2>
            <button type="button" class="icon-btn" disabled={busy} onClick={closeDialog} aria-label="Close" title="Close">
              <IconClose />
            </button>
          </div>

          {captureUnsupported && (
            <p class="form-error" role="alert">
              Native audio capture is not yet available on {hostInfo?.platform ?? 'this OS'}. You can still connect to view live captions.
            </p>
          )}
          {actionError && <p class="form-error" role="alert">{actionError}</p>}

          {activeInvite && (
            <div class="share-box" role="region" aria-label="Mobile viewer invite link">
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
              <p class="card-meta">One-time read-only link for session <code>{activeInvite.sessionId}</code>.</p>
            </div>
          )}

          <fieldset class="capture-fieldset" disabled={running || busy}>
            <legend>Server &amp; Session</legend>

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
                    setSessions([]);
                    setCheckResult(null);
                    setServerCaps({ pairing: false, diagnostics: false });
                    setDiagnosticsOptIn(false);
                    setSavedFeedback(false);
                  }}
                />
                <button
                  type="button"
                  class="btn"
                  disabled={running || busy}
                  onClick={() => void handleTestServer()}
                >
                  {busyAction === 'test' ? 'Testing…' : 'Test'}
                </button>
              </div>
              {checkResult && (
                <p class={checkResult.ok ? 'check-ok' : 'form-error'} role={checkResult.ok ? 'status' : 'alert'}>
                  {checkResult.ok ? (
                    <>
                      <IconCheck class="inline-icon" />
                      <span>
                        Connected{checkResult.version ? ` (v${checkResult.version})` : ''} · {checkResult.sessions.length} session{checkResult.sessions.length === 1 ? '' : 's'}
                        {serverCaps.pairing ? ' · Pairing ON' : ''}
                        {serverCaps.diagnostics ? ' · Diagnostics available' : ''}
                      </span>
                    </>
                  ) : (
                    <span>{checkResult.error || 'Unable to reach server.'}</span>
                  )}
                </p>
              )}
            </div>

            <label class="field">
              Session
              <select
                value={selectSessionValue}
                onChange={(e) => {
                  const val = e.currentTarget.value;
                  pendingNewSessionIdRef.current = null;
                  setDiagnosticsOptIn(false);
                  if (val === NEW_SESSION_VALUE) {
                    setSessionMode('new');
                  } else {
                    setSessionMode('existing');
                    setDraft((prev) => ({ ...prev, session_id: val }));
                  }
                  setSavedFeedback(false);
                }}
              >
                <option value={NEW_SESSION_VALUE}>Start new session (fresh UUID)</option>
                {sessionOptions.map((sid) => (
                  <option key={sid} value={sid}>Join existing: {sid}</option>
                ))}
              </select>
            </label>

            {sessionMode === 'new' && (
              <label class="field">
                Optional custom session ID
                <input
                  type="text"
                  value={newSessionId}
                  maxLength={64}
                  placeholder="Leave blank for fresh call-<uuid> (recommended)"
                  onInput={(e) => {
                    pendingNewSessionIdRef.current = null;
                    setNewSessionId(e.currentTarget.value);
                  }}
                />
              </label>
            )}

            {serverCaps.diagnostics && (
              <label
                class={`check-label consent-check${sessionMode !== 'new' ? ' is-dimmed' : ''}`}
                title={sessionMode === 'new'
                  ? 'Off by default for every new session; never remembered across calls'
                  : 'Diagnostics opt-in can only be chosen when creating a new session'}
              >
                <input
                  type="checkbox"
                  disabled={running || busy || sessionMode !== 'new'}
                  checked={sessionMode === 'new' && diagnosticsOptIn}
                  onChange={(e) => {
                    pendingNewSessionIdRef.current = null;
                    setDiagnosticsOptIn(e.currentTarget.checked);
                  }}
                />
                <span>Save diagnostic audio samples on anomaly mark — enable only with participant consent</span>
              </label>
            )}

            {showPairingSection && (
              <div class="pair-section">
                <div class="fieldset-toolbar">
                  <span class="pair-title">
                    <IconKey class="inline-icon" />
                    <strong>Desktop Pairing</strong>
                  </span>
                  {hasStoredAuth && (
                    <button
                      type="button"
                      class="chip-btn"
                      disabled={running || busy}
                      onClick={() => void handleClearAuth()}
                    >
                      {busyAction === 'clear_auth' ? 'Clearing…' : 'Clear auth'}
                    </button>
                  )}
                </div>
                <div class="input-action-row">
                  <input
                    type="password"
                    autocomplete="off"
                    value={pairCode}
                    placeholder="One-time desktop pairing code"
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
                {pairStatus && (
                  <p class="check-ok" role="status">
                    <IconCheck class="inline-icon" />
                    <span>{pairStatus}</span>
                  </p>
                )}
              </div>
            )}

            <label class="field">
              Manual bearer token
              <input
                type="password"
                autocomplete="off"
                value={draft.auth_token ?? ''}
                placeholder={savedConfig.has_auth_token ? 'Stored securely by host — leave blank to keep' : 'Optional bearer token'}
                onInput={(e) => {
                  setDraft((prev) => ({ ...prev, auth_token: e.currentTarget.value || null }));
                  setSavedFeedback(false);
                }}
              />
            </label>
          </fieldset>

          <fieldset class="capture-fieldset" disabled={running || busy}>
            <legend>Audio Sources</legend>
            <div class="fieldset-toolbar">
              <span class="card-meta">
                {running ? 'Stop capture to switch devices' : `${loopbackDevices.length} output · ${micDevices.length} mic`}
              </span>
              <button
                type="button"
                class="chip-btn"
                disabled={running || busy}
                onClick={() => void handleRefreshDevices()}
              >
                <IconRefresh class="inline-icon" />
                <span>{busyAction === 'devices' ? 'Refreshing…' : 'Refresh devices'}</span>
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
              title={aecEligible ? 'Cancel system audio echo from microphone input' : 'Enable both System Audio and Microphone to use AEC3'}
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
          </fieldset>

          <fieldset class="capture-fieldset">
            <legend>Live Levels &amp; Track Status</legend>
            <DetailedTrackRow label="System audio" track={topbarSysTrack} running={running} />
            <DetailedTrackRow label="Microphone" track={topbarMicTrack} running={running} />
            <div class="telemetry-meta">
              <span class="card-meta">
                {running
                  ? `Capturing to ${currentTelemetry.session_id}${currentTelemetry.aec_active ? ' · AEC3 active' : ''}`
                  : store.sessionStatus === 'finished'
                    ? `Session ${store.sessionId} finished`
                    : 'Capture idle'}
              </span>
              {hostInfo && (
                <span class="card-meta tabular">{hostInfo.platform} · v{hostInfo.version}</span>
              )}
            </div>
          </fieldset>

          <div class="dialog-actions capture-actions">
            {savedFeedback && (
              <span class="check-ok save-feedback" role="status">
                <IconCheck class="inline-icon" />
                <span>Saved</span>
              </span>
            )}
            {canShareInvite && (
              <button
                type="button"
                class="btn"
                disabled={busy}
                onClick={() => void handleGenerateInvite(false)}
              >
                <IconShare />
                <span>{busyAction === 'invite' ? 'Generating…' : 'Share mobile link'}</span>
              </button>
            )}
            {canRelease && (
              <button
                type="button"
                class="btn"
                disabled={busy}
                onClick={() => void handleReleaseSession()}
              >
                <IconTrash />
                <span>{busyAction === 'release' ? 'Releasing…' : 'Release session'}</span>
              </button>
            )}
            <button
              type="button"
              class="btn"
              disabled={!canSave}
              title={running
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
                <span>{busyAction === 'stop' ? 'Finishing…' : 'Stop & Finish'}</span>
              </button>
            ) : (
              <button
                type="button"
                class="btn btn-primary"
                disabled={busy || captureUnsupported || (!draft.sys && !draft.mic)}
                title={!draft.sys && !draft.mic ? 'Enable at least one audio source' : undefined}
                onClick={() => void handleStartCapture(false)}
              >
                <IconPlay />
                <span>{busyAction === 'start' ? 'Starting…' : 'Start capture'}</span>
              </button>
            )}
          </div>
        </div>
      </dialog>
    </>
  );
}
