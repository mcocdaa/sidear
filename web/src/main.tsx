import './styles.css';
import { render } from 'preact';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'preact/hooks';
import { WebAudioPlayer } from './lib/audioPlayer.ts';
import { getAudioSourceSpec } from './components/audioSources.tsx';
import { CaptionScroll } from './lib/captionScroll.ts';
import { SidearClient, extractHashPairCode, redeemBrowserPairCode, resolveSinkConfig } from './lib/client.ts';
import { CompanionRail } from './components/CompanionRail.tsx';
import { DesktopControls, type DesktopMenuState } from './components/DesktopControls.tsx';
import faviconUrl from './favicon.svg';
import { createHostBridge, extractLocalCaptureAlerts, type TelemetrySnapshot } from './lib/hostBridge.ts';
import {
  IconAlert,
  IconArrowDown,
  IconCheck,
  IconFlag,
  IconFocus,
  IconKey,
  IconPanelRight,
  IconPlay,
  IconSettings,
  IconStop,
  IconUserSwitch,
  IconWaves,
} from './components/icons.tsx';
import { installHoverTooltips, showToast } from './lib/overlay.ts';
import { SpeakerDialog } from './components/SpeakerDialog.tsx';
import {
  SidearStore,
  describeTrack,
  extractQualityAlerts,
  isFaultAlertCard,
  isItemExpired,
  type QualityMarker,
  type TranscriptSegment,
} from './state/store.ts';

const FONT_STEPS = [0.85, 1, 1.15, 1.35, 1.6, 1.9] as const;
const AUDIO_STORAGE_KEY = 'sidear:web-audio';
const QUALITY_POLL_MS = 2000;
const SUPPORTS_POPOVER = typeof HTMLElement !== 'undefined'
  && Object.prototype.hasOwnProperty.call(HTMLElement.prototype, 'popover');

const INITIAL_DESKTOP_MENU: DesktopMenuState = {
  running: false,
  busy: false,
  canStart: false,
};

type AudioNotice = { kind: 'warn' | 'error'; text: string };
type SpeakerEditTarget = {
  speakerId: string;
  segId?: string;
  segText?: string;
  initialFocus?: 'segment' | 'speaker';
};
type SourceDetailTarget = {
  seg: TranscriptSegment;
  speakerName: string;
  speakerRole: string;
  resolvedSpeakerId: string;
};

function readWebAudioPref(): boolean {
  try { return localStorage.getItem(AUDIO_STORAGE_KEY) === 'on'; } catch { return false; }
}

function detectDarkTheme(): boolean {
  const cur = document.documentElement.dataset.theme;
  if (cur === 'dark') return true;
  if (cur === 'light') return false;
  return typeof matchMedia === 'function' && matchMedia('(prefers-color-scheme: dark)').matches;
}

function defaultRailOpen(): boolean {
  return typeof matchMedia === 'function' ? !matchMedia('(max-width: 860px)').matches : true;
}

const fmtTime = (sec: number): string => {
  const t = Math.max(0, Math.floor(Number.isFinite(sec) ? sec : 0));
  const h = Math.floor(t / 3600);
  const m = String(Math.floor((t % 3600) / 60)).padStart(2, '0');
  const s = String(t % 60).padStart(2, '0');
  return h > 0 ? `${String(h).padStart(2, '0')}:${m}:${s}` : `${m}:${s}`;
};

function formatMarkerLabel(marker: QualityMarker): string {
  if (marker.status === 'saved') return 'Diagnostic clip saved';
  if (marker.status === 'failed') return 'Diagnostic mark failed';
  return 'Marked for diagnostics';
}

export function App() {
  const { store, client, player, bridge } = useMemo(() => {
    const b = createHostBridge();
    const cfg = resolveSinkConfig();
    const s = new SidearStore(cfg.sessionId);
    return { store: s, client: new SidearClient(cfg, s, b), player: new WebAudioPlayer(), bridge: b };
  }, []);

  const [, setTick] = useState(0);
  const [focusMode, setFocusMode] = useState(false);
  const [railOpen, setRailOpen] = useState(defaultRailOpen);
  const [fontIdx, setFontIdx] = useState(1);
  const [isDark, setIsDark] = useState(detectDarkTheme);
  const [editingSpeaker, setEditingSpeaker] = useState<SpeakerEditTarget | null>(null);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [desktopStartTrigger, setDesktopStartTrigger] = useState(0);
  const [desktopMenu, setDesktopMenu] = useState<DesktopMenuState>(INITIAL_DESKTOP_MENU);
  const [sourceDetail, setSourceDetail] = useState<SourceDetailTarget | null>(null);
  const [telemetry, setTelemetry] = useState<TelemetrySnapshot | null>(null);
  const [dismissedLocalAlerts, setDismissedLocalAlerts] = useState<Record<string, string>>({});
  const [dismissedQualityAlerts, setDismissedQualityAlerts] = useState<Record<string, string>>({});
  const [flaggingSegs, setFlaggingSegs] = useState<ReadonlySet<string>>(() => new Set());
  const [flaggedSegs, setFlaggedSegs] = useState<ReadonlySet<string>>(() => new Set());
  const [browserPairCode, setBrowserPairCode] = useState('');
  const [browserPairing, setBrowserPairing] = useState(false);
  const [actionNotice, setActionNotice] = useState<string | null>(null);
  const [pausedScroll, setPausedScroll] = useState(false);
  const [webAudio, setWebAudio] = useState(readWebAudioPref);
  const [audioNotice, setAudioNotice] = useState<AudioNotice | null>(null);
  const [audioRetry, setAudioRetry] = useState(0);
  const scrollRef = useRef<HTMLDivElement>(null);
  const detailPopRef = useRef<HTMLDivElement>(null);
  const captionScroll = useMemo(() => new CaptionScroll(), []);
  const mutedSkipIdsRef = useRef<Set<string>>(new Set());
  const mountedRef = useRef(true);

  useEffect(() => installHoverTooltips(), []);

  useEffect(() => {
    const pop = detailPopRef.current;
    if (!pop) return;
    if (SUPPORTS_POPOVER) {
      const onToggle = (e: Event) => {
        const te = e as Event & { newState?: string };
        if (te.newState === 'closed') setSourceDetail(null);
      };
      pop.addEventListener('toggle', onToggle);
      return () => pop.removeEventListener('toggle', onToggle);
    }
    if (!sourceDetail) return;
    const onDown = (e: PointerEvent) => {
      if (!pop.contains(e.target as Node | null)) setSourceDetail(null);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setSourceDetail(null);
    };
    document.addEventListener('pointerdown', onDown);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('pointerdown', onDown);
      document.removeEventListener('keydown', onKey);
    };
  }, [sourceDetail]);

  const closeSourceDetail = useCallback(() => {
    const pop = detailPopRef.current;
    if (SUPPORTS_POPOVER && pop) {
      try {
        if (pop.matches(':popover-open')) pop.hidePopover();
      } catch { /* ignore */ }
    }
    setSourceDetail(null);
  }, []);

  const openSourceDetail = useCallback((trigger: HTMLElement, target: SourceDetailTarget) => {
    const pop = detailPopRef.current;
    setSourceDetail(target);
    if (!pop) return;
    const rect = trigger.getBoundingClientRect();
    const pad = 12;
    const width = 264;
    const left = Math.max(pad, Math.min(rect.left, window.innerWidth - width - pad));
    const preferTop = rect.bottom + 180 > window.innerHeight && rect.top > 180;
    const top = preferTop ? Math.max(pad, rect.top - 168) : Math.min(window.innerHeight - 160, rect.bottom + 8);
    pop.style.left = `${Math.round(left)}px`;
    pop.style.top = `${Math.round(top)}px`;
    if (SUPPORTS_POPOVER) {
      try {
        if (!pop.matches(':popover-open')) pop.showPopover();
      } catch { /* ignore */ }
    }
  }, []);

  const copySessionId = useCallback(() => {
    if (typeof navigator === 'undefined' || !navigator.clipboard?.writeText) return;
    void navigator.clipboard.writeText(store.sessionId).then(
      () => showToast('Session ID copied', 'success'),
      () => showToast('Could not copy session ID', 'error'),
    );
  }, [store]);

  const redeemBrowserPair = useCallback(
    (code: string) => redeemBrowserPairCode(client, code, { isMounted: () => mountedRef.current }),
    [client],
  );

  useEffect(() => {
    mountedRef.current = true;
    const unsub = store.subscribe(() => setTick(store.version));
    if (!bridge.isDesktopHost) {
      const hashCode = extractHashPairCode();
      if (hashCode) {
        store.setTransport('connecting', 'Pairing…');
        void redeemBrowserPair(hashCode).catch((err: unknown) => {
          if (!mountedRef.current) return;
          const detail = err instanceof Error && err.message
            ? `Pairing required — ${err.message}`
            : 'Pairing required — scan or enter a fresh invite link.';
          store.setTransport('auth_required', detail);
        });
      } else {
        client.start();
      }
    }
    return () => {
      mountedRef.current = false;
      unsub();
      player.dispose();
      client.stop();
      store.dispose();
    };
  }, [bridge, client, player, redeemBrowserPair, store]);

  useEffect(() => {
    setFlaggedSegs(new Set());
    setFlaggingSegs(new Set());
    setDismissedQualityAlerts({});
    setActionNotice(null);
    closeSourceDetail();
  }, [store.sessionId, closeSourceDetail]);

  useEffect(() => {
    if (typeof matchMedia !== 'function') return;
    const mq = matchMedia('(prefers-color-scheme: dark)');
    const onChange = () => { if (!document.documentElement.dataset.theme) setIsDark(mq.matches); };
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);

  const isViewer = store.isViewer;
  const canEditSpeakers = store.capabilities.editSpeakers && !isViewer;
  const canControlMedia = !store.capabilities.readOnly && !isViewer;
  const canExport = store.canExport;
  const canFlagAnomaly = store.capabilities.flagAnomaly && !isViewer;
  const healthy = store.transport.kind === 'ws' || store.transport.kind === 'sse';
  const finished = store.sessionStatus === 'finished';

  useEffect(() => {
    if (!canEditSpeakers && editingSpeaker) setEditingSpeaker(null);
  }, [canEditSpeakers, editingSpeaker]);

  useEffect(() => {
    if (isViewer || (!finished && (!healthy || store.sessionStatus !== 'running'))) return;
    let cancelled = false;
    let inFlight = false;
    const sessionIdAtStart = store.sessionId;
    let ac: AbortController | null = null;

    const poll = async () => {
      if (cancelled || inFlight) return;
      inFlight = true;
      ac = new AbortController();
      try {
        const snap = await client.fetchQuality(ac.signal);
        if (cancelled || !mountedRef.current || store.sessionId !== sessionIdAtStart) return;
        store.setQuality(snap);
      } catch {
        if (!cancelled && store.sessionId === sessionIdAtStart) store.setQuality(null);
      } finally {
        inFlight = false;
        ac = null;
      }
    };

    void poll();
    const timer = finished ? undefined : setInterval(() => {
      void poll();
    }, QUALITY_POLL_MS);

    return () => {
      cancelled = true;
      clearInterval(timer);
      ac?.abort();
    };
  }, [client, store, store.sessionId, store.sessionStatus, healthy, isViewer]);

  const stepFont = (d: number) => setFontIdx((i) => Math.min(FONT_STEPS.length - 1, Math.max(0, i + d)));
  const toggleRail = () => {
    if (focusMode) {
      setFocusMode(false);
      setRailOpen(true);
    } else {
      setRailOpen((v) => !v);
    }
  };
  const setTheme = (dark: boolean) => {
    const next = dark ? 'dark' : 'light';
    document.documentElement.dataset.theme = next;
    setIsDark(dark);
    try { localStorage.setItem('sidear:theme', next); } catch { /* ignore */ }
  };
  const toggleWebAudio = () => {
    setAudioNotice(null);
    setWebAudio((prev) => {
      const next = !prev;
      if (next) {
        player.unlock();
        if (store.activeMedia) mutedSkipIdsRef.current.add(store.activeMedia.media_id);
        for (const m of store.mediaQueue) mutedSkipIdsRef.current.add(m.media_id);
      } else {
        player.stop();
      }
      try { localStorage.setItem(AUDIO_STORAGE_KEY, next ? 'on' : 'off'); } catch { /* ignore */ }
      return next;
    });
  };
  const stopPlayback = (channel?: string) => {
    player.stop();
    setAudioNotice(null);
    const opts = channel ? { channel } : undefined;
    store.stopMedia(opts);
    if (canControlMedia) {
      void client.stopMedia(opts).catch(() => { /* local stop already applied */ });
    }
  };
  const jumpLive = () => {
    setPausedScroll(false);
    if (scrollRef.current) captionScroll.resume(scrollRef.current);
  };

  const refreshQualityNow = () => {
    if (isViewer || store.sessionStatus !== 'running') return;
    const sid = store.sessionId;
    void client.fetchQuality().then(
      (q) => {
        if (mountedRef.current && store.sessionId === sid) {
          store.setQuality(q);
        }
      },
      () => { /* Non-fatal refresh */ },
    );
  };

  const flagAnomaly = (segId: string) => {
    if (!canFlagAnomaly || flaggingSegs.has(segId)) return;
    setActionNotice(null);
    setFlaggingSegs((prev) => new Set(prev).add(segId));
    void client.flagSegmentAnomaly(segId).then(
      (marker) => {
        if (!mountedRef.current) return;
        setFlaggedSegs((prev) => new Set(prev).add(segId));
        showToast(formatMarkerLabel(marker), marker.status === 'failed' ? 'error' : 'success');
        refreshQualityNow();
      },
      (err: unknown) => {
        if (!mountedRef.current) return;
        setActionNotice(err instanceof Error ? err.message : 'Could not mark segment anomaly.');
      },
    ).finally(() => {
      if (!mountedRef.current) return;
      setFlaggingSegs((prev) => {
        const next = new Set(prev);
        next.delete(segId);
        return next;
      });
    });
  };

  const submitBrowserPair = (e: Event) => {
    e.preventDefault();
    if (bridge.isDesktopHost) return;
    const trimmed = browserPairCode.trim();
    if (!trimmed || browserPairing) return;
    setBrowserPairing(true);
    setActionNotice(null);
    void redeemBrowserPair(trimmed).then(
      ({ applied }) => {
        if (!applied || !mountedRef.current) return;
        setBrowserPairCode('');
      },
      (err: unknown) => {
        if (!mountedRef.current) return;
        setActionNotice(err instanceof Error ? err.message : 'Invalid or expired pairing code.');
      },
    ).finally(() => {
      if (mountedRef.current) setBrowserPairing(false);
    });
  };

  const activeMedia = store.activeMedia;
  const activeMediaId = activeMedia?.media_id ?? null;
  const activeMediaMime = activeMedia?.mime ?? null;
  const mediaQueueLen = store.mediaQueue.length;
  if (!activeMedia && mediaQueueLen === 0 && mutedSkipIdsRef.current.size > 0) {
    mutedSkipIdsRef.current.clear();
  }
  const skippedWhileMuted = Boolean(activeMediaId && mutedSkipIdsRef.current.has(activeMediaId));
  const shouldPlayWebAudio = Boolean(!isViewer && activeMediaId && webAudio && activeMediaMime && !skippedWhileMuted);

  useEffect(() => {
    if (!shouldPlayWebAudio || !activeMediaId || !activeMediaMime) {
      player.stop();
      return;
    }
    const cur = store.activeMedia;
    if (!cur || cur.media_id !== activeMediaId) return;
    if (isItemExpired(cur, Date.now())) {
      store.completeMedia(activeMediaId);
      return;
    }

    let url: string;
    try { url = client.mediaUrl(activeMediaId); } catch (err) {
      setAudioNotice({ kind: 'error', text: err instanceof Error ? err.message : 'Invalid media URL.' });
      return;
    }

    let cancelled = false;
    setAudioNotice(null);
    void player.play(url, { mime: activeMediaMime, sampleRate: cur.sample_rate }).then(
      () => {
        if (cancelled) return;
        setAudioNotice(null);
        store.completeMedia(activeMediaId);
      },
      (err: unknown) => {
        if (cancelled) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        if (err instanceof DOMException && err.name === 'NotAllowedError') {
          setAudioNotice({ kind: 'warn', text: 'Browser blocked autoplay — click Play now to unlock Web Audio.' });
          return;
        }
        const msg = err instanceof Error && err.message ? err.message : 'Unable to play audio stream.';
        setAudioNotice({ kind: 'error', text: `Web Audio playback error: ${msg}` });
      },
    );

    return () => {
      cancelled = true;
      player.stop();
    };
  }, [activeMediaId, activeMediaMime, shouldPlayWebAudio, audioRetry, client, player, store]);

  useEffect(() => {
    if (!activeMediaId || shouldPlayWebAudio || mediaQueueLen === 0) return;
    const delay = store.activeMedia?.text ? 2500 : 0;
    const timer = setTimeout(() => store.completeMedia(activeMediaId), delay);
    return () => clearTimeout(timer);
  }, [activeMediaId, shouldPlayWebAudio, mediaQueueLen, store]);

  useLayoutEffect(jumpLive, [store.sessionId]);
  useLayoutEffect(() => {
    if (scrollRef.current) captionScroll.follow(scrollRef.current);
  }, [store.version, focusMode, fontIdx, railOpen]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (
        e.isComposing
        || e.keyCode === 229
        || e.ctrlKey
        || e.metaKey
        || e.altKey
        || editingSpeaker
        || settingsOpen
      ) {
        return;
      }
      const el = e.target as HTMLElement | null;
      if (el?.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(el?.tagName ?? '')) return;
      if (e.key === 'Escape') {
        if (focusMode) {
          setFocusMode(false);
          e.preventDefault();
          return;
        }
        if (railOpen && typeof matchMedia === 'function' && matchMedia('(max-width: 860px)').matches) {
          setRailOpen(false);
          e.preventDefault();
          return;
        }
      }
      const k = e.key.toLowerCase();
      if (k === 'f') setFocusMode((v) => !v);
      else if (k === 'r') toggleRail();
      else if (k === '+' || k === '=') stepFont(1);
      else if (k === '-' || k === '_') stepFont(-1);
      else if (k === 'end') jumpLive();
      else return;
      e.preventDefault();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [editingSpeaker, focusMode, settingsOpen, railOpen]);

  const segments = store.segments;
  const finalSegments = segments.filter((s) => s.is_final);
  const streamingSegments = segments.filter((s) => !s.is_final);
  const faultAlerts = store.cards.filter(isFaultAlertCard);
  const rawLocalAlerts = bridge.isDesktopHost ? extractLocalCaptureAlerts(telemetry) : [];
  useEffect(() => {
    const activeIds = new Set(rawLocalAlerts.map((a) => a.id));
    setDismissedLocalAlerts((prev) => {
      const keys = Object.keys(prev);
      if (keys.every((k) => activeIds.has(k))) return prev;
      const next: Record<string, string> = {};
      for (const k of keys) {
        const val = prev[k];
        if (activeIds.has(k) && val !== undefined) next[k] = val;
      }
      return next;
    });
  }, [telemetry]);
  const localAlerts = rawLocalAlerts.filter((a) => dismissedLocalAlerts[a.id] !== `${a.kind}:${a.detail}`);

  const rawQualityAlerts = !isViewer && !finished ? extractQualityAlerts(store.quality) : [];
  useEffect(() => {
    const activeIds = new Set(rawQualityAlerts.map((a) => a.id));
    setDismissedQualityAlerts((prev) => {
      const keys = Object.keys(prev);
      if (keys.every((k) => activeIds.has(k))) return prev;
      const next: Record<string, string> = {};
      for (const k of keys) {
        const val = prev[k];
        if (activeIds.has(k) && val !== undefined) next[k] = val;
      }
      return next;
    });
  }, [store.quality]);
  const qualityAlerts = rawQualityAlerts.filter((a) => dismissedQualityAlerts[a.id] !== `${a.kind}:${a.detail}`);

  const qualityMarkers = store.quality?.markers ?? [];
  const markerBySegId = new Map<string, QualityMarker>();
  for (const m of qualityMarkers) {
    if (m.seg_id) markerBySegId.set(m.seg_id, m);
  }

  const lastFinal = finalSegments[finalSegments.length - 1];
  const liveAnnouncement = lastFinal && lastFinal.text.trim()
    ? `${store.getResolvedSpeaker(lastFinal.speaker_id).name}: ${lastFinal.text}`
    : '';
  const showRail = railOpen && !focusMode;
  const scale = FONT_STEPS[fontIdx] ?? 1;
  const isAuthRequired = store.transport.kind === 'auth_required';
  const isForbidden = store.transport.kind === 'forbidden';
  const isError = store.transport.kind === 'not_found'
    || store.transport.kind === 'error'
    || isAuthRequired
    || isForbidden;
  const useAuthenticatedExport = bridge.isDesktopHost;

  let exportMdUrl: string | null = null;
  if (canExport && store.transport.kind !== 'not_found' && !isAuthRequired && !isForbidden) {
    try { exportMdUrl = client.exportUrl('md'); } catch { exportMdUrl = null; }
  }
  const exportFile = `${store.sessionId.replace(/[^a-zA-Z0-9._-]+/g, '_') || 'session'}.md`;

  const downloadAuthenticatedExport = () => {
    setActionNotice(null);
    void client.fetchExportText('md').then(
      (md) => {
        const blob = new Blob([md], { type: 'text/markdown;charset=utf-8' });
        const href = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = href;
        link.download = exportFile;
        link.click();
        setTimeout(() => URL.revokeObjectURL(href), 1000);
      },
      (err: unknown) => {
        if (mountedRef.current) setActionNotice(err instanceof Error ? err.message : 'Export failed.');
      },
    );
  };

  const retryPlayback = () => {
    player.unlock();
    if (activeMediaId) mutedSkipIdsRef.current.delete(activeMediaId);
    setAudioNotice(null);
    setAudioRetry((n) => n + 1);
  };

  const statusTip = `${store.sessionId} · ${store.transport.detail}${isViewer ? ' · Read-only' : ''}`;
  const hasUnreadCompanion = !showRail && (store.cards.length > 0 || Boolean(activeMedia));

  const renderSourceButton = (seg: TranscriptSegment, spkName: string, spkRole: string, resolvedId: string) => {
    const spec = getAudioSourceSpec(seg.track);
    return (
      <button
        type="button"
        class="source-icon-btn"
        style={{ '--src-color': spec.color } as Record<string, string>}
        aria-label={`${spec.label} details`}
        data-tip={`${spec.label} · Click for details`}
        onClick={(e) => {
          openSourceDetail(e.currentTarget, {
            seg,
            speakerName: spkName,
            speakerRole: spkRole,
            resolvedSpeakerId: resolvedId,
          });
        }}
      >
        <spec.Icon class="inline-icon" />
      </button>
    );
  };

  const detailSpec = sourceDetail ? getAudioSourceSpec(sourceDetail.seg.track) : null;
  const detailFlagged = sourceDetail
    ? (flaggedSegs.has(sourceDetail.seg.seg_id) || Boolean(markerBySegId.get(sourceDetail.seg.seg_id)))
    : false;

  return (
    <div class={`app${focusMode ? ' is-focus' : ''}`} style={{ '--cc-scale': String(scale) } as Record<string, string>}>
      <header class="topbar">
        <div class="topbar-left">
          <span class="brand">
            <img src={faviconUrl} width="22" height="22" alt="" aria-hidden="true" />
            <strong>Sidear</strong>
          </span>
          <button
            type="button"
            class="status-dot-btn"
            aria-label={`Copy session ID ${store.sessionId}`}
            data-tip={statusTip}
            onClick={copySessionId}
          >
            <span class={`dot dot-${store.transport.kind}`} aria-hidden="true" />
          </button>
          {store.sessionStatus === 'finishing' && <span class="status-badge status-finishing">Finishing…</span>}
          {store.sessionStatus === 'finished' && <span class="status-badge status-finished">Finished</span>}
        </div>

        <div class="topbar-actions" role="toolbar" aria-label="Controls">
          <DesktopControls
            bridge={bridge}
            client={client}
            store={store}
            telemetry={telemetry}
            open={settingsOpen}
            startTrigger={desktopStartTrigger}
            view={{
              fontIdx,
              fontMaxIdx: FONT_STEPS.length - 1,
              scale,
              isDark,
              webAudio,
              isViewer,
              healthy,
              canExport,
              exportMdUrl,
              exportFile,
              useAuthenticatedExport,
              onStepFont: stepFont,
              onSetTheme: setTheme,
              onToggleWebAudio: toggleWebAudio,
              onAuthenticatedExport: downloadAuthenticatedExport,
              onCopySessionId: copySessionId,
            }}
            onTelemetry={setTelemetry}
            onOpenChange={setSettingsOpen}
            onMenuStateChange={setDesktopMenu}
          />

          {activeMedia && !isViewer && (
            <button
              type="button"
              class="btn btn-stop"
              aria-label={`Stop ${activeMedia.channel} playback`}
              data-tip={`Stop ${activeMedia.channel} playback`}
              onClick={() => stopPlayback(activeMedia.channel)}
            >
              <IconStop />
              <span>Stop voice</span>
            </button>
          )}

          <button
            type="button"
            class={`header-icon-btn${focusMode ? ' is-active' : ''}`}
            aria-pressed={focusMode}
            aria-label="Focus Mode"
            data-tip="Focus Mode (F)"
            onClick={() => setFocusMode((v) => !v)}
          >
            <IconFocus />
          </button>

          <button
            type="button"
            class={`header-icon-btn${showRail ? ' is-active' : ''}`}
            aria-label="AI Assistant"
            aria-expanded={showRail}
            data-tip="AI Assistant (R)"
            onClick={toggleRail}
          >
            <IconPanelRight />
            {hasUnreadCompanion && <span class="icon-indicator" aria-hidden="true" />}
          </button>

          <button
            type="button"
            class={`header-icon-btn${settingsOpen ? ' is-active' : ''}`}
            aria-label="Settings"
            aria-haspopup="dialog"
            aria-expanded={settingsOpen}
            data-tip="Settings"
            onClick={() => setSettingsOpen(true)}
          >
            <IconSettings />
          </button>
        </div>
      </header>

      {!healthy && (
        <div class={`banner${isError ? ' banner-error' : ''}`} role={isError ? 'alert' : 'status'}>
          <span class="banner-text">
            {isAuthRequired && <IconKey class="inline-icon" />}
            {isForbidden && <IconAlert class="inline-icon" />}
            <span>{store.transport.detail}</span>
          </span>
          <span class="banner-actions">
            {isAuthRequired && bridge.isDesktopHost ? (
              <button type="button" class="chip-btn" onClick={() => setSettingsOpen(true)}>
                Pair Desktop
              </button>
            ) : isAuthRequired ? (
              <form class="pair-inline" onSubmit={submitBrowserPair}>
                <input
                  type="password"
                  class="pair-inline-input"
                  autocomplete="off"
                  value={browserPairCode}
                  placeholder="Invite code"
                  aria-label="Invite pairing code"
                  disabled={browserPairing}
                  onInput={(e) => setBrowserPairCode(e.currentTarget.value)}
                />
                <button type="submit" class="chip-btn" disabled={browserPairing || !browserPairCode.trim()}>
                  {browserPairing ? 'Pairing…' : 'Pair'}
                </button>
              </form>
            ) : !isForbidden ? (
              <button type="button" class="chip-btn" onClick={() => client.start()}>Reconnect</button>
            ) : null}
          </span>
        </div>
      )}
      {localAlerts.map((alert) => (
        <div
          key={alert.id}
          class={`banner ${alert.kind === 'error' ? 'banner-error' : 'banner-warn'} banner-fault`}
          role={alert.kind === 'error' ? 'alert' : 'status'}
        >
          <span class="banner-text">
            <IconAlert class="inline-icon" />
            <strong>{alert.title}</strong>
            {alert.detail && <span class="banner-detail">{alert.detail}</span>}
            <span class="banner-source">{alert.source}</span>
          </span>
          <span class="banner-actions">
            <button
              type="button"
              class="chip-btn"
              aria-label={`Dismiss ${alert.title}`}
              onClick={() => setDismissedLocalAlerts((prev) => ({ ...prev, [alert.id]: `${alert.kind}:${alert.detail}` }))}
            >
              Dismiss
            </button>
          </span>
        </div>
      ))}
      {qualityAlerts.map((alert) => (
        <div
          key={alert.id}
          class={`banner ${alert.kind === 'error' ? 'banner-error' : 'banner-warn'} banner-fault`}
          role={alert.kind === 'error' ? 'alert' : 'status'}
        >
          <span class="banner-text">
            <IconAlert class="inline-icon" />
            <strong>{alert.title}</strong>
            {alert.detail && <span class="banner-detail">{alert.detail}</span>}
            <span class="banner-source">{alert.source}</span>
          </span>
          <span class="banner-actions">
            <button
              type="button"
              class="chip-btn"
              aria-label={`Dismiss ${alert.title}`}
              onClick={() => setDismissedQualityAlerts((prev) => ({ ...prev, [alert.id]: `${alert.kind}:${alert.detail}` }))}
            >
              Dismiss
            </button>
          </span>
        </div>
      ))}
      {faultAlerts.map((card) => {
        const isFaultErr = card.kind === 'error';
        const summary = card.body.trim().replace(/\s+/g, ' ');
        return (
          <div
            key={card.card_id}
            class={`banner ${isFaultErr ? 'banner-error' : 'banner-warn'} banner-fault`}
            role={isFaultErr ? 'alert' : 'status'}
          >
            <span class="banner-text">
              <IconAlert class="inline-icon" />
              <strong>{card.title}</strong>
              {summary && <span class="banner-detail">{summary}</span>}
              <span class="banner-source">{card.plugin}</span>
            </span>
            <span class="banner-actions">
              <button
                type="button"
                class="chip-btn"
                aria-label={`Dismiss ${card.title}`}
                onClick={() => store.dismissCard(card.card_id)}
              >
                Dismiss
              </button>
            </span>
          </div>
        );
      })}
      {actionNotice && (
        <div class="banner banner-error" role="alert">
          <span class="banner-text">{actionNotice}</span>
          <span class="banner-actions">
            <button type="button" class="chip-btn" onClick={() => setActionNotice(null)}>Dismiss</button>
          </span>
        </div>
      )}
      {audioNotice && webAudio && !isViewer && (
        <div class={`banner${audioNotice.kind === 'error' ? ' banner-error' : ''}`} role={audioNotice.kind === 'error' ? 'alert' : 'status'}>
          <span class="banner-text">{audioNotice.text}</span>
          <span class="banner-actions">
            {activeMedia && (
              <button type="button" class="chip-btn" onClick={retryPlayback}>
                {audioNotice.kind === 'warn' ? 'Play now' : 'Retry'}
              </button>
            )}
            <button type="button" class="chip-btn" onClick={() => setAudioNotice(null)}>Dismiss</button>
          </span>
        </div>
      )}

      <div class={`workspace${showRail ? ' has-rail' : ''}`}>
        <main class="stage">
          {!isViewer && (healthy || finished) && store.quality && Object.keys(store.quality.tracks).length > 0 && (
            <aside class="track-progress tabular" aria-label={finished ? 'Session quality report' : 'Caption progress'}>
              {Object.entries(store.quality.tracks).sort(([a], [b]) => a.localeCompare(b)).map(([track, stats]) => (
                <div key={track} class={!finished && (stats.stalled || (stats.last_audio_age_sec ?? 0) > 5) ? 'text-err' : ''}>
                  <strong>{track.toUpperCase()}</strong> {describeTrack(stats, finished)}
                </div>
              ))}
            </aside>
          )}
          <div
            ref={scrollRef}
            class="scroll-area"
            onScroll={(e) => setPausedScroll(captionScroll.onScroll(e.currentTarget))}
          >
            {segments.length === 0 ? (
              <div class="empty-box">
                <span class="empty-emblem" aria-hidden="true">
                  <IconWaves />
                </span>
                <p class="empty-title">
                  {isAuthRequired
                    ? 'Pairing required'
                    : isForbidden
                      ? 'Access denied'
                      : store.transport.kind === 'not_found'
                        ? 'Session unavailable'
                        : store.sessionStatus === 'finished'
                          ? 'Session finished'
                          : bridge.isDesktopHost && !desktopMenu.running
                            ? 'Ready to capture'
                            : 'Listening for captions'}
                </p>
                <p class="empty-sub muted">{store.transport.detail}</p>
                {bridge.isDesktopHost && desktopMenu.canStart && !isAuthRequired && (
                  <button
                    type="button"
                    class="btn btn-primary empty-cta"
                    onClick={() => setDesktopStartTrigger((n) => n + 1)}
                  >
                    <IconPlay />
                    <span>Start capture</span>
                  </button>
                )}
                {isAuthRequired && bridge.isDesktopHost && (
                  <button
                    type="button"
                    class="btn btn-primary empty-cta"
                    onClick={() => setSettingsOpen(true)}
                  >
                    <IconKey />
                    <span>Pair Desktop</span>
                  </button>
                )}
              </div>
            ) : (
              <div class="turns" role="log" aria-label="Live captions">
                {finalSegments.map((seg, i) => {
                  const spk = store.getResolvedSpeaker(seg.speaker_id);
                  const prev = finalSegments[i - 1];
                  const grouped = Boolean(prev && prev.track === seg.track && store.resolveSpeakerId(prev.speaker_id) === spk.speaker_id);
                  const segMarker = markerBySegId.get(seg.seg_id);
                  const isFlagged = flaggedSegs.has(seg.seg_id) || Boolean(segMarker);
                  const isFlagging = flaggingSegs.has(seg.seg_id);
                  const hasSegActions = canEditSpeakers || canFlagAnomaly;
                  const flagTitle = segMarker
                    ? `Diagnostic marker ${segMarker.status}${segMarker.error ? `: ${segMarker.error}` : ''}`
                    : isFlagged
                      ? 'Marked for diagnostics'
                      : 'Flag audio or transcription issue';
                  return (
                    <article key={seg.seg_id} class={`turn${grouped ? ' turn-cont' : ''}`} style={{ '--spk': spk.color } as Record<string, string>}>
                      {!grouped && (
                        <header class="turn-head">
                          {renderSourceButton(seg, spk.name, spk.role ?? '', spk.speaker_id)}
                          {!canEditSpeakers ? (
                            <span class="speaker-label speaker-label-readonly">
                              <span class="spk-name">{spk.name}</span>
                            </span>
                          ) : (
                            <button
                              type="button"
                              class="speaker-label"
                              data-tip="Rename or edit speaker"
                              onClick={() => setEditingSpeaker({ speakerId: spk.speaker_id, segId: seg.seg_id, segText: seg.text, initialFocus: 'speaker' })}
                            >
                              <span class="spk-name">{spk.name}</span>
                            </button>
                          )}
                          <time class="turn-time tabular">{fmtTime(seg.t_session ?? seg.t_start)}</time>
                        </header>
                      )}
                      <div class="seg-row">
                        <p class="seg-final">{seg.text}</p>
                        {hasSegActions && (
                          <span class="seg-actions">
                            {canEditSpeakers && (
                              <button
                                type="button"
                                class="seg-action"
                                aria-label={`Reassign speaker for sentence by ${spk.name}`}
                                data-tip="Reassign speaker"
                                onClick={() => setEditingSpeaker({ speakerId: spk.speaker_id, segId: seg.seg_id, segText: seg.text, initialFocus: 'segment' })}
                              >
                                <IconUserSwitch class="inline-icon" />
                              </button>
                            )}
                            {canFlagAnomaly && (
                              <button
                                type="button"
                                class={`seg-action${isFlagged ? ' seg-action-flagged' : ''}`}
                                disabled={isFlagging}
                                aria-label={isFlagged ? `Segment by ${spk.name} flagged for diagnostics` : `Flag issue for sentence by ${spk.name}`}
                                data-tip={flagTitle}
                                onClick={() => flagAnomaly(seg.seg_id)}
                              >
                                {isFlagged ? <IconCheck class="inline-icon" /> : <IconFlag class="inline-icon" />}
                              </button>
                            )}
                          </span>
                        )}
                      </div>
                    </article>
                  );
                })}

                {streamingSegments.length > 0 && (
                  <div class="streaming-group" aria-label="In-progress captions">
                    {streamingSegments.map((seg) => {
                      const spk = store.getResolvedSpeaker(seg.speaker_id);
                      const spec = getAudioSourceSpec(seg.track);
                      return (
                        <article
                          key={seg.seg_id}
                          class="streaming-bar"
                          style={{ '--spk': spk.color, '--src-color': spec.color } as Record<string, string>}
                        >
                          <div class="streaming-head">
                            {renderSourceButton(seg, spk.name, spk.role ?? '', spk.speaker_id)}
                            <span class="streaming-speaker">{spk.name}</span>
                            <time class="turn-time tabular">{fmtTime(seg.t_session ?? seg.t_start)}</time>
                          </div>
                          <p class="seg-delta">
                            {seg.text}
                            <span class="live-caret" aria-hidden="true" />
                          </p>
                        </article>
                      );
                    })}
                  </div>
                )}
              </div>
            )}
          </div>
          {pausedScroll && (
            <button type="button" class="jump-live" onClick={jumpLive}>
              <IconArrowDown class="inline-icon" />
              <span>Back to live</span>
            </button>
          )}
          <div class="sr-only" aria-live="polite" aria-atomic="true">{liveAnnouncement}</div>
        </main>
        {showRail && (
          <>
            <div class="rail-backdrop" aria-hidden="true" onClick={() => setRailOpen(false)} />
            <CompanionRail
              store={store}
              client={client}
              webAudio={webAudio}
              onStopMedia={stopPlayback}
              onClose={() => setRailOpen(false)}
            />
          </>
        )}
      </div>

      <div
        ref={detailPopRef}
        class={`source-detail-pop${!SUPPORTS_POPOVER && sourceDetail ? ' is-open' : ''}${SUPPORTS_POPOVER ? '' : ' ui-popover-fallback'}`}
        {...(SUPPORTS_POPOVER ? { popover: 'auto' } : {})}
      >
        {sourceDetail && detailSpec && (
          <div class="source-detail-body">
            <div class="source-detail-head">
              <span class="source-detail-badge" style={{ '--src-color': detailSpec.color } as Record<string, string>}>
                <detailSpec.Icon class="inline-icon" />
                <strong>{detailSpec.label}</strong>
              </span>
              <code class="seg-id-badge">{sourceDetail.seg.track || 'audio'}</code>
            </div>
            <dl class="detail-kv">
              <div class="detail-kv-row">
                <dt>Speaker</dt>
                <dd>
                  {sourceDetail.speakerName}
                  {sourceDetail.speakerRole ? ` · ${sourceDetail.speakerRole}` : ''}
                </dd>
              </div>
              <div class="detail-kv-row">
                <dt>Track ID</dt>
                <dd><code>{sourceDetail.resolvedSpeakerId}</code></dd>
              </div>
              <div class="detail-kv-row">
                <dt>Time</dt>
                <dd class="tabular">{fmtTime(sourceDetail.seg.t_session ?? sourceDetail.seg.t_start)} · <code>{sourceDetail.seg.seg_id}</code></dd>
              </div>
            </dl>
            {(canEditSpeakers || canFlagAnomaly) && (
              <div class="source-detail-actions">
                {canEditSpeakers && (
                  <button
                    type="button"
                    class="btn btn-sm"
                    onClick={() => {
                      const target = sourceDetail;
                      closeSourceDetail();
                      setEditingSpeaker({
                        speakerId: target.resolvedSpeakerId,
                        segId: target.seg.seg_id,
                        segText: target.seg.text,
                        initialFocus: 'segment',
                      });
                    }}
                  >
                    <IconUserSwitch class="inline-icon" />
                    <span>Reassign</span>
                  </button>
                )}
                {canFlagAnomaly && (
                  <button
                    type="button"
                    class="btn btn-sm"
                    disabled={flaggingSegs.has(sourceDetail.seg.seg_id)}
                    onClick={() => {
                      const id = sourceDetail.seg.seg_id;
                      closeSourceDetail();
                      flagAnomaly(id);
                    }}
                  >
                    {detailFlagged ? <IconCheck class="inline-icon" /> : <IconFlag class="inline-icon" />}
                    <span>{detailFlagged ? 'Flagged' : 'Flag issue'}</span>
                  </button>
                )}
              </div>
            )}
          </div>
        )}
      </div>

      {editingSpeaker && canEditSpeakers && (
        <SpeakerDialog
          key={`${editingSpeaker.speakerId}:${editingSpeaker.segId ?? ''}:${editingSpeaker.initialFocus ?? ''}`}
          speakerId={editingSpeaker.speakerId}
          segId={editingSpeaker.segId}
          segText={editingSpeaker.segText}
          initialFocus={editingSpeaker.initialFocus}
          store={store}
          client={client}
          onClose={() => setEditingSpeaker(null)}
        />
      )}
    </div>
  );
}

render(<App />, document.getElementById('app')!);
