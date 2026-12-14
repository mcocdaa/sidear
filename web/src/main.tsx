import './styles.css';
import { render } from 'preact';
import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import { WebAudioPlayer } from './audioPlayer.ts';
import { SidearClient, extractHashPairCode, resolveSinkConfig } from './client.ts';
import { CompanionRail } from './CompanionRail.tsx';
import { DesktopControls } from './DesktopControls.tsx';
import { HelpDialog } from './HelpDialog.tsx';
import faviconUrl from './favicon.svg';
import { createHostBridge, extractLocalCaptureAlerts, type TelemetrySnapshot } from './hostBridge.ts';
import {
  IconAlert,
  IconArrowDown,
  IconCheck,
  IconDownload,
  IconFlag,
  IconFocus,
  IconHelp,
  IconKey,
  IconMinus,
  IconMoon,
  IconPanelRight,
  IconPlus,
  IconStop,
  IconSun,
  IconUserSwitch,
  IconVolumeOff,
  IconVolumeOn,
} from './icons.tsx';
import { SpeakerDialog } from './SpeakerDialog.tsx';
import {
  SidearStore,
  extractQualityAlerts,
  isFaultAlertCard,
  isItemExpired,
  type QualityMarker,
} from './store.ts';

const FONT_STEPS = [0.85, 1, 1.15, 1.35, 1.6, 1.9] as const;
const AUDIO_STORAGE_KEY = 'sidear:web-audio';
const QUALITY_POLL_MS = 2000;

type AudioNotice = { kind: 'warn' | 'error'; text: string };
type SpeakerEditTarget = {
  speakerId: string;
  segId?: string;
  segText?: string;
  initialFocus?: 'segment' | 'speaker';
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
  if (marker.status === 'saved') return 'Marker saved';
  if (marker.status === 'failed') return 'Marker failed';
  return 'Marker pending…';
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
  const [helpOpen, setHelpOpen] = useState(false);
  const [desktopDialogOpen, setDesktopDialogOpen] = useState(false);
  const [desktopOpenTrigger, setDesktopOpenTrigger] = useState(0);
  const [telemetry, setTelemetry] = useState<TelemetrySnapshot | null>(null);
  const [dismissedLocalAlerts, setDismissedLocalAlerts] = useState<Record<string, string>>({});
  const [dismissedQualityAlerts, setDismissedQualityAlerts] = useState<Record<string, string>>({});
  const [flaggingSegs, setFlaggingSegs] = useState<ReadonlySet<string>>(() => new Set());
  const [flaggedSegs, setFlaggedSegs] = useState<ReadonlySet<string>>(() => new Set());
  const [markingGeneral, setMarkingGeneral] = useState(false);
  const [lastMarker, setLastMarker] = useState<QualityMarker | null>(null);
  const [browserPairCode, setBrowserPairCode] = useState('');
  const [browserPairing, setBrowserPairing] = useState(false);
  const [actionNotice, setActionNotice] = useState<string | null>(null);
  const [pausedScroll, setPausedScroll] = useState(false);
  const [webAudio, setWebAudio] = useState(readWebAudioPref);
  const [audioNotice, setAudioNotice] = useState<AudioNotice | null>(null);
  const [audioRetry, setAudioRetry] = useState(0);
  const scrollRef = useRef<HTMLDivElement>(null);
  const mutedSkipIdsRef = useRef<Set<string>>(new Set());
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    const unsub = store.subscribe(() => setTick(store.version));
    if (!bridge.isDesktopHost) {
      const hashCode = extractHashPairCode();
      if (hashCode) {
        store.setTransport('connecting', 'Pairing…');
        void client.pairBrowser(hashCode).then(
          (paired) => {
            if (!mountedRef.current) return;
            if (paired.session_id) {
              client.reconfigure({ sessionId: paired.session_id });
            } else {
              client.start();
            }
          },
          (err: unknown) => {
            if (!mountedRef.current) return;
            const detail = err instanceof Error && err.message
              ? `Pairing required — ${err.message}`
              : 'Pairing required — scan or enter a fresh invite link.';
            store.setTransport('auth_required', detail);
          },
        );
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
  }, [bridge, client, player, store]);

  useEffect(() => {
    setFlaggedSegs(new Set());
    setFlaggingSegs(new Set());
    setLastMarker(null);
    setDismissedQualityAlerts({});
    setActionNotice(null);
  }, [store.sessionId]);

  useEffect(() => {
    if (typeof matchMedia !== 'function') return;
    const mq = matchMedia('(prefers-color-scheme: dark)');
    const onChange = () => { if (!document.documentElement.dataset.theme) setIsDark(mq.matches); };
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);

  const isViewer = store.isViewer;
  const readOnly = store.capabilities.readOnly || isViewer;
  const canExport = store.canExport;
  const canFlagAnomaly = store.capabilities.diagnostics && !isViewer;
  const healthy = store.transport.kind === 'ws' || store.transport.kind === 'sse';

  useEffect(() => {
    if (!healthy || store.sessionStatus !== 'running' || readOnly || isViewer) return;
    let cancelled = false;
    let inFlight = false;
    let legacyMissing = false;
    const sessionIdAtStart = store.sessionId;
    let ac: AbortController | null = null;

    const poll = async () => {
      if (cancelled || inFlight || legacyMissing) return;
      inFlight = true;
      ac = new AbortController();
      try {
        const snap = await client.fetchQuality(ac.signal);
        if (cancelled || !mountedRef.current || store.sessionId !== sessionIdAtStart) return;
        if (snap === null) {
          legacyMissing = true;
          return;
        }
        store.setQuality(snap);
      } catch {
        /* Ignore transient quality poll failures */
      } finally {
        inFlight = false;
        ac = null;
      }
    };

    void poll();
    const timer = setInterval(() => {
      if (!legacyMissing) void poll();
    }, QUALITY_POLL_MS);

    return () => {
      cancelled = true;
      clearInterval(timer);
      ac?.abort();
    };
  }, [client, store, store.sessionId, store.sessionStatus, healthy, readOnly, isViewer]);

  const stepFont = (d: number) => setFontIdx((i) => Math.min(FONT_STEPS.length - 1, Math.max(0, i + d)));
  const toggleRail = () => {
    if (focusMode) {
      setFocusMode(false);
      setRailOpen(true);
    } else {
      setRailOpen((v) => !v);
    }
  };
  const toggleTheme = () => {
    const next = isDark ? 'light' : 'dark';
    document.documentElement.dataset.theme = next;
    setIsDark(next === 'dark');
    try { localStorage.setItem('sidear:theme', next); } catch { /* ignore */ }
  };
  const toggleWebAudio = () => {
    setAudioNotice(null);
    setWebAudio((prev) => {
      const next = !prev;
      if (next) {
        player.unlock();
        // Never retroactively blast pre-existing utterances that arrived while muted.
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
    if (!readOnly) {
      void client.stopMedia(opts).catch(() => { /* local stop already applied */ });
    }
  };
  const jumpLive = () => {
    setPausedScroll(false);
    if (scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
  };

  const refreshQualityNow = () => {
    if (readOnly || isViewer || store.sessionStatus !== 'running') return;
    const sid = store.sessionId;
    void client.fetchQuality().then(
      (q) => {
        if (mountedRef.current && store.sessionId === sid && q) {
          store.setQuality(q);
        }
      },
      () => { /* Non-fatal refresh */ },
    );
  };

  const flagAnomaly = (segId?: string) => {
    if (!canFlagAnomaly) return;
    if (segId !== undefined) {
      if (flaggingSegs.has(segId)) return;
      setActionNotice(null);
      setFlaggingSegs((prev) => new Set(prev).add(segId));
      void client.flagSegmentAnomaly(segId).then(
        (marker) => {
          if (!mountedRef.current) return;
          setFlaggedSegs((prev) => new Set(prev).add(segId));
          setLastMarker(marker);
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
      return;
    }

    if (markingGeneral) return;
    setActionNotice(null);
    setMarkingGeneral(true);
    void client.flagSegmentAnomaly().then(
      (marker) => {
        if (!mountedRef.current) return;
        setLastMarker(marker);
        refreshQualityNow();
      },
      (err: unknown) => {
        if (!mountedRef.current) return;
        setActionNotice(err instanceof Error ? err.message : 'Could not mark diagnostic issue.');
      },
    ).finally(() => {
      if (mountedRef.current) setMarkingGeneral(false);
    });
  };

  const submitBrowserPair = (e: Event) => {
    e.preventDefault();
    const trimmed = browserPairCode.trim();
    if (!trimmed || browserPairing) return;
    setBrowserPairing(true);
    setActionNotice(null);
    void client.pairBrowser(trimmed).then(
      (paired) => {
        if (!mountedRef.current) return;
        setBrowserPairCode('');
        if (paired.session_id) {
          client.reconfigure({ sessionId: paired.session_id });
        } else {
          client.start();
        }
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

  useEffect(() => {
    if (!pausedScroll && scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
  }, [store.version, focusMode, fontIdx]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (
        e.isComposing
        || e.keyCode === 229
        || e.ctrlKey
        || e.metaKey
        || e.altKey
        || editingSpeaker
        || helpOpen
        || desktopDialogOpen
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
  }, [editingSpeaker, focusMode, helpOpen, desktopDialogOpen, railOpen]);

  const segments = store.segments;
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

  const rawQualityAlerts = !isViewer ? extractQualityAlerts(store.quality) : [];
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
  const latestMarker: QualityMarker | null = (() => {
    if (lastMarker) {
      const matched = qualityMarkers.find((m) => m.marker_id === lastMarker.marker_id);
      return matched ?? lastMarker;
    }
    return qualityMarkers.length > 0 ? (qualityMarkers[qualityMarkers.length - 1] ?? null) : null;
  })();

  const markerBySegId = new Map<string, QualityMarker>();
  for (const m of qualityMarkers) {
    if (m.seg_id) markerBySegId.set(m.seg_id, m);
  }

  const lastFinal = segments.findLast((s) => s.is_final && s.text.trim());
  const liveAnnouncement = lastFinal ? `${store.getResolvedSpeaker(lastFinal.speaker_id).name}: ${lastFinal.text}` : '';
  const showRail = railOpen && !focusMode;
  const scale = FONT_STEPS[fontIdx] ?? 1;
  const isAuthRequired = store.transport.kind === 'auth_required';
  const isForbidden = store.transport.kind === 'forbidden';
  const isError = store.transport.kind === 'not_found'
    || store.transport.kind === 'error'
    || isAuthRequired
    || isForbidden;
  const hasAuthToken = Boolean(client.getConfig().authToken);
  const useAuthenticatedExport = bridge.isDesktopHost || hasAuthToken;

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

  return (
    <div class={`app${focusMode ? ' is-focus' : ''}`} style={{ '--cc-scale': String(scale) } as Record<string, string>}>
      <header class="topbar">
        <div class="topbar-group topbar-left">
          <span class="brand">
            <img src={faviconUrl} width="20" height="20" alt="" aria-hidden="true" />
            <strong>Sidear</strong>
          </span>
          <span class="session-pill" title={`${store.sessionId} — ${store.transport.detail} (seq ${store.lastSeq})`}>
            <span class={`dot dot-${store.transport.kind}`} aria-hidden="true" />
            <span class="session-id">{store.sessionId}</span>
          </span>
          {isViewer && <span class="status-badge status-readonly">Read-only</span>}
          {store.sessionStatus === 'finishing' && <span class="status-badge status-finishing">Finishing…</span>}
          {store.sessionStatus === 'finished' && <span class="status-badge status-finished">Finished</span>}
          {latestMarker && !isViewer && (
            <span
              class={`status-badge status-marker-${latestMarker.status}`}
              role="status"
              title={latestMarker.error
                ? `${latestMarker.reason}: ${latestMarker.error}`
                : `${latestMarker.reason} (${latestMarker.status})`}
            >
              {formatMarkerLabel(latestMarker)}
            </span>
          )}
          {bridge.isDesktopHost && (
            <DesktopControls
              bridge={bridge}
              client={client}
              store={store}
              telemetry={telemetry}
              openTrigger={desktopOpenTrigger}
              onTelemetry={setTelemetry}
              onDialogOpenChange={setDesktopDialogOpen}
            />
          )}
        </div>
        <div class="topbar-controls" role="toolbar" aria-label="Controls">
          <div class="topbar-controls-inner">
            <div class="font-group">
              <button type="button" class="icon-btn" aria-label="Smaller text" title="Smaller text (-)" disabled={fontIdx === 0} onClick={() => stepFont(-1)}>
                <IconMinus />
              </button>
              <span class="tabular font-readout">{Math.round(scale * 100)}%</span>
              <button type="button" class="icon-btn" aria-label="Larger text" title="Larger text (+)" disabled={fontIdx === FONT_STEPS.length - 1} onClick={() => stepFont(1)}>
                <IconPlus />
              </button>
            </div>
            {canFlagAnomaly && (
              <button
                type="button"
                class="btn"
                disabled={markingGeneral}
                aria-label="Mark diagnostic issue"
                title="Save a diagnostic audio clip for the current moment"
                onClick={() => flagAnomaly()}
              >
                <IconFlag />
                <span class="btn-label">{markingGeneral ? 'Marking…' : 'Mark issue'}</span>
              </button>
            )}
            {!isViewer && (
              <button
                type="button"
                class={`btn${webAudio ? ' btn-primary' : ''}`}
                aria-pressed={webAudio}
                aria-label={webAudio ? 'Mute Web Audio' : 'Enable Web Audio'}
                title={webAudio
                  ? 'Web Audio ON — mute if a host loopback sidecar is active'
                  : 'Web Audio muted (safe default with host loopback sidecar) — click to enable'}
                onClick={toggleWebAudio}
              >
                {webAudio ? <IconVolumeOn /> : <IconVolumeOff />}
                <span class="btn-label">Web Audio</span>
              </button>
            )}
            {activeMedia && !isViewer && (
              <button
                type="button"
                class="btn btn-stop"
                aria-label={`Stop ${activeMedia.channel} playback`}
                title={`Stop ${activeMedia.channel} playback`}
                onClick={() => stopPlayback(activeMedia.channel)}
              >
                <IconStop />
                <span class="btn-label">Stop</span>
              </button>
            )}
            <button
              type="button"
              class={`btn${focusMode ? ' btn-primary' : ''}`}
              aria-pressed={focusMode}
              aria-label="CC Focus Mode"
              title="CC Focus Mode (F, Esc to exit)"
              onClick={() => setFocusMode((v) => !v)}
            >
              <IconFocus />
              <span class="btn-label">CC Focus</span>
            </button>
            {canExport && (
              exportMdUrl && !useAuthenticatedExport ? (
                <a
                  class="btn"
                  href={exportMdUrl}
                  download={exportFile}
                  aria-label="Export Markdown"
                  title="Export session as Markdown"
                >
                  <IconDownload />
                  <span class="btn-label">Export</span>
                </a>
              ) : exportMdUrl ? (
                <button
                  type="button"
                  class="btn"
                  aria-label="Export Markdown"
                  title="Export session as Markdown"
                  onClick={downloadAuthenticatedExport}
                >
                  <IconDownload />
                  <span class="btn-label">Export</span>
                </button>
              ) : (
                <button type="button" class="btn" disabled aria-label="Export Markdown" title="Export unavailable">
                  <IconDownload />
                  <span class="btn-label">Export</span>
                </button>
              )
            )}
            <button type="button" class="icon-btn" aria-label="Toggle companion rail" aria-expanded={showRail} title="Companion Rail (R)" onClick={toggleRail}>
              <IconPanelRight />
            </button>
            <button
              type="button"
              class="icon-btn"
              aria-label={isDark ? 'Switch to light theme' : 'Switch to dark theme'}
              title={isDark ? 'Switch to light theme' : 'Switch to dark theme'}
              onClick={toggleTheme}
            >
              {isDark ? <IconSun /> : <IconMoon />}
            </button>
            <button type="button" class="btn" aria-label="Help" aria-haspopup="dialog" title="Session help" onClick={() => setHelpOpen(true)}>
              <IconHelp /><span class="btn-label">Help</span>
            </button>
          </div>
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
              <button type="button" class="chip-btn" onClick={() => setDesktopOpenTrigger((n) => n + 1)}>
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
          <div
            ref={scrollRef}
            class="scroll-area"
            onScroll={(e) => setPausedScroll(e.currentTarget.scrollHeight - e.currentTarget.scrollTop - e.currentTarget.clientHeight > 48)}
          >
            {segments.length === 0 ? (
              <div class="empty-box">
                <p class="empty-title">
                  {isAuthRequired
                    ? 'Pairing required'
                    : isForbidden
                      ? 'Access denied'
                      : store.transport.kind === 'not_found'
                        ? 'Session unavailable'
                        : store.sessionStatus === 'finished'
                          ? 'Session finished'
                          : 'Listening for captions'}
                </p>
                <p class="muted">Session <code>{store.sessionId}</code> · {store.transport.detail}</p>
              </div>
            ) : (
              <div class="turns" role="log" aria-label="Live captions">
                {segments.map((seg, i) => {
                  const spk = store.getResolvedSpeaker(seg.speaker_id);
                  const prev = segments[i - 1];
                  const grouped = Boolean(prev && prev.track === seg.track && store.resolveSpeakerId(prev.speaker_id) === spk.speaker_id);
                  const segMarker = markerBySegId.get(seg.seg_id);
                  const isFlagged = flaggedSegs.has(seg.seg_id) || Boolean(segMarker);
                  const isFlagging = flaggingSegs.has(seg.seg_id);
                  const hasSegActions = !readOnly || canFlagAnomaly;
                  const flagTitle = segMarker
                    ? `Diagnostic marker ${segMarker.status}${segMarker.error ? `: ${segMarker.error}` : ''}`
                    : isFlagged
                      ? 'Marked for diagnostics (pending)'
                      : 'Flag audio or transcription anomaly';
                  return (
                    <article key={seg.seg_id} class={`turn${grouped ? ' turn-cont' : ''}`} style={{ '--spk': spk.color } as Record<string, string>}>
                      {!grouped && (
                        <header class="turn-head">
                          {readOnly ? (
                            <span class="speaker-pill speaker-pill-readonly">
                              <span class="spk-dot" aria-hidden="true" />
                              <span>{spk.name}</span>
                              {spk.role && <span class="spk-role">{spk.role}</span>}
                            </span>
                          ) : (
                            <button
                              type="button"
                              class="speaker-pill"
                              onClick={() => setEditingSpeaker({ speakerId: spk.speaker_id, segId: seg.seg_id, segText: seg.text, initialFocus: 'speaker' })}
                            >
                              <span class="spk-dot" aria-hidden="true" />
                              <span>{spk.name}</span>
                              {spk.role && <span class="spk-role">{spk.role}</span>}
                            </button>
                          )}
                          {seg.track && <span class="track-badge">{seg.track}</span>}
                          <time class="turn-time tabular">{fmtTime(seg.t_session ?? seg.t_start)}</time>
                        </header>
                      )}
                      <div class="seg-row">
                        <p class={seg.is_final ? 'seg-final' : 'seg-delta'}>
                          {seg.text}
                          {!seg.is_final && <span class="live-caret" aria-hidden="true" />}
                        </p>
                        {hasSegActions && (
                          <span class="seg-actions">
                            {!readOnly && (
                              <button
                                type="button"
                                class="seg-action"
                                aria-label={`Reassign speaker for sentence by ${spk.name}`}
                                title="Reassign speaker for this sentence"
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
                                aria-label={isFlagged ? `Segment by ${spk.name} flagged for diagnostics` : `Flag anomaly for sentence by ${spk.name}`}
                                title={flagTitle}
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

      {helpOpen && <HelpDialog client={client} connected={healthy} onClose={() => setHelpOpen(false)} />}
      {editingSpeaker && !readOnly && (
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
