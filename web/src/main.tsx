import './styles.css';
import { render } from 'preact';
import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import { WebAudioPlayer } from './audioPlayer.ts';
import { SidearClient, resolveSinkConfig } from './client.ts';
import { CompanionRail } from './CompanionRail.tsx';
import { HelpDialog } from './HelpDialog.tsx';
import faviconUrl from './favicon.svg';
import {
  IconAlert,
  IconArrowDown,
  IconDownload,
  IconFocus,
  IconHelp,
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
import { SidearStore, isFaultAlertCard, isItemExpired } from './store.ts';

const FONT_STEPS = [0.85, 1, 1.15, 1.35, 1.6, 1.9] as const;
const AUDIO_STORAGE_KEY = 'sidear:web-audio';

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

export function App() {
  const { store, client, player } = useMemo(() => {
    const cfg = resolveSinkConfig();
    const s = new SidearStore(cfg.sessionId);
    return { store: s, client: new SidearClient(cfg, s), player: new WebAudioPlayer() };
  }, []);

  const [, setTick] = useState(0);
  const [focusMode, setFocusMode] = useState(false);
  const [railOpen, setRailOpen] = useState(defaultRailOpen);
  const [fontIdx, setFontIdx] = useState(1);
  const [isDark, setIsDark] = useState(detectDarkTheme);
  const [editingSpeaker, setEditingSpeaker] = useState<SpeakerEditTarget | null>(null);
  const [helpOpen, setHelpOpen] = useState(false);
  const [pausedScroll, setPausedScroll] = useState(false);
  const [webAudio, setWebAudio] = useState(readWebAudioPref);
  const [audioNotice, setAudioNotice] = useState<AudioNotice | null>(null);
  const [audioRetry, setAudioRetry] = useState(0);
  const scrollRef = useRef<HTMLDivElement>(null);
  const mutedSkipIdsRef = useRef<Set<string>>(new Set());

  useEffect(() => {
    const unsub = store.subscribe(() => setTick(store.version));
    client.start();
    return () => {
      unsub();
      player.dispose();
      client.stop();
      store.dispose();
    };
  }, [client, player, store]);

  useEffect(() => {
    if (typeof matchMedia !== 'function') return;
    const mq = matchMedia('(prefers-color-scheme: dark)');
    const onChange = () => { if (!document.documentElement.dataset.theme) setIsDark(mq.matches); };
    mq.addEventListener('change', onChange);
    return () => mq.removeEventListener('change', onChange);
  }, []);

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
    void client.stopMedia(opts).catch(() => { /* local stop already applied */ });
  };
  const jumpLive = () => {
    setPausedScroll(false);
    if (scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
  };

  const activeMedia = store.activeMedia;
  const activeMediaId = activeMedia?.media_id ?? null;
  const activeMediaMime = activeMedia?.mime ?? null;
  const mediaQueueLen = store.mediaQueue.length;
  if (!activeMedia && mediaQueueLen === 0 && mutedSkipIdsRef.current.size > 0) {
    mutedSkipIdsRef.current.clear();
  }
  const skippedWhileMuted = Boolean(activeMediaId && mutedSkipIdsRef.current.has(activeMediaId));
  const shouldPlayWebAudio = Boolean(activeMediaId && webAudio && activeMediaMime && !skippedWhileMuted);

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
      if (e.isComposing || e.keyCode === 229 || e.ctrlKey || e.metaKey || e.altKey || editingSpeaker || helpOpen) return;
      const el = e.target as HTMLElement | null;
      if (el?.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(el?.tagName ?? '')) return;
      if (e.key === 'Escape' && focusMode) {
        setFocusMode(false);
        e.preventDefault();
        return;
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
  }, [editingSpeaker, focusMode, helpOpen]);

  const segments = store.segments;
  const faultAlerts = store.cards.filter(isFaultAlertCard);
  const lastFinal = segments.findLast((s) => s.is_final && s.text.trim());
  const liveAnnouncement = lastFinal ? `${store.getResolvedSpeaker(lastFinal.speaker_id).name}: ${lastFinal.text}` : '';
  const showRail = railOpen && !focusMode;
  const scale = FONT_STEPS[fontIdx] ?? 1;
  const healthy = store.transport.kind === 'ws' || store.transport.kind === 'sse';
  const isError = store.transport.kind === 'not_found' || store.transport.kind === 'error';

  let exportMdUrl: string | null = null;
  if (store.transport.kind !== 'not_found') {
    try { exportMdUrl = client.exportUrl('md'); } catch { exportMdUrl = null; }
  }
  const exportFile = `${store.sessionId.replace(/[^a-zA-Z0-9._-]+/g, '_') || 'session'}.md`;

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
        </div>
        <div class="topbar-group topbar-controls" role="toolbar" aria-label="Controls">
          <div class="font-group">
            <button type="button" class="icon-btn" aria-label="Smaller text" title="Smaller text (-)" disabled={fontIdx === 0} onClick={() => stepFont(-1)}>
              <IconMinus />
            </button>
            <span class="tabular font-readout">{Math.round(scale * 100)}%</span>
            <button type="button" class="icon-btn" aria-label="Larger text" title="Larger text (+)" disabled={fontIdx === FONT_STEPS.length - 1} onClick={() => stepFont(1)}>
              <IconPlus />
            </button>
          </div>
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
          {activeMedia && (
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
          {exportMdUrl ? (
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
          ) : (
            <button type="button" class="btn" disabled aria-label="Export Markdown" title="Export unavailable">
              <IconDownload />
              <span class="btn-label">Export</span>
            </button>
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
      </header>

      {!healthy && (
        <div class={`banner${isError ? ' banner-error' : ''}`} role={isError ? 'alert' : 'status'}>
          <span>{store.transport.detail}</span>
          <button type="button" class="chip-btn" onClick={() => client.start()}>Reconnect</button>
        </div>
      )}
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
      {audioNotice && webAudio && (
        <div class={`banner${audioNotice.kind === 'error' ? ' banner-error' : ''}`} role={audioNotice.kind === 'error' ? 'alert' : 'status'}>
          <span>{audioNotice.text}</span>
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
                <p class="empty-title">{store.transport.kind === 'not_found' ? 'Session unavailable' : 'Listening for captions'}</p>
                <p class="muted">Session <code>{store.sessionId}</code> · {store.transport.detail}</p>
              </div>
            ) : (
              <div class="turns" role="log" aria-label="Live captions">
                {segments.map((seg, i) => {
                  const spk = store.getResolvedSpeaker(seg.speaker_id);
                  const prev = segments[i - 1];
                  const grouped = Boolean(prev && prev.track === seg.track && store.resolveSpeakerId(prev.speaker_id) === spk.speaker_id);
                  return (
                    <article key={seg.seg_id} class={`turn${grouped ? ' turn-cont' : ''}`} style={{ '--spk': spk.color } as Record<string, string>}>
                      {!grouped && (
                        <header class="turn-head">
                          <button
                            type="button"
                            class="speaker-pill"
                            onClick={() => setEditingSpeaker({ speakerId: spk.speaker_id, segId: seg.seg_id, segText: seg.text, initialFocus: 'speaker' })}
                          >
                            <span class="spk-dot" aria-hidden="true" />
                            <span>{spk.name}</span>
                            {spk.role && <span class="spk-role">{spk.role}</span>}
                          </button>
                          {seg.track && <span class="track-badge">{seg.track}</span>}
                          <time class="turn-time tabular">{fmtTime(seg.t_session ?? seg.t_start)}</time>
                        </header>
                      )}
                      <div class="seg-row">
                        <p class={seg.is_final ? 'seg-final' : 'seg-delta'}>
                          {seg.text}
                          {!seg.is_final && <span class="live-caret" aria-hidden="true" />}
                        </p>
                        <button
                          type="button"
                          class="seg-action"
                          aria-label={`Reassign speaker for sentence by ${spk.name}`}
                          title="Reassign speaker for this sentence"
                          onClick={() => setEditingSpeaker({ speakerId: spk.speaker_id, segId: seg.seg_id, segText: seg.text, initialFocus: 'segment' })}
                        >
                          <IconUserSwitch class="inline-icon" />
                        </button>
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
          <CompanionRail
            store={store}
            client={client}
            webAudio={webAudio}
            onStopMedia={stopPlayback}
          />
        )}
      </div>

      {helpOpen && <HelpDialog client={client} connected={healthy} onClose={() => setHelpOpen(false)} />}
      {editingSpeaker && (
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
