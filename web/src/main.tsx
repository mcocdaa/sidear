import './styles.css';
import { render } from 'preact';
import { useEffect, useMemo, useRef, useState } from 'preact/hooks';
import faviconUrl from './favicon.svg';
import { SidearClient, resolveSinkConfig } from './client.ts';
import { CompanionRail } from './CompanionRail.tsx';
import { SpeakerDialog } from './SpeakerDialog.tsx';
import { SidearStore } from './store.ts';

const FONT_STEPS = [0.85, 1, 1.15, 1.35, 1.6, 1.9] as const;

const fmtTime = (sec: number): string => {
  const t = Math.max(0, Math.floor(Number.isFinite(sec) ? sec : 0));
  return `${String(Math.floor(t / 60)).padStart(2, '0')}:${String(t % 60).padStart(2, '0')}`;
};

export function App() {
  const { store, client } = useMemo(() => {
    const cfg = resolveSinkConfig();
    const s = new SidearStore(cfg.sessionId);
    return { store: s, client: new SidearClient(cfg, s) };
  }, []);

  const [, setTick] = useState(0);
  const [focusMode, setFocusMode] = useState(false);
  const [railOpen, setRailOpen] = useState(true);
  const [fontIdx, setFontIdx] = useState(1);
  const [editingSpeaker, setEditingSpeaker] = useState<string | null>(null);
  const [pausedScroll, setPausedScroll] = useState(false);
  const scrollRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const unsub = store.subscribe(() => setTick(store.version));
    client.start();
    return () => {
      unsub();
      client.stop();
      store.dispose();
    };
  }, [client, store]);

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
    const cur = document.documentElement.dataset.theme;
    const next = cur === 'dark' || (!cur && matchMedia('(prefers-color-scheme: dark)').matches) ? 'light' : 'dark';
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem('sidear:theme', next); } catch { /* ignore */ }
  };
  const jumpLive = () => {
    setPausedScroll(false);
    if (scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
  };

  useEffect(() => {
    if (!pausedScroll && scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
  }, [store.version, focusMode]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.isComposing || e.ctrlKey || e.metaKey || e.altKey || editingSpeaker) return;
      const el = e.target as HTMLElement | null;
      if (el?.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(el?.tagName ?? '')) return;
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
  }, [editingSpeaker, focusMode]);

  const segments = store.segments;
  const lastFinal = segments.findLast((s) => s.is_final && s.text.trim());
  const liveAnnouncement = lastFinal ? `${store.getResolvedSpeaker(lastFinal.speaker_id).name}: ${lastFinal.text}` : '';
  const showRail = railOpen && !focusMode;
  const scale = FONT_STEPS[fontIdx] ?? 1;
  const healthy = store.transport.kind === 'ws' || store.transport.kind === 'sse';
  const isError = store.transport.kind === 'not_found' || store.transport.kind === 'error';

  return (
    <div class={`app${focusMode ? ' is-focus' : ''}`} style={{ '--cc-scale': String(scale) } as Record<string, string>}>
      <header class="topbar">
        <div class="topbar-group">
          <span class="brand">
            <img src={faviconUrl} width="20" height="20" alt="" aria-hidden="true" />
            <strong>Sidear</strong>
          </span>
          <button type="button" class="btn" title={`${store.transport.detail} (seq ${store.lastSeq}) — click to reconnect`} onClick={() => client.start()}>
            <span class={`dot dot-${store.transport.kind}`} aria-hidden="true" />
            {store.sessionId}
          </button>
        </div>
        <div class="topbar-group" role="toolbar" aria-label="Controls">
          <div class="font-group">
            <button type="button" class="icon-btn" aria-label="Smaller text" title="Smaller text (-)" disabled={fontIdx === 0} onClick={() => stepFont(-1)}>−</button>
            <span class="tabular font-readout">{Math.round(scale * 100)}%</span>
            <button type="button" class="icon-btn" aria-label="Larger text" title="Larger text (+)" disabled={fontIdx === FONT_STEPS.length - 1} onClick={() => stepFont(1)}>+</button>
          </div>
          <button type="button" class={`btn${focusMode ? ' btn-primary' : ''}`} aria-pressed={focusMode} title="CC Focus Mode (F)" onClick={() => setFocusMode((v) => !v)}>CC Focus</button>
          <button type="button" class="icon-btn" aria-label="Toggle companion rail" aria-expanded={showRail} title="Companion Rail (R)" onClick={toggleRail}>
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
              <rect x="3" y="3" width="18" height="18" rx="2" /><path d="M15 3v18" />
            </svg>
          </button>
          <button type="button" class="icon-btn" aria-label="Toggle theme" title="Toggle light/dark theme" onClick={toggleTheme}>
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
              <circle cx="12" cy="12" r="9" /><path d="M12 3a9 9 0 0 0 0 18Z" fill="currentColor" />
            </svg>
          </button>
        </div>
      </header>

      {!healthy && (
        <div class={`banner${isError ? ' banner-error' : ''}`} role={isError ? 'alert' : 'status'}>
          <span>{store.transport.detail}</span>
          <button type="button" class="chip-btn" onClick={() => client.start()}>Retry</button>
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
                          <button type="button" class="speaker-pill" onClick={() => setEditingSpeaker(spk.speaker_id)}>
                            <span class="spk-dot" aria-hidden="true" />
                            <span>{spk.name}</span>
                            {spk.role && <span class="spk-role">{spk.role}</span>}
                          </button>
                          <span class="track-badge">{seg.track}</span>
                          <time class="turn-time tabular">{fmtTime(seg.t_start)}</time>
                        </header>
                      )}
                      <p class={seg.is_final ? 'seg-final' : 'seg-delta'}>
                        {seg.text}
                        {!seg.is_final && <span class="live-caret" aria-hidden="true" />}
                      </p>
                    </article>
                  );
                })}
              </div>
            )}
          </div>
          {pausedScroll && <button type="button" class="jump-live" onClick={jumpLive}>↓ Back to live</button>}
          <div class="sr-only" aria-live="polite" aria-atomic="true">{liveAnnouncement}</div>
        </main>
        {showRail && <CompanionRail store={store} />}
      </div>

      {editingSpeaker && (
        <SpeakerDialog key={editingSpeaker} speakerId={editingSpeaker} store={store} client={client} onClose={() => setEditingSpeaker(null)} />
      )}
    </div>
  );
}

render(<App />, document.getElementById('app')!);
