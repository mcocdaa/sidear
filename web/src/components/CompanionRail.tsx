import { useEffect, useLayoutEffect, useRef, useState } from 'preact/hooks';
import type { SidearClient } from '../lib/client.ts';
import {
  IconArrowUp,
  IconChevronDown,
  IconClose,
  IconMic,
  IconStop,
  IconWaves,
} from './icons.tsx';
import { Markdown } from './markdown.tsx';
import type { CardItem, MediaOut, SidearStore, UserInput } from '../state/store.ts';

const humanize = (raw: string): string =>
  raw.replace(/[._/-]+/g, ' ').replace(/([a-z])([A-Z])/g, '$1 $2').trim().replace(/\b\w/g, (c) => c.toUpperCase());
const isInternalKey = (key: string): boolean => key === 'watermark_seq' || key.startsWith('_');

function cleanForDisplay(value: unknown): unknown {
  if (value == null) return undefined;
  if (typeof value === 'string') return value.trim() ? value : undefined;
  if (typeof value !== 'object') return value;
  if (Array.isArray(value)) {
    const items = value.map(cleanForDisplay).filter((item) => item !== undefined);
    return items.length > 0 ? items : undefined;
  }
  const out = Object.create(null) as Record<string, unknown>;
  let count = 0;
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    if (isInternalKey(k)) continue;
    const cleaned = cleanForDisplay(v);
    if (cleaned !== undefined) {
      out[k] = cleaned;
      count += 1;
    }
  }
  return count > 0 ? out : undefined;
}

function StateValue({ value, depth = 0 }: { value: unknown; depth?: number }) {
  if (value == null) return <span class="muted">—</span>;
  if (typeof value === 'string') return <p class="ai-state-text">{value}</p>;
  if (typeof value !== 'object') {
    const text = typeof value === 'boolean' ? (value ? 'Yes' : 'No') : String(value);
    return <span class={typeof value === 'number' ? 'tabular' : undefined}>{text}</span>;
  }
  if (Array.isArray(value)) {
    return (
      <ul class="state-list">
        {value.map((item, i) => <li key={i}><StateValue value={item} depth={depth + 1} /></li>)}
      </ul>
    );
  }
  const entries = Object.entries(value as Record<string, unknown>);
  if (depth >= 3) return <pre class="raw-json">{JSON.stringify(value, null, 2)}</pre>;
  return (
    <dl class="kv-list">
      {entries.map(([k, v]) => {
        const stacked = Array.isArray(v)
          || (typeof v === 'object' && v !== null)
          || (typeof v === 'string' && v.length > 44);
        return (
          <div key={k} class={`kv-row${stacked ? ' kv-stack' : ''}`}>
            <dt>{humanize(k)}</dt>
            <dd><StateValue value={v} depth={depth + 1} /></dd>
          </div>
        );
      })}
    </dl>
  );
}

type ThreadItem =
  | { kind: 'user'; id: string; ts: number; input: UserInput }
  | { kind: 'card'; id: string; ts: number; card: CardItem }
  | { kind: 'media'; id: string; ts: number; media: MediaOut; active: boolean };

interface CompanionRailProps {
  store: SidearStore;
  client: SidearClient;
  webAudio: boolean;
  onStopMedia: (channel?: string) => void;
  onClose?: () => void;
}

export function CompanionRail({ store, client, webAudio, onStopMedia, onClose }: CompanionRailProps) {
  const [rawNamespaces, setRawNamespaces] = useState<ReadonlySet<string>>(() => new Set());
  const [draft, setDraft] = useState('');
  const [sending, setSending] = useState(false);
  const [askError, setAskError] = useState<string | null>(null);
  const threadRef = useRef<HTMLDivElement>(null);
  const composingRef = useRef(false);
  const sendingRef = useRef(false);
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    return () => { mountedRef.current = false; };
  }, []);

  const unavailable = store.transport.kind === 'not_found'
    || store.transport.kind === 'auth_required'
    || store.transport.kind === 'forbidden';
  const canSendInput = store.capabilities.sendInput && !store.isViewer;
  const canControlMedia = !store.capabilities.readOnly && !store.isViewer;

  async function submitQuestion() {
    const text = draft.trim();
    if (!text || sendingRef.current || unavailable || !canSendInput) return;
    sendingRef.current = true;
    setSending(true);
    setAskError(null);
    try {
      await client.sendUserInput(text);
      if (mountedRef.current) setDraft('');
    } catch (err) {
      if (mountedRef.current) setAskError(err instanceof Error ? err.message : 'Could not send question.');
    } finally {
      sendingRef.current = false;
      if (mountedRef.current) setSending(false);
    }
  }

  const toggleRaw = (ns: string) => {
    setRawNamespaces((prev) => {
      const next = new Set(prev);
      if (next.has(ns)) next.delete(ns);
      else next.add(ns);
      return next;
    });
  };

  const stateEntries = Object.entries(store.states)
    .map(([ns, val]) => ({ ns, val, cleaned: cleanForDisplay(val) }))
    .filter((entry) => entry.cleaned !== undefined || rawNamespaces.has(entry.ns));

  const { cards, inputs, activeMedia, mediaQueue, recentMedia } = store;

  // Build one natural chronological thread: user prompts + assistant cards + voice replies.
  const thread: ThreadItem[] = [];
  for (const input of inputs) {
    thread.push({ kind: 'user', id: `in:${input.input_id}`, ts: input.ts, input });
  }
  for (const card of cards) {
    thread.push({ kind: 'card', id: `card:${card.card_id}`, ts: card.ts, card });
  }
  if (activeMedia) {
    thread.push({ kind: 'media', id: `media:${activeMedia.media_id}`, ts: activeMedia.ts, media: activeMedia, active: true });
  }
  for (const m of recentMedia) {
    if (m.media_id === activeMedia?.media_id) continue;
    if (!m.text) continue;
    thread.push({ kind: 'media', id: `media:${m.media_id}`, ts: m.ts, media: m, active: false });
  }
  thread.sort((a, b) => a.ts - b.ts);

  useLayoutEffect(() => {
    const el = threadRef.current;
    if (el) el.scrollTop = el.scrollHeight;
  }, [thread.length, store.version]);

  return (
    <aside class="rail ai-rail" aria-label="AI assistant">
      {onClose && (
        <div class="rail-sheet-head">
          <h2>Assistant</h2>
          <button type="button" class="icon-btn icon-ghost" aria-label="Close assistant" onClick={onClose}>
            <IconClose />
          </button>
        </div>
      )}

      {stateEntries.length > 0 && (
        <div class="ai-context-dock">
          {stateEntries.map(({ ns, val, cleaned }) => {
            const raw = rawNamespaces.has(ns);
            return (
              <details key={ns} class="ai-context-chip">
                <summary class="ai-context-summary">
                  <span class="ai-context-title">{humanize(ns)}</span>
                  <IconChevronDown class="inline-icon ai-chevron" />
                </summary>
                <div class="ai-context-body">
                  {raw ? (
                    <pre class="raw-json">{JSON.stringify(val, null, 2)}</pre>
                  ) : cleaned !== undefined ? (
                    <StateValue value={cleaned} />
                  ) : null}
                  <button type="button" class="btn btn-ghost btn-sm ai-raw-toggle" onClick={() => toggleRaw(ns)}>
                    {raw ? 'Formatted' : 'Raw JSON'}
                  </button>
                </div>
              </details>
            );
          })}
        </div>
      )}

      <div ref={threadRef} class="ai-thread">
        {thread.length === 0 ? (
          <div class="empty-box empty-box-compact">
            <span class="empty-emblem" aria-hidden="true">
              <IconWaves />
            </span>
            <p class="empty-sub muted">
              {canSendInput ? 'Ask anything about this session' : 'Assistant notes appear here'}
            </p>
          </div>
        ) : (
          <div class="ai-messages">
            {thread.map((item) => {
              if (item.kind === 'user') {
                return (
                  <div key={item.id} class="ai-msg ai-msg-user">
                    <div class="ai-bubble">
                      {item.input.modality === 'voice' && <IconMic class="inline-icon ai-voice-tag" />}
                      <span>{item.input.text}</span>
                    </div>
                  </div>
                );
              }
              if (item.kind === 'media') {
                const { media, active } = item;
                return (
                  <article key={item.id} class={`ai-msg ai-msg-assistant${active ? ' is-speaking' : ''}`}>
                    <div class="ai-assistant-body">
                      <p class="md-p">
                        {media.text ?? (webAudio && media.mime ? 'Playing audio…' : 'Voice reply (muted)')}
                      </p>
                      {active && (
                        <div class="ai-inline-meta">
                          <span class="muted">
                            {webAudio ? 'Speaking' : 'Muted'}
                            {mediaQueue.length > 0 ? ` · ${mediaQueue.length} queued` : ''}
                          </span>
                          {canControlMedia && (
                            <button
                              type="button"
                              class="chip-btn"
                              onClick={() => onStopMedia(media.channel)}
                            >
                              <IconStop class="inline-icon" />
                              <span>Stop</span>
                            </button>
                          )}
                        </div>
                      )}
                    </div>
                  </article>
                );
              }
              const { card } = item;
              return (
                <article key={item.id} class={`ai-msg ai-msg-assistant${card.kind === 'error' ? ' is-error' : ''}`}>
                  <div class="ai-assistant-body">
                    {card.title && <p class="ai-lead">{card.title}</p>}
                    {card.body && <Markdown text={card.body} />}
                  </div>
                  <button
                    type="button"
                    class="icon-btn icon-sm icon-ghost ai-dismiss"
                    aria-label="Dismiss message"
                    data-tip="Dismiss"
                    onClick={() => store.dismissCard(card.card_id)}
                  >
                    <IconClose />
                  </button>
                </article>
              );
            })}
          </div>
        )}
      </div>

      {canSendInput && (
        <div class="ai-composer-dock">
          {askError && <p class="form-error ai-composer-err" role="alert">{askError}</p>}
          <div class="ai-composer">
            <input
              type="text"
              class="ai-composer-input"
              value={draft}
              placeholder={unavailable ? 'Session unavailable' : 'Ask about this session…'}
              aria-label="Ask AI"
              disabled={sending || unavailable}
              onInput={(e) => {
                setDraft(e.currentTarget.value);
                if (askError) setAskError(null);
              }}
              onCompositionStart={() => { composingRef.current = true; }}
              onCompositionEnd={() => { composingRef.current = false; }}
              onKeyDown={(e) => {
                if (e.key === 'Enter' && !e.shiftKey && !e.isComposing && !composingRef.current && e.keyCode !== 229) {
                  e.preventDefault();
                  void submitQuestion();
                }
              }}
            />
            <button
              type="button"
              class="ai-send-btn"
              disabled={sending || unavailable || !draft.trim()}
              aria-label="Send message"
              data-tip={unavailable ? 'Session unavailable' : 'Send'}
              onClick={() => void submitQuestion()}
            >
              <IconArrowUp />
            </button>
          </div>
        </div>
      )}
    </aside>
  );
}
