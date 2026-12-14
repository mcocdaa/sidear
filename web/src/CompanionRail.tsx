import { useEffect, useRef, useState } from 'preact/hooks';
import type { SidearClient } from './client.ts';
import { IconArrowRight, IconClose, IconReply } from './icons.tsx';
import { Markdown } from './markdown.tsx';
import type { SidearStore } from './store.ts';

const STATE_CLAMP_PX = 260;

const humanize = (raw: string): string =>
  raw.replace(/[._/-]+/g, ' ').replace(/([a-z])([A-Z])/g, '$1 $2').trim().replace(/\b\w/g, (c) => c.toUpperCase());
const fmtClock = (tsMs: number): string =>
  new Date(tsMs).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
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
  if (typeof value === 'string') return <p class="card-body">{value}</p>;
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
          || (typeof v === 'string' && v.length > 48);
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

function StateCard({
  ns,
  val,
  raw,
  onToggleRaw,
}: {
  ns: string;
  val: unknown;
  raw: boolean;
  onToggleRaw: () => void;
}) {
  const bodyRef = useRef<HTMLDivElement>(null);
  const [expanded, setExpanded] = useState(false);
  const [overflows, setOverflows] = useState(false);
  const cleaned = cleanForDisplay(val);

  useEffect(() => {
    const el = bodyRef.current;
    if (!el || raw) {
      setOverflows(false);
      return;
    }
    setOverflows(el.scrollHeight > STATE_CLAMP_PX + 12);
  }, [val, raw, expanded]);

  return (
    <article class="rail-card">
      <div class="card-head">
        <h3 class="card-title">{humanize(ns)}</h3>
        <button type="button" class="chip-btn" onClick={onToggleRaw}>
          {raw ? 'View' : 'JSON'}
        </button>
      </div>
      {raw ? (
        <pre class="raw-json">{JSON.stringify(val, null, 2)}</pre>
      ) : cleaned === undefined ? (
        <p class="card-meta">No displayable fields yet (open JSON for raw state).</p>
      ) : (
        <>
          <div ref={bodyRef} class={`state-body${!expanded && overflows ? ' is-clamped' : ''}`}>
            <StateValue value={cleaned} />
          </div>
          {overflows && (
            <button type="button" class="chip-btn state-expand" onClick={() => setExpanded((v) => !v)}>
              {expanded ? 'Show less' : 'Show more'}
            </button>
          )}
        </>
      )}
    </article>
  );
}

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

  const stateEntries = Object.entries(store.states);
  const { cards, inputs, activeMedia, mediaQueue, recentMedia } = store;
  const inputById = new Map(inputs.map((u) => [u.input_id, u]));
  const segById = new Map(store.segments.map((s) => [s.seg_id, s]));
  const replyText = (replyTo?: string | null): string | null => {
    if (!replyTo) return null;
    return inputById.get(replyTo)?.text ?? segById.get(replyTo)?.text ?? null;
  };
  const activeReply = replyText(activeMedia?.reply_to);

  const answeredInputIds = new Set(
    cards.map((c) => c.reply_to).filter((id): id is string => Boolean(id)),
  );
  const priorMedia = recentMedia.filter((m) => m.media_id !== activeMedia?.media_id).slice(0, 4);
  const pendingInputs = [...inputs]
    .reverse()
    .filter((u) => !answeredInputIds.has(u.input_id))
    .slice(0, 6);
  const isEmpty = stateEntries.length === 0
    && cards.length === 0
    && pendingInputs.length === 0
    && !activeMedia
    && priorMedia.length === 0;

  return (
    <aside class="rail" aria-label="Companion rail">
      {onClose && (
        <div class="rail-sheet-head">
          <h2>Companion</h2>
          <button type="button" class="icon-btn" aria-label="Close companion rail" title="Close" onClick={onClose}>
            <IconClose />
          </button>
        </div>
      )}
      {canSendInput && (
        <div class="rail-ask">
          <div class="ask-bar">
            <input
              type="text"
              class="ask-input"
              value={draft}
              placeholder={unavailable ? 'Session unavailable' : 'Ask AI…'}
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
              class="btn btn-primary ask-submit"
              disabled={sending || unavailable || !draft.trim()}
              title={unavailable ? 'Session not found' : undefined}
              onClick={() => void submitQuestion()}
            >
              {sending ? '…' : 'Ask'}
            </button>
          </div>
          {askError && <p class="form-error" role="alert">{askError}</p>}
        </div>
      )}

      <div class="rail-content">
        {(activeMedia || priorMedia.length > 0) && (
          <section class="rail-section" aria-label="Voice output">
            <div class="card-head">
              <h2>Voice</h2>
              <span class="card-meta">{webAudio ? 'Audio ON' : 'Muted'}</span>
            </div>
            {activeMedia && (
              <article class="rail-card media-active">
                <div class="card-head">
                  <span class="card-meta">
                    {activeMedia.channel}
                    {mediaQueue.length > 0 ? ` · ${mediaQueue.length} queued` : ''}
                  </span>
                  <span class="card-right">
                    <span class="muted tabular">{fmtClock(activeMedia.ts)}</span>
                    {canControlMedia && <button type="button" class="chip-btn" onClick={() => onStopMedia(activeMedia.channel)}>Stop</button>}
                  </span>
                </div>
                {activeReply && (
                  <p class="reply-badge" title={activeReply}>
                    <IconReply class="inline-icon" />
                    <span>{activeReply}</span>
                  </p>
                )}
                <p class="card-body">{activeMedia.text ?? (webAudio && activeMedia.mime ? 'Playing audio…' : 'Audio clip (muted)')}</p>
              </article>
            )}
            {priorMedia.length > 0 && (
              <ul class="media-history">
                {priorMedia.map((m) => (
                  <li key={m.media_id} class="media-hist-item">
                    <span class="card-meta">{m.channel} · {fmtClock(m.ts)}</span>
                    <p class="card-body">{m.text ?? 'Audio clip'}</p>
                  </li>
                ))}
              </ul>
            )}
          </section>
        )}

        {cards.length > 0 && (
          <section class="rail-section" aria-label="Cards">
            <div class="card-head">
              <h2>Cards</h2>
              <button type="button" class="chip-btn" onClick={() => store.clearCards()}>Clear</button>
            </div>
            {cards.map((card) => {
              const reply = replyText(card.reply_to);
              return (
                <article key={card.card_id} class={`rail-card${card.kind === 'error' ? ' card-error' : ''}`}>
                  <div class="card-head">
                    <span class="card-meta">{card.plugin} · {card.kind}</span>
                    <span class="card-right">
                      <span class="muted tabular">{fmtClock(card.ts)}</span>
                      <button
                        type="button"
                        class="icon-btn icon-sm"
                        aria-label="Dismiss card"
                        title="Dismiss card"
                        onClick={() => store.dismissCard(card.card_id)}
                      >
                        <IconClose />
                      </button>
                    </span>
                  </div>
                  {reply && (
                    <p class="reply-badge" title={reply}>
                      <IconReply class="inline-icon" />
                      <span>{reply}</span>
                    </p>
                  )}
                  <h3 class="card-title">{card.title}</h3>
                  {card.body && <Markdown text={card.body} />}
                </article>
              );
            })}
          </section>
        )}

        {stateEntries.length > 0 && (
          <section class="rail-section" aria-label="Summary and state">
            <div class="card-head"><h2>State</h2></div>
            {stateEntries.map(([ns, val]) => (
              <StateCard
                key={ns}
                ns={ns}
                val={val}
                raw={rawNamespaces.has(ns)}
                onToggleRaw={() => toggleRaw(ns)}
              />
            ))}
          </section>
        )}

        {pendingInputs.length > 0 && (
          <section class="rail-section" aria-label="Recent questions">
            <div class="card-head"><h2>Recent Questions</h2></div>
            {pendingInputs.map((item) => (
              <article key={item.input_id} class="rail-card input-card">
                <div class="card-head">
                  <span class="card-meta meta-inline">
                    <span>{item.modality === 'voice' ? 'Voice' : 'Text'}</span>
                    {item.target && (
                      <>
                        <IconArrowRight class="inline-icon" />
                        <span>{item.target}</span>
                      </>
                    )}
                  </span>
                  <span class="muted tabular card-meta">{fmtClock(item.ts)}</span>
                </div>
                <p class="card-body">{item.text}</p>
              </article>
            ))}
          </section>
        )}

        {isEmpty && (
          <div class="empty-box">
            <p class="empty-title">Companion Rail</p>
            <p class="muted">Rolling states, live cards, and voice replies appear here automatically.</p>
          </div>
        )}
      </div>
    </aside>
  );
}
