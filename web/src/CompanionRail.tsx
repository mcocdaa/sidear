import { useEffect, useRef, useState } from 'preact/hooks';
import type { SidearClient } from './client.ts';
import type { SidearStore } from './store.ts';

const humanize = (raw: string): string =>
  raw.replace(/[._/-]+/g, ' ').replace(/([a-z])([A-Z])/g, '$1 $2').trim().replace(/\b\w/g, (c) => c.toUpperCase());
const fmtClock = (tsMs: number): string =>
  new Date(tsMs).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

function StateValue({ value, depth = 0 }: { value: unknown; depth?: number }) {
  if (value == null) return <span class="muted">—</span>;
  if (typeof value === 'string') return <p class="card-body">{value}</p>;
  if (typeof value !== 'object') {
    const text = typeof value === 'boolean' ? (value ? 'Yes' : 'No') : String(value);
    return <span class={typeof value === 'number' ? 'tabular' : undefined}>{text}</span>;
  }
  if (Array.isArray(value)) {
    if (value.length === 0) return <span class="muted">None</span>;
    return <ul class="state-list">{value.map((item, i) => <li key={i}><StateValue value={item} depth={depth + 1} /></li>)}</ul>;
  }
  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length === 0) return <span class="muted">Empty</span>;
  if (depth >= 3) return <pre class="raw-json">{JSON.stringify(value, null, 2)}</pre>;
  return (
    <dl class="kv-list">
      {entries.map(([k, v]) => (
        <div key={k} class="kv-row">
          <dt>{humanize(k)}</dt>
          <dd><StateValue value={v} depth={depth + 1} /></dd>
        </div>
      ))}
    </dl>
  );
}

interface CompanionRailProps {
  store: SidearStore;
  client: SidearClient;
  webAudio: boolean;
  onStopMedia: (channel?: string) => void;
}

export function CompanionRail({ store, client, webAudio, onStopMedia }: CompanionRailProps) {
  const [rawMap, setRawMap] = useState<Record<string, boolean>>({});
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

  async function submitQuestion() {
    const text = draft.trim();
    if (!text || sendingRef.current) return;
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

  const stateEntries = Object.entries(store.states);
  const { cards, inputs, activeMedia, mediaQueue, recentMedia } = store;
  const inputById = new Map(inputs.map((u) => [u.input_id, u]));
  const replyText = (replyTo?: string | null): string | null =>
    replyTo ? (inputById.get(replyTo)?.text ?? replyTo) : null;
  const activeReply = replyText(activeMedia?.reply_to);

  const priorMedia = recentMedia.filter((m) => m.media_id !== activeMedia?.media_id).slice(0, 4);
  const recentInputs = [...inputs].reverse().slice(0, 8);
  const isEmpty = stateEntries.length === 0 && cards.length === 0 && inputs.length === 0 && !activeMedia && priorMedia.length === 0;

  return (
    <aside class="rail" aria-label="Companion rail">
      <section class="rail-section" aria-label="Ask AI">
        <div class="ask-bar">
          <input
            type="text"
            class="ask-input"
            value={draft}
            placeholder="Ask AI…"
            aria-label="Ask AI"
            disabled={sending}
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
            class="btn btn-primary"
            disabled={sending || !draft.trim()}
            onClick={() => void submitQuestion()}
          >
            {sending ? '…' : 'Ask'}
          </button>
        </div>
        {askError && <p class="form-error" role="alert">{askError}</p>}
      </section>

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
                  {mediaQueue.length > 0 ? ` · +${mediaQueue.length} queued` : ''}
                </span>
                <span class="card-right">
                  <span class="muted tabular">{fmtClock(activeMedia.ts)}</span>
                  <button type="button" class="chip-btn" onClick={() => onStopMedia(activeMedia.channel)}>Stop</button>
                </span>
              </div>
              {activeReply && <p class="reply-badge" title={activeReply}>↳ {activeReply}</p>}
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

      {recentInputs.length > 0 && (
        <section class="rail-section" aria-label="Recent questions">
          <div class="card-head"><h2>Questions</h2></div>
          {recentInputs.map((item) => (
            <article key={item.input_id} class="rail-card input-card">
              <div class="card-head">
                <span class="card-meta">
                  {item.modality === 'voice' ? 'Voice' : 'Text'}
                  {item.target ? ` → ${item.target}` : ''}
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

      {stateEntries.length > 0 && (
        <section class="rail-section">
          <div class="card-head"><h2>State</h2></div>
          {stateEntries.map(([ns, val]) => (
            <article key={ns} class="rail-card">
              <div class="card-head">
                <h3 class="card-title">{humanize(ns)}</h3>
                <button type="button" class="chip-btn" onClick={() => setRawMap((m) => ({ ...m, [ns]: !m[ns] }))}>
                  {rawMap[ns] ? 'View' : 'JSON'}
                </button>
              </div>
              {rawMap[ns] ? <pre class="raw-json">{JSON.stringify(val, null, 2)}</pre> : <StateValue value={val} />}
            </article>
          ))}
        </section>
      )}

      {cards.length > 0 && (
        <section class="rail-section">
          <div class="card-head">
            <h2>Cards</h2>
            <button type="button" class="chip-btn" onClick={() => store.clearCards()}>Clear</button>
          </div>
          {cards.map((card) => {
            const reply = replyText(card.reply_to);
            return (
              <article key={card.card_id} class="rail-card">
                <div class="card-head">
                  <span class="card-meta">{card.plugin} · {card.kind}</span>
                  <span class="card-right">
                    <span class="muted tabular">{fmtClock(card.ts)}</span>
                    <button type="button" class="icon-btn icon-sm" aria-label="Dismiss card" onClick={() => store.dismissCard(card.card_id)}>×</button>
                  </span>
                </div>
                {reply && <p class="reply-badge" title={reply}>↳ {reply}</p>}
                <h3 class="card-title">{card.title}</h3>
                {card.body && <p class="card-body">{card.body}</p>}
              </article>
            );
          })}
        </section>
      )}
    </aside>
  );
}
