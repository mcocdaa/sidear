import { useState } from 'preact/hooks';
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

export function CompanionRail({ store }: { store: SidearStore }) {
  const [rawMap, setRawMap] = useState<Record<string, boolean>>({});
  const stateEntries = Object.entries(store.states);
  const { cards } = store;

  return (
    <aside class="rail" aria-label="Companion rail">
      {stateEntries.length === 0 && cards.length === 0 && (
        <div class="empty-box">
          <p class="empty-title">Companion Rail</p>
          <p class="muted">Rolling states and live cards appear here automatically.</p>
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
          {cards.map((card) => (
            <article key={card.card_id} class="rail-card">
              <div class="card-head">
                <span class="card-meta">{card.plugin} · {card.kind}</span>
                <span class="card-right">
                  <span class="muted tabular">{fmtClock(card.ts)}</span>
                  <button type="button" class="icon-btn icon-sm" aria-label="Dismiss card" onClick={() => store.dismissCard(card.card_id)}>×</button>
                </span>
              </div>
              <h3 class="card-title">{card.title}</h3>
              {card.body && <p class="card-body">{card.body}</p>}
            </article>
          ))}
        </section>
      )}
    </aside>
  );
}
