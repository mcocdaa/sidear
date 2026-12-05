export const SPEAKER_PALETTE = [
  '#3b82f6', '#10b981', '#f59e0b', '#ec4899',
  '#8b5cf6', '#06b6d4', '#f97316', '#84cc16',
] as const;

const MAX_CARDS = 100, MAX_SEGMENTS = 1200, MAX_TIMEOUT_MS = 2_147_483_647;

export interface SpeakerProfile {
  speaker_id: string;
  name: string;
  role?: string | null;
  color: string;
  merged_into?: string | null;
}
export interface TranscriptSegment {
  seg_id: string;
  track: string;
  speaker_id: string;
  text: string;
  t_start: number;
  t_end: number;
  is_final: boolean;
}
export interface CardItem {
  card_id: string;
  plugin: string;
  kind: string;
  title: string;
  body: string;
  ts: number;
  ttl_sec?: number | null;
}
export interface SessionSnapshot {
  session_id: string;
  last_seq: number;
  speakers: Record<string, SpeakerProfile>;
  segments: TranscriptSegment[];
  states: Record<string, unknown>;
  cards: CardItem[];
}
export interface SidearEvent {
  seq: number;
  ts: number;
  session_id: string;
  type: string;
  source: string;
  payload: Record<string, unknown>;
}
export type SpeakerUpdateRequest = Partial<Pick<SpeakerProfile, 'name' | 'role' | 'color'>> & {
  merge_into?: string | null;
};
export type TransportKind = 'connecting' | 'ws' | 'sse' | 'reconnecting' | 'error' | 'not_found';
export type TransportState = { kind: TransportKind; detail: string };

const SAFE_COLOR = /^(?:#(?:[0-9a-f]{3,4}|[0-9a-f]{6}|[0-9a-f]{8})|(?:rgb|hsl)a?\([\d.,%\s/]+\)|[a-z]{3,24})$/i;

const isObj = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);
const toMs = (ts: unknown): number =>
  typeof ts === 'number' && Number.isFinite(ts) && ts > 0 ? Math.round(ts < 1e12 ? ts * 1000 : ts) : Date.now();
export const sanitizeColor = (raw: unknown, fallback: string = SPEAKER_PALETTE[0]): string => {
  const s = typeof raw === 'string' ? raw.trim() : '';
  return SAFE_COLOR.test(s) ? s : fallback;
};
const isCardExpired = (c: CardItem, now: number): boolean =>
  c.ttl_sec != null && (!Number.isFinite(c.ttl_sec) || c.ttl_sec <= 0 || c.ts + c.ttl_sec * 1000 <= now);
const optTrimmed = (v: unknown): string | null | undefined => v === null ? null : typeof v === 'string' ? v.trim() || null : undefined;

function deepMerge(a: Record<string, unknown>, b: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = { ...a };
  for (const [k, v] of Object.entries(b)) out[k] = isObj(out[k]) && isObj(v) ? deepMerge(out[k], v) : v;
  return out;
}

const toCard = (raw: Partial<CardItem>, fallbackTs: number): CardItem => ({
  card_id: raw.card_id || `card_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
  plugin: raw.plugin || 'plugin', kind: raw.kind || 'info', title: raw.title || 'Note', body: raw.body ?? '',
  ts: toMs(raw.ts ?? fallbackTs),
  ttl_sec: typeof raw.ttl_sec === 'number' ? (Number.isFinite(raw.ttl_sec) ? raw.ttl_sec : 0) : null,
});

export class SidearStore {
  sessionId: string;
  lastSeq = 0;
  version = 0;
  speakers: Record<string, SpeakerProfile> = Object.create(null) as Record<string, SpeakerProfile>;
  states: Record<string, unknown> = {};
  cards: CardItem[] = [];
  transport: TransportState = { kind: 'connecting', detail: 'Connecting…' };

  private segs = new Map<string, TranscriptSegment>();
  private dismissed = new Set<string>();
  private expiryTimer?: ReturnType<typeof setTimeout>;
  private listeners = new Set<() => void>();

  constructor(sessionId: string) { this.sessionId = sessionId; }

  get segments(): TranscriptSegment[] { return [...this.segs.values()]; }
  subscribe(fn: () => void): () => void { this.listeners.add(fn); return () => this.listeners.delete(fn); }
  private notify(): void { this.version += 1; for (const fn of this.listeners) fn(); }
  setTransport(kind: TransportKind, detail: string): void {
    if (this.transport.kind === kind && this.transport.detail === detail) return;
    this.transport = { kind, detail };
    this.notify();
  }

  private ownSpeaker(id: string): SpeakerProfile | undefined { return Object.hasOwn(this.speakers, id) ? this.speakers[id] : undefined; }
  resolveSpeakerId(rawId: string): string {
    let cur = rawId;
    const seen = new Set<string>();
    while (cur && !seen.has(cur)) {
      seen.add(cur);
      const next = this.ownSpeaker(cur)?.merged_into;
      if (!next || next === cur) break;
      cur = next;
    }
    return cur || rawId;
  }

  private ensureSpeaker(id: string): SpeakerProfile {
    return this.ownSpeaker(id) ?? (this.speakers[id] = { speaker_id: id, name: id, role: null, color: SPEAKER_PALETTE[Object.keys(this.speakers).length % SPEAKER_PALETTE.length] ?? SPEAKER_PALETTE[0], merged_into: null });
  }
  getResolvedSpeaker(rawId: string): SpeakerProfile {
    const id = this.resolveSpeakerId(rawId);
    return { ...(this.ownSpeaker(id) ?? { speaker_id: id, name: id, role: null, color: SPEAKER_PALETTE[0], merged_into: null }) };
  }
  getAliasesFor(canonicalId: string): string[] {
    return Object.keys(this.speakers).filter((id) => id !== canonicalId && this.resolveSpeakerId(id) === canonicalId).sort();
  }
  getActiveSpeakers(): SpeakerProfile[] {
    const ids = new Set(Object.keys(this.speakers).map((id) => this.resolveSpeakerId(id)));
    for (const seg of this.segs.values()) ids.add(this.resolveSpeakerId(seg.speaker_id));
    return [...ids].map((id) => this.getResolvedSpeaker(id)).sort((a, b) => a.name.localeCompare(b.name));
  }

  private upsertSegment(raw: Partial<TranscriptSegment>, isFinal: boolean): boolean {
    if (!raw.seg_id) return false;
    const prev = this.segs.get(raw.seg_id);
    if (prev?.is_final && !isFinal) return false;
    const sid = raw.speaker_id || 'spk_1';
    const tStart = raw.t_start ?? prev?.t_start ?? 0;
    const tEnd = raw.t_end ?? prev?.t_end ?? tStart;
    this.ensureSpeaker(sid);
    this.segs.set(raw.seg_id, {
      seg_id: raw.seg_id, track: raw.track || 'file', speaker_id: sid, text: raw.text ?? '',
      t_start: tStart, t_end: tEnd, is_final: isFinal || Boolean(prev?.is_final),
    });
    if (this.segs.size > MAX_SEGMENTS) this.segs.delete(this.segs.keys().next().value!);
    return true;
  }

  applySnapshot(snap: SessionSnapshot): void {
    this.sessionId = snap.session_id || this.sessionId;
    this.lastSeq = snap.last_seq ?? 0;
    this.speakers = Object.create(null) as Record<string, SpeakerProfile>;
    for (const [id, p] of Object.entries(snap.speakers ?? {})) {
      const sid = p.speaker_id || id;
      const base = this.ensureSpeaker(sid);
      this.speakers[sid] = {
        ...base, ...p, speaker_id: sid, name: p.name?.trim() || sid,
        role: p.role?.trim() || null, color: sanitizeColor(p.color, base.color),
      };
    }
    this.segs.clear();
    for (const s of (snap.segments ?? []).slice(-MAX_SEGMENTS)) this.upsertSegment(s, Boolean(s?.is_final));
    this.states = isObj(snap.states) ? { ...snap.states } : {};
    const now = Date.now();
    const byId = new Map<string, CardItem>();
    for (const raw of snap.cards ?? []) {
      if (!raw?.card_id || this.dismissed.has(raw.card_id)) continue;
      const c = toCard(raw, now);
      if (isCardExpired(c, now)) byId.delete(c.card_id);
      else byId.set(c.card_id, c);
    }
    this.setCards([...byId.values()].sort((a, b) => b.ts - a.ts).slice(0, MAX_CARDS), true);
  }

  applyEvent(ev: SidearEvent): void {
    if (typeof ev.seq === 'number' && ev.seq > 0) {
      if (ev.seq <= this.lastSeq) return;
      this.lastSeq = ev.seq;
    }
    const p = isObj(ev.payload) ? ev.payload : {};
    if (ev.type === 'transcript.delta' || ev.type === 'transcript.final') {
      if (this.upsertSegment(p as unknown as Partial<TranscriptSegment>, ev.type === 'transcript.final')) this.notify();
    } else if (ev.type === 'speaker.updated') {
      this.applySpeakerUpdated(p);
    } else if (ev.type === 'state.patch') {
      const ns = typeof p['namespace'] === 'string' ? p['namespace'] : '';
      if (!ns) return;
      const prev = this.states[ns];
      const data = p['data'];
      this.states = { ...this.states, [ns]: p['op'] === 'merge' && isObj(prev) && isObj(data) ? deepMerge(prev, data) : data };
      this.notify();
    } else if (ev.type === 'card.emit') {
      const now = Date.now();
      const card = toCard(p as Partial<CardItem>, ev.ts);
      const rest = this.cards.filter((c) => c.card_id !== card.card_id && !isCardExpired(c, now));
      if (isCardExpired(card, now)) return this.setCards(rest);
      this.dismissed.delete(card.card_id);
      this.setCards([card, ...rest].slice(0, MAX_CARDS), true);
    } else if (ev.type === 'media.out') {
      this.notify();
    }
  }

  private applySpeakerUpdated(p: Record<string, unknown>): void {
    const id = typeof p['speaker_id'] === 'string' ? p['speaker_id'] : '';
    if (!id) return;
    const src = this.ensureSpeaker(id);
    let target = this.ensureSpeaker(this.resolveSpeakerId(id));
    const merge = 'merge_into' in p ? optTrimmed(p['merge_into']) : undefined;
    if (merge === null) {
      src.merged_into = null;
      target = src;
    } else if (merge !== undefined) {
      const dstId = this.resolveSpeakerId(merge);
      if (dstId !== id) {
        target = this.ensureSpeaker(dstId);
        src.merged_into = dstId;
        for (const prof of Object.values(this.speakers)) if (prof.merged_into === id) prof.merged_into = dstId;
      }
    }
    if (typeof p['name'] === 'string' && p['name'].trim()) target.name = p['name'].trim();
    const role = 'role' in p ? optTrimmed(p['role']) : undefined;
    if (role !== undefined) target.role = role;
    if ('color' in p && p['color'] != null) target.color = sanitizeColor(p['color'], sanitizeColor(target.color));
    this.notify();
  }

  dismissCard(cardId: string): void { this.dismissed.add(cardId); this.setCards(this.cards.filter((c) => c.card_id !== cardId)); }
  clearCards(): void { for (const c of this.cards) this.dismissed.add(c.card_id); this.setCards([]); }
  pruneExpiredCards(now = Date.now()): void { this.setCards(this.cards.filter((c) => !isCardExpired(c, now))); }
  private setCards(next: CardItem[], force = false): void {
    const changed = force || next.length !== this.cards.length;
    this.cards = next;
    clearTimeout(this.expiryTimer);
    this.expiryTimer = undefined;
    const earliest = next.reduce((m, c) => (c.ttl_sec != null ? Math.min(m, c.ts + c.ttl_sec * 1000) : m), Infinity);
    if (Number.isFinite(earliest)) this.expiryTimer = setTimeout(() => this.pruneExpiredCards(), Math.min(MAX_TIMEOUT_MS, Math.max(50, earliest - Date.now())));
    if (changed) this.notify();
  }
  dispose(): void { clearTimeout(this.expiryTimer); this.listeners.clear(); }
}
