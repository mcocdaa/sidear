export const SPEAKER_PALETTE = [
  '#3b82f6', '#10b981', '#f59e0b', '#ec4899',
  '#8b5cf6', '#06b6d4', '#f97316', '#84cc16',
] as const;

export const LIVE_EVENT_TYPES = [
  'transcript.delta',
  'transcript.final',
  'speaker.updated',
  'state.patch',
  'card.emit',
  'media.out',
  'user.input',
] as const;

export type LiveEventType = (typeof LIVE_EVENT_TYPES)[number];

const MAX_CARDS = 100;
const MAX_SEGMENTS = 1200;
const MAX_INPUTS = 200;
const MAX_MEDIA_QUEUE = 32;
const MAX_RECENT_MEDIA = 20;
const MAX_TIMEOUT_MS = 2_147_483_647;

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
  t_session?: number | null;
  seq?: number;
  is_final: boolean;
}

export interface CardItem {
  card_id: string;
  plugin: string;
  kind: string;
  title: string;
  body: string;
  reply_to?: string | null;
  ts: number;
  ttl_sec?: number | null;
}

export interface UserInput {
  input_id: string;
  text: string;
  modality: 'text' | 'voice';
  target?: string | null;
  reply_to?: string | null;
  audio_ref?: string | null;
  ts: number;
}

export interface MediaOut {
  media_id: string;
  action: 'play' | 'stop';
  channel: string;
  priority: number;
  replace_key?: string | null;
  interrupt: boolean;
  mime?: string | null;
  sample_rate?: number | null;
  text?: string | null;
  reply_to?: string | null;
  ttl_sec?: number | null;
  ts: number;
}

export type SessionStatus = 'running' | 'finishing' | 'finished';

export interface QualityTrackMetrics {
  last_audio_age_sec: number | null;
  last_delta_age_sec: number | null;
  last_final_age_sec: number | null;
  queued_audio_sec: number | null;
  pending_finals: number | null;
  possible_echoes: number;
  stalls: number;
  short_finals: number;
  short_unresolved: number;
  finals: number;
  speakers: number;
  unresolved: number;
  failures?: number;
  stalled?: boolean;
}

export function describeTrack(stats: QualityTrackMetrics, finished: boolean): string {
  if (finished) return [
    `${stats.finals} final`, `${stats.speakers} speakers`,
    `${stats.unresolved} unresolved (${stats.short_unresolved}/${stats.short_finals} short)`,
    `${stats.possible_echoes} possible echoes`, `${stats.stalls} stalls`, `${stats.failures} gaps`,
  ].join(' · ');
  const age = (s: number | null) => s == null ? '—' : `${Math.floor(s)}s`;
  const fields = [
    `Audio ${age(stats.last_audio_age_sec)}`, `draft ${age(stats.last_delta_age_sec)}`,
    `final ${age(stats.last_final_age_sec)}`,
  ];
  if (stats.queued_audio_sec != null) fields.push(`${stats.queued_audio_sec.toFixed(1)}s queued`);
  if (stats.pending_finals != null) fields.push(`${stats.pending_finals} pending`);
  return fields.join(' · ');
}

export function isUnassigned(id: string): boolean {
  return /(?:^|:)spk_(unknown|overlap)$/.test(id);
}

export interface QualityMarker {
  marker_id: string;
  reason: string;
  status: string;
  seg_id?: string | null;
  error?: string | null;
}

export interface QualitySnapshot {
  diagnostics: boolean;
  tracks: Record<string, QualityTrackMetrics>;
  markers: QualityMarker[];
}

export interface QualityAlert {
  id: string;
  kind: 'error' | 'warning';
  title: string;
  detail: string;
  source: string;
}

export interface ServerCapabilities {
  editSpeakers: boolean;
  sendInput: boolean;
  flagAnomaly: boolean;
  readOnly: boolean;
}

const DEFAULT_CAPABILITIES: ServerCapabilities = {
  editSpeakers: false,
  sendInput: false,
  flagAnomaly: false,
  readOnly: true,
};

export interface SessionSnapshot {
  session_id: string;
  status?: SessionStatus;
  asr_mode?: string;
  last_seq: number;
  speakers: Record<string, SpeakerProfile>;
  segments: TranscriptSegment[];
  states: Record<string, unknown>;
  cards: CardItem[];
  inputs?: UserInput[];
  capabilities?: {
    diagnostics?: boolean;
  } | null;
  permissions?: {
    edit_speakers?: boolean;
    flag_anomaly?: boolean;
    send_input?: boolean;
  } | null;
  viewer_role?: string | null;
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

export interface UserInputRequest {
  text: string;
  modality?: 'text';
  target?: string;
  reply_to?: string;
}

export interface MediaStopRequest {
  channel?: string | null;
  media_id?: string | null;
}

export type TransportKind =
  | 'connecting'
  | 'ws'
  | 'sse'
  | 'reconnecting'
  | 'error'
  | 'not_found'
  | 'auth_required'
  | 'forbidden';
export type TransportState = { kind: TransportKind; detail: string };

const SAFE_COLOR = /^(?:#(?:[0-9a-f]{3,4}|[0-9a-f]{6}|[0-9a-f]{8})|(?:rgb|hsl)a?\([\d.,%\s/]+\)|[a-z]{3,24})$/i;
const UNSAFE_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
const FORBIDDEN_COLORS = new Set([
  'constructor', 'prototype', '__proto__', 'tostring', 'valueof',
  'hasownproperty', 'isprototypeof', 'propertyisenumerable', 'tolocalestring',
]);

const isObj = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);
const toMs = (ts: unknown): number =>
  typeof ts === 'number' && Number.isFinite(ts) && ts > 0 ? Math.round(ts < 1e12 ? ts * 1000 : ts) : Date.now();
export const sanitizeColor = (raw: unknown, fallback: string = SPEAKER_PALETTE[0]): string => {
  const s = typeof raw === 'string' ? raw.trim() : '';
  const lower = s.toLowerCase();
  if (!SAFE_COLOR.test(s) || FORBIDDEN_COLORS.has(lower) || s in Object.prototype || lower in Object.prototype) {
    return fallback;
  }
  return s;
};
const parseTtl = (raw: unknown): number | null =>
  typeof raw === 'number' ? (Number.isFinite(raw) ? raw : 0) : null;
export const isItemExpired = (item: { ts: number; ttl_sec?: number | null }, now: number): boolean =>
  item.ttl_sec != null && (!Number.isFinite(item.ttl_sec) || item.ttl_sec <= 0 || item.ts + item.ttl_sec * 1000 <= now);
export function isFaultAlertCard(card: Pick<CardItem, 'kind' | 'plugin'>): boolean {
  if (card.kind === 'error') return true;
  if (card.kind !== 'warning') return false;
  return card.plugin === 'sidear-io' || card.plugin === 'health' || card.plugin.endsWith('-asr');
}
const optTrimmed = (v: unknown): string | null | undefined =>
  v === null ? null : typeof v === 'string' ? v.trim() || null : undefined;

export function parseSessionStatus(raw: unknown): SessionStatus | null {
  return raw === 'running' || raw === 'finishing' || raw === 'finished' ? raw : null;
}

export function extractQualityAlerts(quality: QualitySnapshot | null | undefined): QualityAlert[] {
  if (!quality || !isObj(quality.tracks)) return [];
  const alerts: QualityAlert[] = [];
  for (const track of Object.keys(quality.tracks).sort()) {
    const stats = quality.tracks[track];
    if (!isObj(stats)) continue;
    if (stats.stalled === true) {
      alerts.push({
        id: `quality-stalled-${track}`,
        kind: 'error',
        title: `Track ${track} stalled`,
        detail: `Track ${track} stalled: speech detected >30s without captions`,
        source: 'quality',
      });
    }
    const failures = typeof stats.failures === 'number' && Number.isFinite(stats.failures)
      ? Math.floor(stats.failures)
      : 0;
    if (failures > 0) {
      alerts.push({
        id: `quality-failures-${track}`,
        kind: failures >= 3 ? 'error' : 'warning',
        title: `Track ${track} transcription errors`,
        detail: `Track ${track} recorded ${failures} ASR failure${failures === 1 ? '' : 's'}.`,
        source: 'quality',
      });
    }
  }
  return alerts;
}

export function parseServerCapabilities(snap: Partial<SessionSnapshot> | null | undefined): ServerCapabilities {
  if (!isObj(snap)) return { ...DEFAULT_CAPABILITIES };
  const viewerRole = typeof snap.viewer_role === 'string' ? snap.viewer_role.trim().toLowerCase() : '';
  if (viewerRole === 'viewer') {
    return { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true };
  }
  const caps = isObj(snap.capabilities) ? snap.capabilities : null;
  const perms = isObj(snap.permissions) ? snap.permissions : null;

  const editSpeakers = perms?.['edit_speakers'] === true;
  const sendInput = perms?.['send_input'] === true;
  const flagAnomaly = perms?.['flag_anomaly'] === true && caps?.['diagnostics'] !== false;
  const readOnly = !editSpeakers && !sendInput && !flagAnomaly;

  return { editSpeakers, sendInput, flagAnomaly, readOnly };
}

function sanitizeState(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(sanitizeState);
  if (!isObj(v)) return v;
  const out = Object.create(null) as Record<string, unknown>;
  for (const [k, val] of Object.entries(v)) {
    if (!UNSAFE_KEYS.has(k)) out[k] = sanitizeState(val);
  }
  return out;
}

function deepMerge(a: Record<string, unknown>, b: Record<string, unknown>): Record<string, unknown> {
  const out = Object.create(null) as Record<string, unknown>;
  for (const [k, v] of Object.entries(a)) {
    if (!UNSAFE_KEYS.has(k)) out[k] = sanitizeState(v);
  }
  for (const [k, v] of Object.entries(b)) {
    if (UNSAFE_KEYS.has(k)) continue;
    const prev = Object.hasOwn(out, k) ? out[k] : undefined;
    out[k] = isObj(prev) && isObj(v) ? deepMerge(prev, v) : sanitizeState(v);
  }
  return out;
}

const toCard = (raw: Partial<CardItem>, fallbackTs: number): CardItem => ({
  card_id: raw.card_id || `card_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
  plugin: raw.plugin || 'plugin',
  kind: raw.kind || 'info',
  title: raw.title || 'Note',
  body: raw.body ?? '',
  reply_to: optTrimmed(raw.reply_to) ?? null,
  ts: toMs(raw.ts ?? fallbackTs),
  ttl_sec: parseTtl(raw.ttl_sec),
});

function toUserInput(raw: Partial<UserInput>, fallbackTs: number): UserInput | null {
  const text = typeof raw.text === 'string' ? raw.text.trim() : '';
  if (!text) return null;
  return {
    input_id: optTrimmed(raw.input_id) ?? `inp_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
    text,
    modality: raw.modality === 'voice' ? 'voice' : 'text',
    target: optTrimmed(raw.target) ?? null,
    reply_to: optTrimmed(raw.reply_to) ?? null,
    audio_ref: optTrimmed(raw.audio_ref) ?? null,
    ts: toMs(raw.ts ?? fallbackTs),
  };
}

function toMediaPlay(raw: Partial<MediaOut>, fallbackTs: number): MediaOut {
  const priority = typeof raw.priority === 'number' && Number.isFinite(raw.priority) ? raw.priority : 0;
  const sr = typeof raw.sample_rate === 'number' && Number.isFinite(raw.sample_rate) && raw.sample_rate > 0
    ? raw.sample_rate
    : null;
  return {
    media_id: optTrimmed(raw.media_id) ?? `media_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
    action: 'play',
    channel: optTrimmed(raw.channel) ?? 'default',
    priority,
    replace_key: optTrimmed(raw.replace_key) ?? null,
    interrupt: Boolean(raw.interrupt),
    mime: optTrimmed(raw.mime) ?? null,
    sample_rate: sr,
    text: optTrimmed(raw.text) ?? null,
    reply_to: optTrimmed(raw.reply_to) ?? null,
    ttl_sec: parseTtl(raw.ttl_sec),
    ts: toMs(raw.ts ?? fallbackTs),
  };
}

export class SidearStore {
  sessionId: string;
  lastSeq = 0;
  version = 0;
  speakers: Record<string, SpeakerProfile> = Object.create(null) as Record<string, SpeakerProfile>;
  states: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  cards: CardItem[] = [];
  inputs: UserInput[] = [];
  activeMedia: MediaOut | null = null;
  mediaQueue: MediaOut[] = [];
  recentMedia: MediaOut[] = [];
  sessionStatus: SessionStatus | null = null;
  asrMode: string | null = null;
  viewerRole: string | null = null;
  quality: QualitySnapshot | null = null;
  capabilities: ServerCapabilities = { ...DEFAULT_CAPABILITIES };
  transport: TransportState = { kind: 'connecting', detail: 'Connecting…' };

  private segs = new Map<string, TranscriptSegment>();
  private sortedSegs: TranscriptSegment[] | null = null;
  private qualitySig = '';
  private dismissed = new Set<string>();
  private expiryTimer?: ReturnType<typeof setTimeout>;
  private mediaExpiryTimer?: ReturnType<typeof setTimeout>;
  private listeners = new Set<() => void>();

  constructor(sessionId: string) { this.sessionId = sessionId; }

  get isViewer(): boolean {
    return this.viewerRole === 'viewer';
  }

  get canExport(): boolean {
    if (this.isViewer) return false;
    return !this.capabilities.readOnly || this.sessionStatus === 'finished' || this.sessionStatus === 'finishing';
  }

  setQuality(quality: QualitySnapshot | null): void {
    const sig = quality ? JSON.stringify(quality) : '';
    if (sig === this.qualitySig && (quality === null) === (this.quality === null)) return;
    this.quality = quality;
    this.qualitySig = sig;
    this.notify();
  }

  get segments(): TranscriptSegment[] {
    if (!this.sortedSegs) {
      const items = [...this.segs.values()].map((seg, order) => ({ seg, order }));
      items.sort((a, b) => {
        const ta = a.seg.t_session ?? a.seg.t_start;
        const tb = b.seg.t_session ?? b.seg.t_start;
        if (ta !== tb) return ta - tb;
        const sa = a.seg.seq ?? a.order;
        const sb = b.seg.seq ?? b.order;
        if (sa !== sb) return sa - sb;
        return a.order - b.order;
      });
      this.sortedSegs = items.map((item) => item.seg);
    }
    return [...this.sortedSegs];
  }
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
    return this.ownSpeaker(id) ?? (this.speakers[id] = {
      speaker_id: id,
      name: id,
      role: null,
      color: SPEAKER_PALETTE[Object.keys(this.speakers).length % SPEAKER_PALETTE.length] ?? SPEAKER_PALETTE[0],
      merged_into: null,
    });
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

  private upsertSegment(raw: Partial<TranscriptSegment>, isFinal: boolean, eventSeq?: number): boolean {
    if (!raw.seg_id) return false;
    const prev = this.segs.get(raw.seg_id);
    if (prev?.is_final && !isFinal) return false;
    const sid = raw.speaker_id || 'spk_1';
    const track = typeof raw.track === 'string' ? raw.track.trim() : (prev?.track ?? '');
    const tStart = raw.t_start ?? prev?.t_start ?? 0;
    const tEnd = raw.t_end ?? prev?.t_end ?? tStart;
    const tSession = typeof raw.t_session === 'number' && Number.isFinite(raw.t_session)
      ? raw.t_session
      : (prev?.t_session ?? null);
    const evSeq = typeof eventSeq === 'number' && Number.isFinite(eventSeq) && eventSeq > 0 ? eventSeq : undefined;
    const rawSeq = typeof raw.seq === 'number' && Number.isFinite(raw.seq) ? raw.seq : undefined;
    const seq = evSeq ?? rawSeq ?? prev?.seq;
    this.ensureSpeaker(sid);
    this.segs.set(raw.seg_id, {
      seg_id: raw.seg_id, track, speaker_id: sid, text: raw.text ?? '',
      t_start: tStart, t_end: tEnd, t_session: tSession, is_final: isFinal || Boolean(prev?.is_final),
      ...(seq !== undefined ? { seq } : {}),
    });
    if (this.segs.size > MAX_SEGMENTS) this.segs.delete(this.segs.keys().next().value!);
    this.sortedSegs = null;
    return true;
  }

  private upsertInput(item: UserInput): void {
    const next = this.inputs.filter((u) => u.input_id !== item.input_id);
    next.push(item);
    this.inputs = next.length > MAX_INPUTS ? next.slice(-MAX_INPUTS) : next;
  }

  resetSession(sessionId: string): void {
    this.sessionId = sessionId.trim() || 'default';
    this.lastSeq = 0;
    this.speakers = Object.create(null) as Record<string, SpeakerProfile>;
    this.states = Object.create(null) as Record<string, unknown>;
    this.segs.clear();
    this.sortedSegs = null;
    this.dismissed.clear();
    this.cards = [];
    this.inputs = [];
    this.activeMedia = null;
    this.mediaQueue = [];
    this.recentMedia = [];
    this.sessionStatus = null;
    this.asrMode = null;
    this.viewerRole = null;
    this.quality = null;
    this.qualitySig = '';
    this.capabilities = { ...DEFAULT_CAPABILITIES };
    clearTimeout(this.expiryTimer);
    this.expiryTimer = undefined;
    clearTimeout(this.mediaExpiryTimer);
    this.mediaExpiryTimer = undefined;
    this.notify();
  }

  applySnapshot(snap: SessionSnapshot): void {
    const nextSessionId = snap.session_id || this.sessionId;
    if (snap.status === 'finished' && this.sessionStatus !== 'finished') {
      // Render the drained report only after its final poll, never relabel live counters.
      this.quality = null;
      this.qualitySig = '';
    }
    if (nextSessionId !== this.sessionId) {
      this.dismissed.clear();
      this.activeMedia = null;
      this.mediaQueue = [];
      this.recentMedia = [];
      this.quality = null;
      this.qualitySig = '';
      this.scheduleMediaExpiry();
    }
    this.sessionId = nextSessionId;
    this.lastSeq = snap.last_seq ?? 0;
    this.sessionStatus = parseSessionStatus(snap.status);
    this.asrMode = typeof snap.asr_mode === 'string' && snap.asr_mode.trim() ? snap.asr_mode.trim() : null;
    this.viewerRole = typeof snap.viewer_role === 'string' && snap.viewer_role.trim()
      ? snap.viewer_role.trim().toLowerCase()
      : null;
    this.capabilities = parseServerCapabilities(snap);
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
    this.sortedSegs = null;
    for (const s of (snap.segments ?? []).slice(-MAX_SEGMENTS)) this.upsertSegment(s, Boolean(s?.is_final));
    const nextStates = Object.create(null) as Record<string, unknown>;
    if (isObj(snap.states)) {
      for (const [ns, val] of Object.entries(snap.states)) {
        if (ns && !UNSAFE_KEYS.has(ns)) nextStates[ns] = sanitizeState(val);
      }
    }
    this.states = nextStates;

    const now = Date.now();
    this.inputs = [];
    for (const raw of (snap.inputs ?? []).slice(-MAX_INPUTS)) {
      const input = raw ? toUserInput(raw, now) : null;
      if (input) this.upsertInput(input);
    }

    const byId = new Map<string, CardItem>();
    for (const raw of snap.cards ?? []) {
      if (!raw?.card_id || this.dismissed.has(raw.card_id)) continue;
      const c = toCard(raw, now);
      if (isItemExpired(c, now)) byId.delete(c.card_id);
      else byId.set(c.card_id, c);
    }
    this.setCards([...byId.values()].sort((a, b) => b.ts - a.ts).slice(0, MAX_CARDS), true);
  }

  applyEvent(ev: SidearEvent, now = Date.now()): void {
    if (typeof ev.seq === 'number' && ev.seq > 0) {
      if (ev.seq <= this.lastSeq) return;
      this.lastSeq = ev.seq;
    }
    const p = isObj(ev.payload) ? ev.payload : {};
    if (ev.type === 'transcript.delta' || ev.type === 'transcript.final') {
      if (this.upsertSegment(p as unknown as Partial<TranscriptSegment>, ev.type === 'transcript.final', ev.seq)) this.notify();
    } else if (ev.type === 'speaker.updated') {
      this.applySpeakerUpdated(p);
    } else if (ev.type === 'state.patch') {
      const ns = typeof p['namespace'] === 'string' ? p['namespace'] : '';
      if (!ns || UNSAFE_KEYS.has(ns)) return;
      const prev = Object.hasOwn(this.states, ns) ? this.states[ns] : undefined;
      const data = p['data'];
      const nextStates = Object.assign(Object.create(null) as Record<string, unknown>, this.states);
      nextStates[ns] = p['op'] === 'merge' && isObj(prev) && isObj(data)
        ? deepMerge(prev, data)
        : sanitizeState(data);
      this.states = nextStates;
      this.notify();
    } else if (ev.type === 'card.emit') {
      const card = toCard(p as Partial<CardItem>, ev.ts);
      const rest = this.cards.filter((c) => c.card_id !== card.card_id && !isItemExpired(c, now));
      this.dismissed.delete(card.card_id);
      if (isItemExpired(card, now)) return this.setCards(rest);
      this.setCards([card, ...rest].slice(0, MAX_CARDS), true);
    } else if (ev.type === 'user.input') {
      const input = toUserInput(p as Partial<UserInput>, ev.ts);
      if (!input) return;
      this.upsertInput(input);
      this.notify();
    } else if (ev.type === 'media.out') {
      this.applyMediaOut(p, ev.ts, now);
    }
  }

  private applyMediaOut(p: Record<string, unknown>, fallbackTs: number, now: number): void {
    const action = optTrimmed(p['action']) ?? 'play';
    if (action === 'stop') {
      this.stopMedia({
        channel: optTrimmed(p['channel']) ?? null,
        media_id: optTrimmed(p['media_id']) ?? null,
      }, now);
      return;
    }
    if (action !== 'play') return;

    const prevQueueLen = this.mediaQueue.length;
    this.mediaQueue = this.mediaQueue.filter((q) => !isItemExpired(q, now));
    const item = toMediaPlay(p as Partial<MediaOut>, fallbackTs);
    if (isItemExpired(item, now)) {
      if (this.mediaQueue.length !== prevQueueLen) this.notify();
      return;
    }

    this.mediaQueue = this.mediaQueue.filter(
      (q) => q.media_id !== item.media_id && (item.replace_key == null || q.replace_key !== item.replace_key),
    );

    if (this.activeMedia === null || item.interrupt || this.activeMedia.media_id === item.media_id) {
      this.activeMedia = item;
      this.recordRecentMedia(item);
    } else {
      const idx = this.mediaQueue.findIndex((q) => q.priority < item.priority);
      if (idx === -1) this.mediaQueue.push(item);
      else this.mediaQueue.splice(idx, 0, item);
      if (this.mediaQueue.length > MAX_MEDIA_QUEUE) this.mediaQueue.length = MAX_MEDIA_QUEUE;
    }
    this.scheduleMediaExpiry(now);
    this.notify();
  }

  private scheduleMediaExpiry(now = Date.now()): void {
    clearTimeout(this.mediaExpiryTimer);
    this.mediaExpiryTimer = undefined;
    const m = this.activeMedia;
    if (!m || m.ttl_sec == null) return;
    const delay = Math.min(MAX_TIMEOUT_MS, Math.max(50, m.ts + m.ttl_sec * 1000 - now));
    this.mediaExpiryTimer = setTimeout(() => this.pruneExpiredMedia(), delay);
  }

  pruneExpiredMedia(now = Date.now()): void {
    const prevQueueLen = this.mediaQueue.length;
    this.mediaQueue = this.mediaQueue.filter((q) => !isItemExpired(q, now));
    let changed = this.mediaQueue.length !== prevQueueLen;
    if (this.activeMedia && isItemExpired(this.activeMedia, now)) {
      this.promoteNextMedia(now);
      changed = true;
    }
    this.scheduleMediaExpiry(now);
    if (changed) this.notify();
  }

  private recordRecentMedia(item: MediaOut): void {
    const rest = this.recentMedia.filter((m) => m.media_id !== item.media_id);
    this.recentMedia = [item, ...rest].slice(0, MAX_RECENT_MEDIA);
  }

  private promoteNextMedia(now: number): void {
    this.activeMedia = null;
    while (this.mediaQueue.length > 0) {
      const next = this.mediaQueue.shift()!;
      if (!isItemExpired(next, now)) {
        this.activeMedia = next;
        this.recordRecentMedia(next);
        return;
      }
    }
  }

  completeMedia(mediaId?: string, now = Date.now()): void {
    if (!this.activeMedia) return;
    if (mediaId != null && this.activeMedia.media_id !== mediaId) return;
    this.promoteNextMedia(now);
    this.scheduleMediaExpiry(now);
    this.notify();
  }

  stopMedia(opts?: MediaStopRequest, now = Date.now()): void {
    const channel = optTrimmed(opts?.channel) ?? null;
    const mediaId = optTrimmed(opts?.media_id) ?? null;
    const matches = (m: MediaOut): boolean => {
      if (mediaId != null) return m.media_id === mediaId;
      if (channel != null && channel !== '*') return m.channel === channel;
      return true;
    };

    const prevActive = this.activeMedia;
    const prevQueueLen = this.mediaQueue.length;
    this.mediaQueue = this.mediaQueue.filter((q) => !matches(q) && !isItemExpired(q, now));

    let changed = this.mediaQueue.length !== prevQueueLen;
    if (prevActive && matches(prevActive)) {
      this.promoteNextMedia(now);
      changed = true;
    }
    this.scheduleMediaExpiry(now);
    if (changed) this.notify();
  }

  private applySpeakerUpdated(p: Record<string, unknown>): void {
    const id = typeof p['speaker_id'] === 'string' ? p['speaker_id'].trim() : '';
    if (!id) return;
    const src = this.ensureSpeaker(id);
    let target = this.ensureSpeaker(this.resolveSpeakerId(id));
    const segId = typeof p['seg_id'] === 'string' ? p['seg_id'].trim() : '';
    if (segId) {
      const seg = this.segs.get(segId);
      if (seg) {
        this.segs.set(segId, { ...seg, speaker_id: target.speaker_id });
        this.sortedSegs = null;
      }
    }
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
  pruneExpiredCards(now = Date.now()): void { this.setCards(this.cards.filter((c) => !isItemExpired(c, now))); }
  private setCards(next: CardItem[], force = false): void {
    const changed = force || next.length !== this.cards.length;
    this.cards = next;
    clearTimeout(this.expiryTimer);
    this.expiryTimer = undefined;
    const earliest = next.reduce((m, c) => (c.ttl_sec != null ? Math.min(m, c.ts + c.ttl_sec * 1000) : m), Infinity);
    if (Number.isFinite(earliest)) this.expiryTimer = setTimeout(() => this.pruneExpiredCards(), Math.min(MAX_TIMEOUT_MS, Math.max(50, earliest - Date.now())));
    if (changed) this.notify();
  }
  dispose(): void { clearTimeout(this.expiryTimer); clearTimeout(this.mediaExpiryTimer); this.listeners.clear(); }
}
