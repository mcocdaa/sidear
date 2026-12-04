import type {
  CardItem,
  SessionSnapshot,
  SidearEvent,
  SpeakerProfile,
  StoreChange,
  TranscriptSegment,
  TranscriptTurn,
  TransportState,
} from './types.ts';

export const SPEAKER_PALETTE = [
  '#2563eb', // blue
  '#0d9488', // teal
  '#d97706', // amber
  '#9333ea', // purple
  '#e11d48', // rose
  '#059669', // emerald
  '#4f46e5', // indigo
  '#c2410c', // orange
] as const;

const MAX_CARDS = 40;
const MAX_SEGMENTS = 1200;

type Listener = (change: StoreChange) => void;

function hashString(input: string): number {
  let h = 2166136261;
  for (let i = 0; i < input.length; i += 1) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

export function pickSpeakerColor(speakerId: string): string {
  const index = hashString(speakerId) % SPEAKER_PALETTE.length;
  return SPEAKER_PALETTE[index] ?? SPEAKER_PALETTE[0];
}

export function defaultSpeakerName(speakerId: string): string {
  const trimmed = speakerId.trim();
  if (!trimmed) return 'Speaker';
  const match = /^(?:([a-z]+):)?spk[_-]?(\d+)$/i.exec(trimmed);
  if (match) {
    const num = match[2] ?? '1';
    const trackPrefix = match[1]?.toLowerCase();
    if (trackPrefix === 'mic') return `Mic · Speaker ${num}`;
    if (trackPrefix === 'sys' || trackPrefix === 'system') return `System · Speaker ${num}`;
    return `Speaker ${num}`;
  }
  return trimmed.replace(/[_-]+/g, ' ');
}

export function normalizeTsMs(ts: unknown): number {
  if (typeof ts !== 'number' || !Number.isFinite(ts) || ts <= 0) {
    return Date.now();
  }
  return ts < 1e12 ? Math.round(ts * 1000) : Math.round(ts);
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function deepMerge(
  target: Record<string, unknown>,
  patch: Record<string, unknown>,
): Record<string, unknown> {
  const next: Record<string, unknown> = { ...target };
  for (const [key, val] of Object.entries(patch)) {
    const existing = next[key];
    if (isPlainObject(existing) && isPlainObject(val)) {
      next[key] = deepMerge(existing, val);
    } else {
      next[key] = val;
    }
  }
  return next;
}

function asString(value: unknown, fallback = ''): string {
  return typeof value === 'string' ? value : fallback;
}

function asNumber(value: unknown, fallback = 0): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : fallback;
}

export class SidearStore {
  sessionId: string;
  lastSeq = 0;
  eventsCount = 0;
  speakers: Record<string, SpeakerProfile> = {};
  segments: TranscriptSegment[] = [];
  states: Record<string, unknown> = {};
  stateUpdatedAt: Record<string, number> = {};
  cards: CardItem[] = [];
  transport: TransportState = {
    kind: 'connecting',
    detail: 'Connecting to Sidear core…',
    attempt: 0,
  };

  private segmentIndexById = new Map<string, number>();
  private dismissedCardIds = new Set<string>();
  private cardTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private listeners = new Set<Listener>();

  constructor(sessionId: string) {
    this.sessionId = sessionId;
  }

  subscribe(listener: Listener): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  private emit(change: StoreChange): void {
    for (const listener of this.listeners) {
      listener(change);
    }
  }

  setTransport(next: TransportState): void {
    if (
      this.transport.kind === next.kind &&
      this.transport.detail === next.detail &&
      this.transport.attempt === next.attempt
    ) {
      return;
    }
    this.transport = next;
    this.emit({ kind: 'transport' });
  }

  resolveSpeakerId(rawId: string): string {
    let current = rawId;
    const visited = new Set<string>();
    while (current && !visited.has(current)) {
      visited.add(current);
      const profile = this.speakers[current];
      const next = profile?.merged_into;
      if (!next || next === current) break;
      current = next;
    }
    return current || rawId;
  }

  private ensureSpeakerRecord(speakerId: string): SpeakerProfile {
    const existing = this.speakers[speakerId];
    if (existing) {
      if (!existing.color) existing.color = pickSpeakerColor(speakerId);
      if (!existing.name) existing.name = defaultSpeakerName(speakerId);
      return existing;
    }
    const created: SpeakerProfile = {
      speaker_id: speakerId,
      name: defaultSpeakerName(speakerId),
      role: null,
      color: pickSpeakerColor(speakerId),
      merged_into: null,
    };
    this.speakers[speakerId] = created;
    return created;
  }

  getResolvedSpeaker(rawId: string): SpeakerProfile {
    const canonicalId = this.resolveSpeakerId(rawId);
    const existing = this.speakers[canonicalId];
    if (existing) {
      return {
        ...existing,
        name: existing.name || defaultSpeakerName(canonicalId),
        color: existing.color || pickSpeakerColor(canonicalId),
      };
    }
    return {
      speaker_id: canonicalId,
      name: defaultSpeakerName(canonicalId),
      role: null,
      color: pickSpeakerColor(canonicalId),
      merged_into: null,
    };
  }

  getAliasesFor(canonicalId: string): string[] {
    const aliases: string[] = [];
    for (const speakerId of Object.keys(this.speakers)) {
      if (speakerId !== canonicalId && this.resolveSpeakerId(speakerId) === canonicalId) {
        aliases.push(speakerId);
      }
    }
    return aliases.sort();
  }

  getSpeakerTracks(canonicalId: string): string[] {
    const tracks = new Set<string>();
    for (const seg of this.segments) {
      if (this.resolveSpeakerId(seg.speaker_id) === canonicalId && seg.track) {
        tracks.add(seg.track);
      }
    }
    if (tracks.size === 0) {
      const prefix = canonicalId.split(':')[0]?.toLowerCase();
      if (prefix === 'mic' || prefix === 'sys' || prefix === 'system' || prefix === 'file') {
        tracks.add(prefix === 'sys' ? 'system' : prefix);
      }
    }
    return [...tracks];
  }

  getActiveSpeakers(): SpeakerProfile[] {
    const ids = new Set<string>();
    for (const id of Object.keys(this.speakers)) {
      ids.add(this.resolveSpeakerId(id));
    }
    for (const seg of this.segments) {
      ids.add(this.resolveSpeakerId(seg.speaker_id));
    }
    return [...ids]
      .map((id) => this.getResolvedSpeaker(id))
      .sort((a, b) => a.name.localeCompare(b.name));
  }

  getGroupedTurns(): TranscriptTurn[] {
    const turns: TranscriptTurn[] = [];
    for (const seg of this.segments) {
      const speaker = this.getResolvedSpeaker(seg.speaker_id);
      const prev = turns[turns.length - 1];
      if (
        prev &&
        prev.speaker.speaker_id === speaker.speaker_id &&
        prev.track === seg.track
      ) {
        prev.segments.push(seg);
        if (seg.t_end > prev.tEnd) prev.tEnd = seg.t_end;
      } else {
        turns.push({
          key: `${seg.seg_id}:${speaker.speaker_id}:${seg.track}`,
          speaker,
          track: seg.track,
          tStart: seg.t_start,
          tEnd: seg.t_end,
          segments: [seg],
        });
      }
    }
    return turns;
  }

  applySnapshot(snapshot: SessionSnapshot): void {
    this.clearCardTimers();
    this.sessionId = snapshot.session_id || this.sessionId;
    this.lastSeq = typeof snapshot.last_seq === 'number' ? snapshot.last_seq : 0;
    this.eventsCount = typeof snapshot.events_count === 'number' ? snapshot.events_count : 0;

    const nextSpeakers: Record<string, SpeakerProfile> = {};
    for (const [id, profile] of Object.entries(snapshot.speakers ?? {})) {
      const speakerId = profile.speaker_id || id;
      nextSpeakers[speakerId] = {
        speaker_id: speakerId,
        name: profile.name || defaultSpeakerName(speakerId),
        role: profile.role ?? null,
        color: profile.color || pickSpeakerColor(speakerId),
        merged_into: profile.merged_into ?? null,
      };
    }
    this.speakers = nextSpeakers;

    const incomingSegments = Array.isArray(snapshot.segments) ? snapshot.segments : [];
    const trimmed =
      incomingSegments.length > MAX_SEGMENTS
        ? incomingSegments.slice(incomingSegments.length - MAX_SEGMENTS)
        : incomingSegments.slice();

    this.segments = trimmed.map((seg) => {
      const speakerId = seg.speaker_id || 'spk_1';
      this.ensureSpeakerRecord(speakerId);
      return {
        seg_id: seg.seg_id,
        track: seg.track || 'file',
        speaker_id: speakerId,
        text: seg.text ?? '',
        t_start: asNumber(seg.t_start, 0),
        t_end: asNumber(seg.t_end, 0),
        is_final: Boolean(seg.is_final),
      };
    });
    this.rebuildSegmentIndex();

    this.states = isPlainObject(snapshot.states) ? { ...snapshot.states } : {};
    const now = Date.now();
    this.stateUpdatedAt = {};
    for (const ns of Object.keys(this.states)) {
      this.stateUpdatedAt[ns] = now;
    }

    const validCards: CardItem[] = [];
    for (const raw of snapshot.cards ?? []) {
      if (!raw || !raw.card_id || this.dismissedCardIds.has(raw.card_id)) continue;
      const tsMs = normalizeTsMs(raw.ts);
      const ttl = typeof raw.ttl_sec === 'number' && raw.ttl_sec > 0 ? raw.ttl_sec : null;
      if (ttl !== null && tsMs + ttl * 1000 <= now) {
        continue;
      }
      validCards.push({
        card_id: raw.card_id,
        plugin: raw.plugin || 'plugin',
        kind: raw.kind || 'info',
        title: raw.title || 'Note',
        body: raw.body || '',
        ts: tsMs,
        ttl_sec: ttl,
      });
    }

    validCards.sort((a, b) => b.ts - a.ts);
    this.cards = validCards.slice(0, MAX_CARDS);
    for (const card of this.cards) {
      this.scheduleCardExpiry(card);
    }

    this.emit({ kind: 'snapshot' });
  }

  applyEvent(event: SidearEvent): void {
    if (typeof event.seq === 'number' && event.seq > 0) {
      if (event.seq <= this.lastSeq) return;
      this.lastSeq = event.seq;
    }
    this.eventsCount += 1;

    const payload = isPlainObject(event.payload) ? event.payload : {};

    switch (event.type) {
      case 'transcript.delta':
      case 'transcript.final':
        this.applyTranscriptEvent(payload, event.type === 'transcript.final');
        return;

      case 'speaker.updated':
        this.applySpeakerUpdatedEvent(payload);
        return;

      case 'state.patch':
        this.applyStatePatchEvent(payload);
        return;

      case 'card.emit':
        this.applyCardEmitEvent(payload, event.ts);
        return;

      case 'audio.chunk':
      case 'media.out':
        this.emit({ kind: 'meta' });
        return;
    }
  }

  private applyTranscriptEvent(payload: Record<string, unknown>, isFinal: boolean): void {
    const segId = asString(payload['seg_id']);
    if (!segId) return;
    const track = asString(payload['track'], 'file');
    const speakerId = asString(payload['speaker_id'], 'spk_1');
    const text = asString(payload['text']);
    const tStart = asNumber(payload['t_start'], 0);
    const tEnd = asNumber(payload['t_end'], tStart);

    this.ensureSpeakerRecord(speakerId);

    const existingIdx = this.segmentIndexById.get(segId);
    if (existingIdx !== undefined) {
      const existing = this.segments[existingIdx];
      if (existing) {
        if (existing.is_final && !isFinal) {
          return;
        }
        const wasFinal = existing.is_final;
        const isHotDelta =
          !isFinal &&
          !wasFinal &&
          existingIdx === this.segments.length - 1 &&
          existing.speaker_id === speakerId &&
          existing.track === track;

        existing.text = text;
        existing.speaker_id = speakerId;
        existing.track = track;
        existing.t_start = tStart;
        existing.t_end = tEnd;
        existing.is_final = isFinal || wasFinal;

        if (isHotDelta) {
          this.emit({ kind: 'delta_text', segId, segment: existing });
        } else {
          this.emit({
            kind: 'transcript',
            segId,
            segment: existing,
            finalized: !wasFinal && existing.is_final,
          });
        }
        return;
      }
    }

    const created: TranscriptSegment = {
      seg_id: segId,
      track,
      speaker_id: speakerId,
      text,
      t_start: tStart,
      t_end: tEnd,
      is_final: isFinal,
    };
    this.segments.push(created);
    if (this.segments.length > MAX_SEGMENTS) {
      this.segments.shift();
      this.rebuildSegmentIndex();
    } else {
      this.segmentIndexById.set(segId, this.segments.length - 1);
    }

    this.emit({
      kind: 'transcript',
      segId,
      segment: created,
      finalized: isFinal,
    });
  }

  private applySpeakerUpdatedEvent(payload: Record<string, unknown>): void {
    const speakerId = asString(payload['speaker_id']);
    if (!speakerId) return;

    const src = this.ensureSpeakerRecord(speakerId);
    let target = src;

    const mergeKey = 'merge_into' in payload ? 'merge_into' : 'merged_into' in payload ? 'merged_into' : null;
    if (mergeKey !== null) {
      const mergeVal = payload[mergeKey];
      if (typeof mergeVal === 'string' && mergeVal.trim() && mergeVal.trim() !== speakerId) {
        const dstId = this.resolveSpeakerId(mergeVal.trim());
        if (dstId !== speakerId) {
          const dst = this.ensureSpeakerRecord(dstId);
          src.merged_into = dstId;
          for (const prof of Object.values(this.speakers)) {
            if (prof.merged_into === speakerId) {
              prof.merged_into = dstId;
            }
          }
          target = dst;
        }
      } else if (mergeVal === null || mergeVal === '') {
        src.merged_into = null;
        target = src;
      }
    } else {
      target = this.ensureSpeakerRecord(this.resolveSpeakerId(speakerId));
    }

    if (typeof payload['name'] === 'string' && payload['name'].trim()) {
      target.name = payload['name'].trim();
    }
    if ('role' in payload) {
      const rawRole = payload['role'];
      target.role = typeof rawRole === 'string' && rawRole.trim() ? rawRole.trim() : null;
    }
    if (typeof payload['color'] === 'string' && payload['color'].trim()) {
      target.color = payload['color'].trim();
    }

    this.emit({ kind: 'speaker', speakerId: target.speaker_id });
  }

  applyLocalSpeakerUpdate(speakerId: string, update: Partial<SpeakerProfile> & { merge_into?: string | null }): void {
    this.applySpeakerUpdatedEvent({
      speaker_id: speakerId,
      ...update,
    });
  }

  private applyStatePatchEvent(payload: Record<string, unknown>): void {
    const namespace = asString(payload['namespace']);
    if (!namespace) return;
    const op = payload['op'] === 'merge' ? 'merge' : 'replace';
    const data = payload['data'];

    const prev = this.states[namespace];
    if (op === 'merge' && isPlainObject(prev) && isPlainObject(data)) {
      this.states[namespace] = deepMerge(prev, data);
    } else {
      this.states[namespace] = data;
    }
    this.stateUpdatedAt[namespace] = Date.now();
    this.emit({ kind: 'state', namespace });
  }

  private applyCardEmitEvent(payload: Record<string, unknown>, eventTs: number): void {
    const cardId = asString(payload['card_id']) || `card_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const ttlRaw = payload['ttl_sec'];
    const ttl = typeof ttlRaw === 'number' && Number.isFinite(ttlRaw) && ttlRaw > 0 ? ttlRaw : null;

    const card: CardItem = {
      card_id: cardId,
      plugin: asString(payload['plugin'], 'plugin'),
      kind: asString(payload['kind'], 'info'),
      title: asString(payload['title'], 'Note'),
      body: asString(payload['body']),
      ts: normalizeTsMs(payload['ts'] ?? eventTs),
      ttl_sec: ttl,
    };

    this.dismissedCardIds.delete(cardId);
    const existingIdx = this.cards.findIndex((c) => c.card_id === cardId);
    if (existingIdx >= 0) {
      this.cards.splice(existingIdx, 1);
    }
    this.cards.unshift(card);

    if (this.cards.length > MAX_CARDS) {
      const removed = this.cards.splice(MAX_CARDS);
      for (const old of removed) {
        this.clearTimer(old.card_id);
      }
    }

    this.scheduleCardExpiry(card);
    this.emit({ kind: 'card', cardId });
  }

  dismissCard(cardId: string): void {
    this.clearTimer(cardId);
    this.dismissedCardIds.add(cardId);
    const prevLen = this.cards.length;
    this.cards = this.cards.filter((c) => c.card_id !== cardId);
    if (this.cards.length !== prevLen) {
      this.emit({ kind: 'card', cardId });
    }
  }

  clearCards(): void {
    if (this.cards.length === 0) return;
    for (const card of this.cards) {
      this.dismissedCardIds.add(card.card_id);
      this.clearTimer(card.card_id);
    }
    this.cards = [];
    this.emit({ kind: 'card' });
  }

  private scheduleCardExpiry(card: CardItem): void {
    this.clearTimer(card.card_id);
    if (!card.ttl_sec || card.ttl_sec <= 0) return;
    const remainingMs = Math.max(250, card.ts + card.ttl_sec * 1000 - Date.now());
    const timer = setTimeout(() => {
      this.cardTimers.delete(card.card_id);
      const prevLen = this.cards.length;
      this.cards = this.cards.filter((c) => c.card_id !== card.card_id);
      if (this.cards.length !== prevLen) {
        this.emit({ kind: 'card', cardId: card.card_id });
      }
    }, remainingMs);
    this.cardTimers.set(card.card_id, timer);
  }

  private clearTimer(cardId: string): void {
    const existing = this.cardTimers.get(cardId);
    if (existing !== undefined) {
      clearTimeout(existing);
      this.cardTimers.delete(cardId);
    }
  }

  private clearCardTimers(): void {
    for (const timer of this.cardTimers.values()) {
      clearTimeout(timer);
    }
    this.cardTimers.clear();
  }

  private rebuildSegmentIndex(): void {
    this.segmentIndexById.clear();
    for (let i = 0; i < this.segments.length; i += 1) {
      const seg = this.segments[i];
      if (seg) this.segmentIndexById.set(seg.seg_id, i);
    }
  }

  dispose(): void {
    this.clearCardTimers();
    this.listeners.clear();
  }
}
