export const ALL_EVENT_TYPES = [
  'audio.chunk',
  'transcript.delta',
  'transcript.final',
  'speaker.updated',
  'state.patch',
  'card.emit',
  'media.out',
] as const;

export type EventType = (typeof ALL_EVENT_TYPES)[number];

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
  events_count: number;
}

export interface SidearEvent {
  seq: number;
  ts: number;
  session_id: string;
  type: EventType;
  source: string;
  payload: Record<string, unknown>;
}

export interface SpeakerUpdateRequest {
  name?: string;
  role?: string;
  color?: string;
  merge_into?: string | null;
}

export interface TranscriptTurn {
  key: string;
  speaker: SpeakerProfile;
  track: string;
  tStart: number;
  tEnd: number;
  segments: TranscriptSegment[];
}

export type TransportKind = 'connecting' | 'ws' | 'sse' | 'reconnecting' | 'error';

export interface TransportState {
  kind: TransportKind;
  detail: string;
  attempt: number;
}

export interface SinkConfig {
  apiBase: string;
  sessionId: string;
}

export type StoreChange =
  | { kind: 'snapshot' }
  | { kind: 'delta_text'; segId: string; segment: TranscriptSegment }
  | { kind: 'transcript'; segId: string; segment: TranscriptSegment; finalized: boolean }
  | { kind: 'speaker'; speakerId: string }
  | { kind: 'state'; namespace: string }
  | { kind: 'card'; cardId?: string }
  | { kind: 'meta' }
  | { kind: 'transport' };
