import type { ComponentType } from 'preact';
import type { TrackState } from '../lib/hostBridge.ts';
import { IconFileAudio, IconMic, IconSpeaker, IconWaves } from './icons.tsx';

export interface AudioSourceSpec {
  key: string;
  label: string;
  shortLabel: string;
  color: string;
  Icon: ComponentType<{ class?: string }>;
}

const KNOWN_SOURCES: Readonly<Record<string, AudioSourceSpec>> = {
  mic: {
    key: 'mic',
    label: 'Microphone',
    shortLabel: 'Mic',
    color: 'var(--src-mic)',
    Icon: IconMic,
  },
  sys: {
    key: 'sys',
    label: 'System audio',
    shortLabel: 'System',
    color: 'var(--src-sys)',
    Icon: IconSpeaker,
  },
  file: {
    key: 'file',
    label: 'Audio file',
    shortLabel: 'File',
    color: 'var(--src-file)',
    Icon: IconFileAudio,
  },
};

export function getAudioSourceSpec(track?: string | null): AudioSourceSpec {
  const key = (track ?? '').trim().toLowerCase();
  const known = KNOWN_SOURCES[key];
  if (known) return known;
  return {
    key: key || 'audio',
    label: key ? key.toUpperCase() : 'Audio source',
    shortLabel: key || 'Audio',
    color: 'var(--accent)',
    Icon: IconWaves,
  };
}

/**
 * Dual-layer monochrome SVG whose colored foreground rises smoothly from the
 * bottom according to live perceptual volume (0..1).
 */
export function SourceLevelGlyph({
  track,
  level = 0,
  enabled = true,
  state = 'idle',
  class: cls,
}: {
  track: string;
  level?: number;
  enabled?: boolean;
  state?: TrackState;
  class?: string;
}) {
  const spec = getAudioSourceSpec(track);
  const clamped = enabled ? Math.max(0, Math.min(1, Number.isFinite(level) ? level : 0)) : 0;
  const faultClass = state === 'failed'
    ? ' is-failed'
    : state === 'reopening'
      ? ' is-reopening'
      : '';

  return (
    <span
      class={`source-glyph${enabled ? '' : ' is-off'}${faultClass}${cls ? ` ${cls}` : ''}`}
      style={{
        '--src-color': spec.color,
        '--lvl': clamped.toFixed(3),
      } as Record<string, string>}
      aria-hidden="true"
    >
      <span class="source-glyph-base"><spec.Icon /></span>
      <span class="source-glyph-fill"><spec.Icon /></span>
    </span>
  );
}
