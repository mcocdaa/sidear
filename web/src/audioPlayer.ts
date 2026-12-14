const DEFAULT_PCM_RATE = 24_000;
const RAW_PCM_RE = /^audio\/(?:pcm|l16)(?:\s*;|$)/i;
const BIG_ENDIAN_RE = /^audio\/l16(?:\s*;|$)/i;
const abortErr = () => new DOMException('Playback aborted', 'AbortError');

export interface PlayOptions {
  mime?: string | null;
  sampleRate?: number | null;
}

export const isRawPcmMime = (mime?: string | null): boolean => RAW_PCM_RE.test((mime ?? '').trim());

export function parseSampleRate(header: string | null, mime?: string | null, fallback?: number | null): number {
  const candidates = [
    header ? Number(header.trim()) : NaN,
    Number(/;\s*rate=(\d+)/i.exec(mime ?? '')?.[1] ?? NaN),
    typeof fallback === 'number' ? fallback : NaN,
  ];
  for (const n of candidates) if (Number.isFinite(n) && n > 0) return Math.round(n);
  return DEFAULT_PCM_RATE;
}

export function decodePcmChunk(
  chunk: Uint8Array,
  carry: number | null,
  littleEndian: boolean,
): { samples: Float32Array<ArrayBuffer>; carry: number | null } {
  let data = chunk;
  let nextCarry: number | null = carry;
  if (nextCarry !== null) {
    const merged = new Uint8Array(chunk.byteLength + 1);
    merged[0] = nextCarry;
    merged.set(chunk, 1);
    data = merged;
    nextCarry = null;
  }
  const aligned = data.byteLength & ~1;
  if (data.byteLength > aligned) nextCarry = data[aligned] ?? null;
  const count = aligned >> 1;
  const samples = new Float32Array(count);
  if (count > 0) {
    const view = new DataView(data.buffer, data.byteOffset, aligned);
    for (let i = 0; i < count; i += 1) samples[i] = view.getInt16(i * 2, littleEndian) / 32768;
  }
  return { samples, carry: nextCarry };
}

export class WebAudioPlayer {
  private ctx: AudioContext | null = null;
  private abort: AbortController | null = null;
  private sources = new Set<AudioBufferSourceNode>();
  private audioEl: HTMLAudioElement | null = null;
  private cancelWait: (() => void) | null = null;
  private gen = 0;

  private ensureContext(): AudioContext {
    if (!this.ctx || this.ctx.state === 'closed') {
      const Ctor = globalThis.AudioContext
        ?? (globalThis as { webkitAudioContext?: typeof AudioContext }).webkitAudioContext;
      if (!Ctor) throw new Error('Web Audio API is not supported in this browser.');
      this.ctx = new Ctor();
    }
    return this.ctx;
  }

  unlock(): void {
    try {
      const ctx = this.ensureContext();
      if (ctx.state === 'suspended') void ctx.resume().catch(() => undefined);
    } catch { /* surfaced when playback runs */ }
  }

  stop(): void {
    this.gen += 1;
    this.abort?.abort();
    this.abort = null;
    for (const src of this.sources) {
      src.onended = null;
      try { src.stop(); } catch { /* already stopped */ }
      try { src.disconnect(); } catch { /* already disconnected */ }
    }
    this.sources.clear();
    if (this.audioEl) {
      const el = this.audioEl;
      this.audioEl = null;
      el.onended = el.onerror = null;
      el.pause();
      el.removeAttribute('src');
      el.load();
    }
    const cancel = this.cancelWait;
    this.cancelWait = null;
    cancel?.();
  }

  dispose(): void {
    this.stop();
    const ctx = this.ctx;
    this.ctx = null;
    if (ctx && ctx.state !== 'closed') void ctx.close().catch(() => undefined);
  }

  play(url: string, opts: PlayOptions = {}): Promise<void> {
    this.stop();
    const gen = this.gen;
    return isRawPcmMime(opts.mime) ? this.playPcm(gen, url, opts) : this.playElement(gen, url);
  }

  private async playPcm(gen: number, url: string, opts: PlayOptions): Promise<void> {
    const ctx = this.ensureContext();
    if (ctx.state === 'suspended') {
      await Promise.race([ctx.resume().catch(() => undefined), new Promise<void>((r) => setTimeout(r, 150))]);
    }
    if (gen !== this.gen) throw abortErr();
    if (ctx.state !== 'running') throw new DOMException('Autoplay blocked', 'NotAllowedError');

    const ac = new AbortController();
    this.abort = ac;
    const res = await fetch(url, { signal: ac.signal, credentials: 'same-origin' });
    if (gen !== this.gen) throw abortErr();
    if (!res.ok) throw new Error(`Audio stream HTTP ${res.status}`);

    const contentType = res.headers.get('content-type') || opts.mime || 'audio/pcm';
    const sampleRate = parseSampleRate(res.headers.get('x-sidear-sample-rate'), contentType, opts.sampleRate);
    const littleEndian = !BIG_ENDIAN_RE.test(contentType.trim());
    const reader = res.body?.getReader();
    if (!reader) throw new Error('Audio stream response has no readable body.');

    let carry: number | null = null;
    let nextTime = 0;
    let streamDone = false;
    let finishDrain!: () => void;
    const drained = new Promise<void>((r) => { finishDrain = r; });
    const maybeDrain = () => { if (streamDone && this.sources.size === 0) finishDrain(); };

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (gen !== this.gen) throw abortErr();
        if (done) break;
        if (!value?.byteLength) continue;

        const decoded = decodePcmChunk(value, carry, littleEndian);
        carry = decoded.carry;
        if (decoded.samples.length === 0) continue;

        const buf = ctx.createBuffer(1, decoded.samples.length, sampleRate);
        buf.getChannelData(0).set(decoded.samples);
        const src = ctx.createBufferSource();
        src.buffer = buf;
        src.connect(ctx.destination);
        const startAt = Math.max(ctx.currentTime + 0.015, nextTime);
        src.start(startAt);
        nextTime = startAt + buf.duration;
        this.sources.add(src);
        src.onended = () => {
          this.sources.delete(src);
          if (gen === this.gen) maybeDrain();
        };
      }
    } catch (err) {
      void reader.cancel().catch(() => undefined);
      throw err;
    } finally {
      if (this.abort === ac) this.abort = null;
    }

    if (gen !== this.gen) throw abortErr();
    streamDone = true;
    maybeDrain();
    await new Promise<void>((resolve, reject) => {
      const onCancel = () => reject(abortErr());
      this.cancelWait = onCancel;
      void drained.then(() => {
        if (this.cancelWait === onCancel) this.cancelWait = null;
        resolve();
      });
    });
  }

  private playElement(gen: number, url: string): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const el = new Audio(url);
      this.audioEl = el;
      const done = (err?: unknown) => {
        if (this.audioEl === el) this.audioEl = null;
        if (this.cancelWait === abort) this.cancelWait = null;
        el.onended = el.onerror = null;
        if (err) reject(err);
        else resolve();
      };
      const abort = () => done(abortErr());
      this.cancelWait = abort;
      el.onended = () => done();
      el.onerror = () => done(new Error(el.error?.message || 'Audio playback failed'));
      void el.play().catch((err: unknown) => done(gen !== this.gen ? abortErr() : err));
    });
  }
}
