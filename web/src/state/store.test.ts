import test from 'node:test';
import assert from 'node:assert/strict';
import { decodePcmChunk, isRawPcmMime, parseSampleRate } from '../lib/audioPlayer.ts';
import { CaptionScroll } from '../lib/captionScroll.ts';
import {
  SidearClient,
  applyBrowserPairResult,
  extractHashPairCode,
  generateSessionId,
  persistBrowserSessionInUrl,
  prepareSessionForCapture,
  redeemBrowserPairCode,
  resolveSinkConfig,
  type ClientRequestError,
  type HistoryLike,
  type LocationLike,
  type PrepareSessionError,
} from '../lib/client.ts';
import {
  DEFAULT_DESKTOP_CONFIG,
  captureWarnings,
  createHostBridge,
  createIdleTelemetry,
  describeDesktopPairingState,
  extractLocalCaptureAlerts,
  isTauriRuntime,
  perceptualMeterLevel,
  serverOriginKey,
  type AudioDevice,
  type DesktopConfig,
  type DesktopPairResult,
  type HostInfo,
  type ServerCheckResult,
  type ServerHttpResponse,
  type TauriEvent,
  type TauriGlobal,
  type TelemetrySnapshot,
} from '../lib/hostBridge.ts';
import {
  LIVE_EVENT_TYPES,
  SPEAKER_PALETTE,
  SidearStore,
  describeTrack,
  isUnassigned,
  extractQualityAlerts,
  isFaultAlertCard,
  parseServerCapabilities,
  sanitizeColor,
  type QualitySnapshot,
  type SessionSnapshot,
  type SidearEvent,
} from './store.ts';

function ev(seq: number, type: string, payload: Record<string, unknown>, ts = Date.now() / 1000): SidearEvent {
  return { seq, ts, session_id: 'demo', type, source: 'test', payload };
}

function runningSnapshot(overrides: Partial<SessionSnapshot> = {}): SessionSnapshot {
  return {
    session_id: 'demo',
    status: 'running',
    asr_mode: 'deepseek-diarized',
    last_seq: 0,
    speakers: {},
    segments: [],
    states: {},
    cards: [],
    permissions: { edit_speakers: true, send_input: true, flag_anomaly: false },
    capabilities: { diagnostics: false },
    ...overrides,
  };
}

function flushMicrotasks(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

test('live captions follow delayed scroll events and preserve manual reading until resumed', () => {
  const scroll = new CaptionScroll();
  const view = { scrollTop: 0, scrollHeight: 320, clientHeight: 400 };
  for (let i = 0; i < 200; i += 1) {
    scroll.follow(view);
    assert.equal(view.scrollTop, Math.max(0, view.scrollHeight - view.clientHeight));
    view.scrollHeight += 110;
    assert.equal(scroll.onScroll(view), false);
  }
  view.scrollTop -= 200;
  const reading = view.scrollTop;
  assert.equal(scroll.onScroll(view), true);
  view.scrollHeight += 150;
  scroll.follow(view);
  assert.equal(view.scrollTop, reading);
  view.scrollTop += 50;
  assert.equal(scroll.onScroll(view), true);
  view.scrollTop = view.scrollHeight - view.clientHeight - 10;
  assert.equal(scroll.onScroll(view), false);
  scroll.follow(view);
  assert.equal(view.scrollTop, view.scrollHeight - view.clientHeight);
  view.scrollTop = 0;
  assert.equal(scroll.onScroll(view), true);
  scroll.resume(view);
  assert.equal(view.scrollTop, view.scrollHeight - view.clientHeight);
});

test('desktop release resets the saved call, live client and next subscription together', async (t) => {
  const initial = { ...DEFAULT_DESKTOP_CONFIG, session_id: 'call-done', mic_device: 'USB', has_auth_token: true };
  let saved: DesktopConfig = { ...initial };
  const requests: string[] = [];
  let status = 403;
  let diskFailure = false;
  const bridge = {
    ...createHostBridge(),
    isDesktopHost: true,
    loadConfig: async () => saved,
    saveConfig: async (cfg: DesktopConfig) => {
      if (diskFailure) throw new Error('disk full');
      saved = cfg;
      return cfg;
    },
    serverRequest: async ({ method, path }: { method: string; path: string }) => {
      requests.push(method + ' ' + path);
      return { status, ok: status === 200, text: '' };
    },
    subscribeSessionEvents: async ({ sessionId }: { sessionId: string }) => {
      requests.push('subscribe ' + sessionId);
    },
  };
  const store = new SidearStore(initial.session_id);
  const client = new SidearClient({ apiBase: initial.server_url, sessionId: initial.session_id }, store, bridge);
  t.after(() => { client.stop(); store.dispose(); });
  store.applySnapshot(runningSnapshot({ session_id: initial.session_id }));
  await assert.rejects(client.releaseDesktopSession(), /finished desktop call/);
  store.applySnapshot(runningSnapshot({ session_id: initial.session_id, status: 'finished' }));
  saved = { ...initial, server_url: 'https://other.example' };
  await assert.rejects(client.releaseDesktopSession(), /session changed/);
  assert.equal(requests.length, 0);
  saved = { ...initial };
  await assert.rejects(client.releaseDesktopSession(), /403/);
  assert.deepEqual(saved, initial);
  status = 200;
  diskFailure = true;
  await assert.rejects(client.releaseDesktopSession(), /disk full/);
  assert.equal(client.getConfig().sessionId, initial.session_id);
  assert.equal(store.sessionStatus, 'finished');
  status = 404;
  diskFailure = false;
  await client.releaseDesktopSession();
  await flushMicrotasks();
  assert.deepEqual(saved, { ...initial, session_id: 'default' });
  assert.equal(client.getConfig().sessionId, 'default');
  assert.equal(store.sessionId, 'default');
  assert.equal(store.sessionStatus, null);
  store.applySnapshot(runningSnapshot({ session_id: 'default', status: 'finished' }));
  await assert.rejects(client.releaseDesktopSession(), /finished desktop call/);
  assert.deepEqual(requests, [...Array(3).fill('DELETE /api/sessions/call-done'), 'subscribe default']);
});

test('SPEAKER_PALETTE matches Python session.py 8-color palette exactly', () => {
  assert.deepEqual([...SPEAKER_PALETTE], [
    '#3b82f6', '#10b981', '#f59e0b', '#ec4899',
    '#8b5cf6', '#06b6d4', '#f97316', '#84cc16',
  ]);
});

test('applySnapshot hydrates speakers, segments, states, and prunes/dedups cards', (t) => {
  const store = new SidearStore('initial');
  t.after(() => store.dispose());
  const nowSec = Date.now() / 1000;

  const snap: SessionSnapshot = {
    session_id: 'meeting-42',
    last_seq: 12,
    speakers: {
      'mic:spk_1': { speaker_id: 'mic:spk_1', name: '  Alice  ', role: ' Host ', color: '#10b981', merged_into: null },
      'sys:spk_1': { speaker_id: 'sys:spk_1', name: 'Bob', role: '', color: 'url(https://evil.example/x)', merged_into: null },
    },
    segments: [
      { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Hello team', t_start: 1.0, t_end: 2.5, is_final: true },
    ],
    states: { summary: { topic: 'Launch' } },
    cards: [
      { card_id: 'c_live', plugin: 'notes', kind: 'info', title: 'v1', body: 'old', ts: nowSec - 1, ttl_sec: 60 },
      { card_id: 'c_live', plugin: 'notes', kind: 'info', title: 'v2', body: 'new', ts: nowSec, ttl_sec: 60 },
      { card_id: 'c_zero', plugin: 'notes', kind: 'info', title: 'zero ttl', body: '', ts: nowSec, ttl_sec: 0 },
      { card_id: 'c_neg', plugin: 'notes', kind: 'info', title: 'neg ttl', body: '', ts: nowSec, ttl_sec: -5 },
      { card_id: 'c_old', plugin: 'notes', kind: 'info', title: 'expired', body: '', ts: nowSec - 30, ttl_sec: 10 },
      { card_id: 'c_perm', plugin: 'notes', kind: 'info', title: 'sticky', body: 'ok', ts: nowSec - 2, ttl_sec: null },
    ],
  };

  store.applySnapshot(snap);
  assert.equal(store.sessionId, 'meeting-42');
  assert.equal(store.lastSeq, 12);
  assert.equal(store.speakers['mic:spk_1']?.name, 'Alice');
  assert.equal(store.speakers['mic:spk_1']?.role, 'Host');
  assert.equal(store.speakers['mic:spk_1']?.color, '#10b981');
  // Untrusted CSS color falls back to deterministic palette color
  assert.equal(store.speakers['sys:spk_1']?.color, SPEAKER_PALETTE[1]);
  assert.equal(store.speakers['sys:spk_1']?.role, null);
  assert.equal(store.segments.length, 1);
  assert.equal(store.segments[0]?.text, 'Hello team');
  assert.equal(Object.getPrototypeOf(store.states), null);
  assert.deepEqual(JSON.parse(JSON.stringify(store.states)), { summary: { topic: 'Launch' } });
  assert.deepEqual(store.cards.map((c) => [c.card_id, c.title]), [
    ['c_live', 'v2'],
    ['c_perm', 'sticky'],
  ]);
});

test('lossless speaker merge -> unmerge preserves raw seg.speaker_id', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  store.applyEvent(ev(1, 'transcript.final', { seg_id: 's1', track: 'sys', speaker_id: 'sys:spk_1', text: 'From remote', t_start: 0, t_end: 1 }));
  store.applyEvent(ev(2, 'transcript.final', { seg_id: 's2', track: 'mic', speaker_id: 'mic:spk_1', text: 'From local', t_start: 1, t_end: 2 }));

  // Merge sys:spk_1 -> mic:spk_1 and rename target
  store.applyEvent(ev(3, 'speaker.updated', { speaker_id: 'sys:spk_1', merge_into: 'mic:spk_1', name: 'Alice' }));
  assert.equal(store.segments[0]?.speaker_id, 'sys:spk_1');
  assert.equal(store.resolveSpeakerId('sys:spk_1'), 'mic:spk_1');
  assert.equal(store.getResolvedSpeaker('sys:spk_1').name, 'Alice');
  assert.deepEqual(store.getAliasesFor('mic:spk_1'), ['sys:spk_1']);

  // Unmerge restores prior segment resolution losslessly
  store.applyEvent(ev(4, 'speaker.updated', { speaker_id: 'sys:spk_1', merge_into: '' }));
  assert.equal(store.segments[0]?.speaker_id, 'sys:spk_1');
  assert.equal(store.resolveSpeakerId('sys:spk_1'), 'sys:spk_1');
  assert.equal(store.getResolvedSpeaker('sys:spk_1').speaker_id, 'sys:spk_1');
  assert.deepEqual(store.getAliasesFor('mic:spk_1'), []);

  // Transitive merge flattening: a -> b, then b -> c flattens a -> c
  store.applyEvent(ev(5, 'speaker.updated', { speaker_id: 'file:spk_a', merge_into: 'file:spk_b' }));
  store.applyEvent(ev(6, 'speaker.updated', { speaker_id: 'file:spk_b', merge_into: 'file:spk_c' }));
  assert.equal(store.speakers['file:spk_a']?.merged_into, 'file:spk_c');
  assert.equal(store.resolveSpeakerId('file:spk_a'), 'file:spk_c');
});

test('speaker cycle guard blocks B->A when A->B and terminates on cyclic snapshots', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  store.applyEvent(ev(1, 'speaker.updated', { speaker_id: 'spk_a', merge_into: 'spk_b' }));
  assert.equal(store.resolveSpeakerId('spk_a'), 'spk_b');

  // Attempt reverse merge B -> A (would form a cycle) and self-merge B -> B
  store.applyEvent(ev(2, 'speaker.updated', { speaker_id: 'spk_b', merge_into: 'spk_a' }));
  store.applyEvent(ev(3, 'speaker.updated', { speaker_id: 'spk_b', merge_into: 'spk_b' }));
  assert.equal(store.speakers['spk_b']?.merged_into, null);
  assert.equal(store.resolveSpeakerId('spk_a'), 'spk_b');
  assert.equal(store.resolveSpeakerId('spk_b'), 'spk_b');

  // Even a corrupted cyclic snapshot terminates cleanly without looping
  store.applySnapshot({
    session_id: 'demo',
    last_seq: 10,
    speakers: {
      a: { speaker_id: 'a', name: 'A', color: '#3b82f6', merged_into: 'b' },
      b: { speaker_id: 'b', name: 'B', color: '#10b981', merged_into: 'a' },
    },
    segments: [],
    states: {},
    cards: [],
  });
  assert.doesNotThrow(() => store.resolveSpeakerId('a'));
  assert.ok(['a', 'b'].includes(store.resolveSpeakerId('a')));
});

test('card ttl_sec <= 0 expires immediately, positive TTL expires on schedule, duplicate card_id upserts', (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_700_000_000_000 });
  const store = new SidearStore('demo');
  t.after(() => {
    store.dispose();
    t.mock.timers.reset();
  });
  const nowSec = Date.now() / 1000;

  // ttl_sec = 0 and negative expire immediately (never treated as sticky/null)
  store.applyEvent(ev(1, 'card.emit', { card_id: 'c0', title: 'Zero', body: '', ttl_sec: 0 }, nowSec + 5));
  store.applyEvent(ev(2, 'card.emit', { card_id: 'cn', title: 'Neg', body: '', ttl_sec: -10 }, nowSec + 5));
  assert.equal(store.cards.length, 0);

  // Positive TTL already past deadline expires immediately
  store.applyEvent(ev(3, 'card.emit', { card_id: 'cexp', title: 'Past', body: '', ttl_sec: 5 }, nowSec - 10));
  assert.equal(store.cards.length, 0);

  // Positive TTL active card + duplicate card_id upsert
  store.applyEvent(ev(4, 'card.emit', { card_id: 'c1', title: 'First', body: 'a', ttl_sec: 30 }, nowSec));
  store.applyEvent(ev(5, 'card.emit', { card_id: 'c2', title: 'Sticky', body: 'keep' }, nowSec));
  store.applyEvent(ev(6, 'card.emit', { card_id: 'c1', title: 'Updated', body: 'b', ttl_sec: 30 }, nowSec + 0.1));
  assert.deepEqual(store.cards.map((c) => [c.card_id, c.title, c.body]), [
    ['c1', 'Updated', 'b'],
    ['c2', 'Sticky', 'keep'],
  ]);

  // Positive TTL expires once now passes ts + ttl_sec * 1000; sticky card remains
  store.pruneExpiredCards(Date.now() + 31_000);
  assert.deepEqual(store.cards.map((c) => c.card_id), ['c2']);

  // Short positive TTL expires automatically via scheduled timer
  store.applyEvent(ev(7, 'card.emit', { card_id: 'c_short', title: 'Brief', body: '', ttl_sec: 0.06 }, Date.now() / 1000));
  assert.equal(store.cards[0]?.card_id, 'c_short');
  t.mock.timers.tick(59);
  assert.equal(store.cards[0]?.card_id, 'c_short');
  t.mock.timers.tick(1);
  assert.deepEqual(store.cards.map((c) => c.card_id), ['c2']);

  // Re-emitting existing card_id with ttl_sec <= 0 removes it
  store.applyEvent(ev(8, 'card.emit', { card_id: 'c2', title: 'Remove', body: '', ttl_sec: 0 }, Date.now() / 1000));
  assert.equal(store.cards.length, 0);
});

test('late transcript.delta does not demote or overwrite finalized segment', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  store.applyEvent(ev(1, 'transcript.delta', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Hel', t_start: 0, t_end: 0.4 }));
  assert.equal(store.segments[0]?.is_final, false);

  store.applyEvent(ev(2, 'transcript.final', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Hello world', t_start: 0, t_end: 1.2 }));
  const versionAtFinal = store.version;
  assert.equal(store.segments[0]?.is_final, true);
  assert.equal(store.segments[0]?.text, 'Hello world');

  // Late delta on same seg_id is ignored
  store.applyEvent(ev(3, 'transcript.delta', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Stale partial', t_start: 0, t_end: 0.5 }));
  assert.equal(store.segments[0]?.is_final, true);
  assert.equal(store.segments[0]?.text, 'Hello world');
  assert.equal(store.segments[0]?.t_end, 1.2);
  assert.equal(store.version, versionAtFinal);
  assert.equal(store.lastSeq, 3);
});

test('CSS color sanitization rejects url() and injection tokens in store', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  assert.equal(sanitizeColor('#3b82f6'), '#3b82f6');
  assert.equal(sanitizeColor(' #fff '), '#fff');
  assert.equal(sanitizeColor('rgb(16, 185, 129)'), 'rgb(16, 185, 129)');
  assert.equal(sanitizeColor('hsl(217 91% 60% / 50%)'), 'hsl(217 91% 60% / 50%)');
  assert.equal(sanitizeColor('coral'), 'coral');
  assert.equal(sanitizeColor('url(https://evil.example/leak)', '#10b981'), '#10b981');
  assert.equal(sanitizeColor('red; background-image: url(x)', '#10b981'), '#10b981');
  assert.equal(sanitizeColor('var(--bg)', '#10b981'), '#10b981');
  assert.equal(sanitizeColor('', '#10b981'), '#10b981');

  store.applyEvent(ev(1, 'speaker.updated', { speaker_id: 'mic:spk_1', color: '#ec4899' }));
  assert.equal(store.speakers['mic:spk_1']?.color, '#ec4899');
  store.applyEvent(ev(2, 'speaker.updated', { speaker_id: 'mic:spk_1', color: 'url(https://evil.example/p)' }));
  assert.equal(store.speakers['mic:spk_1']?.color, '#ec4899');
});

test('?api= validation accepts empty, /path, http(s):// and rejects unsafe schemes/paths', async (t) => {
  assert.deepEqual(resolveSinkConfig(''), { apiBase: '', sessionId: 'default' });
  assert.deepEqual(resolveSinkConfig('?api=&session=s1'), { apiBase: '', sessionId: 's1' });
  assert.deepEqual(resolveSinkConfig('?api=/'), { apiBase: '', sessionId: 'default' });
  assert.deepEqual(resolveSinkConfig('?api=/proxy/sidear/'), { apiBase: '/proxy/sidear', sessionId: 'default' });
  assert.deepEqual(resolveSinkConfig('?api=http://127.0.0.1:8765/'), { apiBase: 'http://127.0.0.1:8765', sessionId: 'default' });
  assert.deepEqual(resolveSinkConfig('?api=HTTPS://Example.COM/api/'), { apiBase: 'https://example.com/api', sessionId: 'default' });

  const invalidCases = [
    '?api=//evil.example',
    '?api=/\\evil.example',
    '?api=javascript:alert(1)',
    '?api=ws://127.0.0.1:8765',
    '?api=wss://127.0.0.1:8765',
    '?api=data:text/html,hi',
    '?api=foo',
    '?api=/proxy?x=1',
    '?api=http://127.0.0.1:8765?x=1',
    '?api=http://user:pass@127.0.0.1:8765',
    '?api=http://bad%20host',
  ];

  const origFetch = globalThis.fetch;
  let fetchCalls = 0;
  globalThis.fetch = (async () => {
    fetchCalls += 1;
    throw new Error('fetch should not be called');
  }) as typeof fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  for (const qs of invalidCases) {
    const cfg = resolveSinkConfig(qs);
    assert.ok(cfg.apiError, `Expected apiError for ${qs}`);
    assert.equal(cfg.apiBase, '');

    const store = new SidearStore(cfg.sessionId);
    const client = new SidearClient(cfg, store);
    t.after(() => { client.stop(); store.dispose(); });
    client.start();
    await flushMicrotasks();
    assert.equal(store.transport.kind, 'error');
    assert.match(store.transport.detail, /Invalid \?api=/);
    await assert.rejects(() => client.updateSpeaker('mic:spk_1', { name: 'X' }), /Invalid \?api=/);
  }
  assert.equal(fetchCalls, 0);
});

test('openWs synchronous throw falls back cleanly to SSE and then retry without sticking on Connecting', async (t) => {
  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  const origEs = globalThis.EventSource;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
    globalThis.EventSource = origEs;
  });

  const snap: SessionSnapshot = { session_id: 'demo', last_seq: 5, speakers: {}, segments: [], states: {}, cards: [] };
  globalThis.fetch = (async () => new Response(JSON.stringify(snap), { status: 200 })) as typeof fetch;

  const wsUrls: string[] = [];
  globalThis.WebSocket = class ThrowingWebSocket {
    constructor(url: string) {
      wsUrls.push(url);
      throw new Error('Mixed-content WS blocked');
    }
  } as unknown as typeof WebSocket;

  // Case 1: WebSocket throws synchronously -> falls back to EventSource -> Live via SSE
  const sseUrls: string[] = [];
  let lastEs: { onopen?: () => void; emit(type: string, data: string): void; close(): void } | undefined;
  globalThis.EventSource = class FakeEventSource {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onerror?: () => void;
    private handlers = new Map<string, ((e: MessageEvent<string>) => void)[]>();
    constructor(url: string) {
      sseUrls.push(url);
      lastEs = this;
    }
    addEventListener(type: string, fn: (e: MessageEvent<string>) => void) {
      const list = this.handlers.get(type) ?? [];
      list.push(fn);
      this.handlers.set(type, list);
    }
    emit(type: string, data: string) {
      for (const fn of this.handlers.get(type) ?? []) fn({ data } as MessageEvent<string>);
    }
    close() {}
  } as unknown as typeof EventSource;

  const store1 = new SidearStore('demo');
  const client1 = new SidearClient(resolveSinkConfig('?api=/proxy&session=demo'), store1);
  t.after(() => { client1.stop(); store1.dispose(); });

  client1.start();
  await flushMicrotasks();
  assert.equal(wsUrls[0], 'ws://localhost/proxy/ws/sessions/demo/events?since_seq=5');
  assert.equal(sseUrls[0], '/proxy/api/sessions/demo/events?since_seq=5');
  assert.ok(lastEs);
  lastEs.onopen?.();
  assert.equal(store1.transport.kind, 'sse');
  lastEs.emit('transcript.final', JSON.stringify(ev(6, 'transcript.final', { seg_id: 's6', track: 'mic', speaker_id: 'mic:spk_1', text: 'Via SSE', t_start: 0, t_end: 1 })));
  assert.equal(store1.lastSeq, 6);
  assert.equal(store1.segments[0]?.text, 'Via SSE');

  // Case 2: Both WebSocket and EventSource throw synchronously -> transitions to reconnecting (not stuck on connecting)
  globalThis.EventSource = class ThrowingEventSource {
    constructor() { throw new Error('EventSource unavailable'); }
  } as unknown as typeof EventSource;

  const store2 = new SidearStore('demo');
  const client2 = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo' }, store2);
  t.after(() => { client2.stop(); store2.dispose(); });

  client2.start();
  await flushMicrotasks();
  assert.equal(store2.transport.kind, 'reconnecting');
  assert.match(store2.transport.detail, /EventSource unavailable/);
});

test('POST updateSpeaker does not advance store.lastSeq so ordered stream events are not skipped', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  let postedUrl = '';
  let postedBody = '';
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    postedUrl = String(input);
    postedBody = String(init?.body ?? '');
    // Server response contains a higher seq; client must ignore it and wait for ordered WS/SSE event
    return new Response(JSON.stringify({ seq: 20, type: 'speaker.updated', payload: { speaker_id: 'mic:spk_1', name: 'Alice' } }), { status: 200 });
  }) as typeof fetch;

  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  store.applySnapshot(runningSnapshot({ session_id: 'demo', last_seq: 10 }));

  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo' }, store);
  t.after(() => client.stop());

  await client.updateSpeaker('mic:spk_1', { name: 'Alice', color: '#10b981' });
  assert.equal(postedUrl, 'http://127.0.0.1:8765/api/sessions/demo/speakers/mic%3Aspk_1');
  assert.deepEqual(JSON.parse(postedBody), { name: 'Alice', color: '#10b981' });
  assert.equal(store.lastSeq, 10);

  // Earlier in-flight transcript event (seq 11) and ordered speaker.updated (seq 20) both apply cleanly
  store.applyEvent(ev(11, 'transcript.final', { seg_id: 's11', track: 'mic', speaker_id: 'mic:spk_1', text: 'Not dropped', t_start: 0, t_end: 1 }));
  assert.equal(store.lastSeq, 11);
  assert.equal(store.segments.length, 1);
  store.applyEvent(ev(20, 'speaker.updated', { speaker_id: 'mic:spk_1', name: 'Alice', color: '#10b981' }));
  assert.equal(store.lastSeq, 20);
  assert.equal(store.speakers['mic:spk_1']?.name, 'Alice');
});

test('Object.prototype speaker IDs (toString, constructor, valueOf, __proto__) never collide or crash', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  assert.equal(Object.getPrototypeOf(store.speakers), null);
  for (const id of ['toString', 'constructor', 'valueOf', '__proto__']) {
    const fallback = store.getResolvedSpeaker(id);
    assert.equal(fallback.speaker_id, id);
    assert.equal(fallback.name, id);
  }

  store.applyEvent(ev(1, 'transcript.final', { seg_id: 's1', track: 'mic', speaker_id: 'constructor', text: 'Hi', t_start: 0, t_end: 1 }));
  store.applyEvent(ev(2, 'transcript.final', { seg_id: 's2', track: 'sys', speaker_id: '__proto__', text: 'Hello', t_start: 1, t_end: 2 }));
  store.applyEvent(ev(3, 'transcript.final', { seg_id: 's3', track: 'sys', speaker_id: 'valueOf', text: 'Hey', t_start: 2, t_end: 3 }));
  assert.doesNotThrow(() => {
    store.applyEvent(ev(4, 'speaker.updated', { speaker_id: 'toString', name: 'Evil', role: 'Guest', color: '#10b981' }));
    store.applyEvent(ev(5, 'speaker.updated', { speaker_id: '__proto__', name: 'Proto User', role: 'Host' }));
    store.applyEvent(ev(6, 'speaker.updated', { speaker_id: 'valueOf', merge_into: 'constructor' }));
  });

  assert.equal(Object.getPrototypeOf(store.speakers), null);
  assert.equal(Object.hasOwn(store.speakers, '__proto__'), true);
  assert.equal(store.getResolvedSpeaker('toString').name, 'Evil');
  assert.equal(store.getResolvedSpeaker('__proto__').name, 'Proto User');
  assert.equal(store.getResolvedSpeaker('__proto__').role, 'Host');
  assert.equal(store.resolveSpeakerId('valueOf'), 'constructor');
  assert.deepEqual(store.getAliasesFor('constructor'), ['valueOf']);
  assert.deepEqual(
    store.getActiveSpeakers().map((s) => [s.speaker_id, s.name]),
    [
      ['constructor', 'constructor'],
      ['toString', 'Evil'],
      ['__proto__', 'Proto User'],
    ],
  );

  const rawSnap = JSON.parse(JSON.stringify({
    session_id: 'snap-proto',
    last_seq: 10,
    speakers: {
      ['__proto__']: { speaker_id: '__proto__', name: 'SnapProto', color: '#10b981', merged_into: null },
      toString: { speaker_id: 'toString', name: 'SnapToString', color: '#3b82f6', merged_into: null },
      constructor: { speaker_id: 'constructor', name: 'SnapCtor', color: '#f59e0b', merged_into: null },
    },
    segments: [],
    states: {},
    cards: [],
  })) as SessionSnapshot;
  store.applySnapshot(rawSnap);
  assert.equal(Object.getPrototypeOf(store.speakers), null);
  assert.equal(store.getResolvedSpeaker('__proto__').name, 'SnapProto');
  assert.equal(store.getResolvedSpeaker('toString').name, 'SnapToString');
  assert.deepEqual(
    store.getActiveSpeakers().map((s) => s.name),
    ['SnapCtor', 'SnapProto', 'SnapToString'],
  );
});

test('speaker.updated handles whitespace merge_into, explicit null merge_into/role, and preserves absent keys', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  store.applyEvent(ev(1, 'speaker.updated', { speaker_id: 'mic:spk_1', name: 'Alice', role: '  Host  ' }));
  store.applyEvent(ev(2, 'speaker.updated', { speaker_id: 'sys:spk_1', name: 'Remote', role: 'Guest' }));
  assert.equal(store.speakers['mic:spk_1']?.role, 'Host');

  // Merge with padded target ID, then update with absent merge_into & role (must remain unchanged)
  store.applyEvent(ev(3, 'speaker.updated', { speaker_id: 'sys:spk_1', merge_into: '  mic:spk_1  ' }));
  assert.equal(store.resolveSpeakerId('sys:spk_1'), 'mic:spk_1');
  store.applyEvent(ev(4, 'speaker.updated', { speaker_id: 'sys:spk_1', name: 'Alice Renamed' }));
  assert.equal(store.resolveSpeakerId('sys:spk_1'), 'mic:spk_1');
  assert.equal(store.speakers['mic:spk_1']?.name, 'Alice Renamed');
  assert.equal(store.speakers['mic:spk_1']?.role, 'Host');

  // Whitespace-only merge_into unmerges cleanly (matching Python SpeakerRegistry.update)
  store.applyEvent(ev(5, 'speaker.updated', { speaker_id: 'sys:spk_1', merge_into: '   ' }));
  assert.equal(store.speakers['sys:spk_1']?.merged_into, null);
  assert.equal(store.resolveSpeakerId('sys:spk_1'), 'sys:spk_1');
  assert.deepEqual(store.getAliasesFor('mic:spk_1'), []);

  // Re-merge, then explicit null merge_into and role unmerges sys:spk_1 and clears only sys:spk_1's role
  store.applyEvent(ev(6, 'speaker.updated', { speaker_id: 'sys:spk_1', merge_into: 'mic:spk_1' }));
  assert.equal(store.resolveSpeakerId('sys:spk_1'), 'mic:spk_1');
  store.applyEvent(ev(7, 'speaker.updated', { speaker_id: 'sys:spk_1', merge_into: null, role: null }));
  assert.equal(store.speakers['sys:spk_1']?.merged_into, null);
  assert.equal(store.speakers['sys:spk_1']?.role, null);
  assert.equal(store.speakers['mic:spk_1']?.role, 'Host');

  // Whitespace-only role clears role; explicit null role clears role; absent role preserves value
  store.applyEvent(ev(8, 'speaker.updated', { speaker_id: 'mic:spk_1', role: '   ' }));
  assert.equal(store.speakers['mic:spk_1']?.role, null);
  store.applyEvent(ev(9, 'speaker.updated', { speaker_id: 'mic:spk_1', role: ' Moderator ' }));
  assert.equal(store.speakers['mic:spk_1']?.role, 'Moderator');
  store.applyEvent(ev(10, 'speaker.updated', { speaker_id: 'mic:spk_1', color: '#ec4899' }));
  assert.equal(store.speakers['mic:spk_1']?.role, 'Moderator');
  store.applyEvent(ev(11, 'speaker.updated', { speaker_id: 'mic:spk_1', role: null }));
  assert.equal(store.speakers['mic:spk_1']?.role, null);
});

test('huge card ttl_sec (30 days) clamps setTimeout delay to <= 2_147_483_647 with no busy-loop', async (t) => {
  const origSetTimeout = globalThis.setTimeout;
  const delays: number[] = [];
  globalThis.setTimeout = ((fn: TimerHandler, delay?: number, ...args: unknown[]) => {
    delays.push(Number(delay));
    return origSetTimeout(fn, delay, ...args);
  }) as typeof setTimeout;
  t.after(() => { globalThis.setTimeout = origSetTimeout; });

  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  store.applyEvent(ev(1, 'card.emit', { card_id: 'c_30d', title: 'Long', body: 'ok', ttl_sec: 30 * 86400 }, Date.now() / 1000));
  assert.equal(store.cards.length, 1);
  assert.equal(delays.length, 1);
  assert.equal(delays[0], 2_147_483_647);

  // Wait 30ms via real timer: must NOT fire immediately or spin in a 1ms overflow loop
  await new Promise((resolve) => origSetTimeout(resolve, 30));
  assert.equal(delays.length, 1);
  assert.equal(store.cards.length, 1);
});

test('non-finite card ttl_sec (NaN, Infinity, -Infinity) expires immediately and never sticks', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const nowSec = Date.now() / 1000;

  store.applyEvent(ev(1, 'card.emit', { card_id: 'c_nan', title: 'NaN', body: '', ttl_sec: Number.NaN }, nowSec));
  store.applyEvent(ev(2, 'card.emit', { card_id: 'c_inf', title: 'Inf', body: '', ttl_sec: Number.POSITIVE_INFINITY }, nowSec));
  store.applyEvent(ev(3, 'card.emit', { card_id: 'c_ninf', title: '-Inf', body: '', ttl_sec: Number.NEGATIVE_INFINITY }, nowSec));
  assert.equal(store.cards.length, 0);

  // Legitimate sticky card remains sticky, but re-emitting same ID with NaN expires it
  store.applyEvent(ev(4, 'card.emit', { card_id: 'c_sticky', title: 'Sticky', body: 'ok', ttl_sec: null }, nowSec));
  assert.deepEqual(store.cards.map((c) => c.card_id), ['c_sticky']);
  store.applyEvent(ev(5, 'card.emit', { card_id: 'c_sticky', title: 'Ghost', body: '', ttl_sec: Number.NaN }, nowSec));
  assert.equal(store.cards.length, 0);

  // Snapshot hydration also drops non-finite ttl_sec cards while keeping legitimate null ttl_sec
  store.applySnapshot({
    session_id: 'demo',
    last_seq: 10,
    speakers: {},
    segments: [],
    states: {},
    cards: [
      { card_id: 'snap_nan', plugin: 'p', kind: 'info', title: 'NaN', body: '', ts: nowSec, ttl_sec: Number.NaN },
      { card_id: 'snap_inf', plugin: 'p', kind: 'info', title: 'Inf', body: '', ts: nowSec, ttl_sec: Number.POSITIVE_INFINITY },
      { card_id: 'snap_ok', plugin: 'p', kind: 'info', title: 'Sticky', body: '', ts: nowSec, ttl_sec: null },
    ],
  });
  assert.deepEqual(store.cards.map((c) => c.card_id), ['snap_ok']);
});

test('upsertSegment preserves prior t_start and t_end when omitted on updates', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  store.applyEvent(ev(1, 'transcript.delta', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Hel', t_start: 12.5, t_end: 14.0 }));
  assert.equal(store.segments[0]?.t_start, 12.5);
  assert.equal(store.segments[0]?.t_end, 14.0);

  // Omitting t_start preserves prior t_start while updating t_end
  store.applyEvent(ev(2, 'transcript.delta', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Hello', t_end: 15.2 }));
  assert.equal(store.segments[0]?.t_start, 12.5);
  assert.equal(store.segments[0]?.t_end, 15.2);

  // Omitting both t_start and t_end on final preserves both prior timestamps
  store.applyEvent(ev(3, 'transcript.final', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Hello world' }));
  assert.equal(store.segments[0]?.t_start, 12.5);
  assert.equal(store.segments[0]?.t_end, 15.2);
  assert.equal(store.segments[0]?.is_final, true);

  // Explicit 0 overrides prior timestamps, and new segments without timestamps default to 0
  store.applyEvent(ev(4, 'transcript.final', { seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Reset', t_start: 0, t_end: 0 }));
  assert.equal(store.segments[0]?.t_start, 0);
  assert.equal(store.segments[0]?.t_end, 0);

  store.applyEvent(ev(5, 'transcript.final', { seg_id: 's2', track: 'mic', speaker_id: 'mic:spk_1', text: 'No times' }));
  assert.equal(store.segments[1]?.t_start, 0);
  assert.equal(store.segments[1]?.t_end, 0);
});

test('updateSpeaker formats FastAPI 422 detail arrays and non-string errors cleanly', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const store = new SidearStore('demo');
  store.applySnapshot(runningSnapshot({ session_id: 'demo' }));
  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  const cases: { res: () => Response; expected: RegExp }[] = [
    {
      res: () => new Response(JSON.stringify({
        detail: [
          { type: 'string_too_long', loc: ['body', 'name'], msg: 'String should have at most 64 characters' },
          { type: 'value_error', loc: ['body', 'color'], msg: 'Invalid color' },
        ],
      }), { status: 422 }),
      expected: /Could not update speaker \(String should have at most 64 characters; Invalid color\)/,
    },
    {
      res: () => new Response(JSON.stringify({ detail: [{ code: 'bad_field' }] }), { status: 422 }),
      expected: /Could not update speaker \(\{"code":"bad_field"\}\)/,
    },
    {
      res: () => new Response(JSON.stringify({ detail: { reason: 'locked' } }), { status: 400 }),
      expected: /Could not update speaker \(\{"reason":"locked"\}\)/,
    },
    {
      res: () => new Response(JSON.stringify({ detail: 'Session not found' }), { status: 404 }),
      expected: /Could not update speaker \(Session not found\)/,
    },
    {
      res: () => new Response(JSON.stringify({ detail: [] }), { status: 422 }),
      expected: /Could not update speaker \(HTTP 422\)/,
    },
    {
      res: () => new Response('<html>500</html>', { status: 500 }),
      expected: /Could not update speaker \(HTTP 500\)/,
    },
  ];

  for (const c of cases) {
    globalThis.fetch = (async () => c.res()) as typeof fetch;
    await assert.rejects(
      () => client.updateSpeaker('mic:spk_1', { name: 'Alice' }),
      (err: unknown) => {
        assert.ok(err instanceof Error);
        assert.equal(err.message.includes('[object Object]'), false);
        assert.match(err.message, c.expected);
        return true;
      },
    );
  }
});

test('LIVE_EVENT_TYPES includes user.input and media.out and drives SSE fallback', async (t) => {
  assert.deepEqual([...LIVE_EVENT_TYPES], [
    'transcript.delta',
    'transcript.final',
    'speaker.updated',
    'state.patch',
    'card.emit',
    'media.out',
    'user.input',
  ]);

  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  const origEs = globalThis.EventSource;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
    globalThis.EventSource = origEs;
  });

  const snap: SessionSnapshot = { session_id: 'demo', last_seq: 1, speakers: {}, segments: [], states: {}, cards: [], inputs: [] };
  globalThis.fetch = (async () => new Response(JSON.stringify(snap), { status: 200 })) as typeof fetch;
  globalThis.WebSocket = class { constructor() { throw new Error('no ws'); } } as unknown as typeof WebSocket;

  const registered: string[] = [];
  let es: { onopen?: () => void; emit(type: string, data: string): void } | undefined;
  globalThis.EventSource = class {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onerror?: () => void;
    private handlers = new Map<string, ((e: MessageEvent<string>) => void)[]>();
    constructor() { es = this; }
    addEventListener(type: string, fn: (e: MessageEvent<string>) => void) {
      registered.push(type);
      const list = this.handlers.get(type) ?? [];
      list.push(fn);
      this.handlers.set(type, list);
    }
    emit(type: string, data: string) {
      for (const fn of this.handlers.get(type) ?? []) fn({ data } as MessageEvent<string>);
    }
    close() {}
  } as unknown as typeof EventSource;

  const store = new SidearStore('demo');
  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  client.start();
  await flushMicrotasks();
  assert.deepEqual(registered, [...LIVE_EVENT_TYPES]);
  es?.onopen?.();
  es?.emit('user.input', JSON.stringify(ev(2, 'user.input', { input_id: 'inp_1', text: 'Summarize?', modality: 'text' })));
  es?.emit('media.out', JSON.stringify(ev(3, 'media.out', { media_id: 'm1', action: 'play', channel: 'reply', text: 'Done' })));
  assert.equal(store.inputs.length, 1);
  assert.equal(store.inputs[0]?.input_id, 'inp_1');
  assert.equal(store.activeMedia?.media_id, 'm1');
});

test('user.input hydrates from snapshot, appends/dedups/caps, and preserves card reply_to', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const nowSec = Date.now() / 1000;

  store.applySnapshot({
    session_id: 'demo',
    last_seq: 5,
    speakers: {},
    segments: [],
    states: {},
    inputs: [
      { input_id: 'inp_1', text: '  What is the deadline?  ', modality: 'text', ts: nowSec - 10 },
      { input_id: 'inp_empty', text: '   ', modality: 'text', ts: nowSec - 9 },
      { input_id: 'inp_2', text: 'Who owns rollout?', modality: 'voice', target: 'qa', audio_ref: 'ptt:0:3200', ts: nowSec - 5 },
    ],
    cards: [
      { card_id: 'c1', plugin: 'qa', kind: 'answer', title: 'Deadline', body: 'Friday', reply_to: 'inp_1', ts: nowSec },
    ],
  });

  assert.deepEqual(store.inputs.map((u) => [u.input_id, u.text, u.modality, u.target ?? null]), [
    ['inp_1', 'What is the deadline?', 'text', null],
    ['inp_2', 'Who owns rollout?', 'voice', 'qa'],
  ]);
  assert.equal(store.cards[0]?.reply_to, 'inp_1');

  // Live user.input appends, ignores empty text, and dedups by input_id
  store.applyEvent(ev(6, 'user.input', { input_id: 'inp_3', text: 'Any blockers?', modality: 'text', reply_to: 's1' }));
  store.applyEvent(ev(7, 'user.input', { input_id: 'inp_blank', text: '   ' }));
  store.applyEvent(ev(8, 'user.input', { input_id: 'inp_1', text: 'What is the final deadline?', modality: 'text' }));
  assert.deepEqual(store.inputs.map((u) => [u.input_id, u.text]), [
    ['inp_2', 'Who owns rollout?'],
    ['inp_3', 'Any blockers?'],
    ['inp_1', 'What is the final deadline?'],
  ]);
  assert.equal(store.inputs[1]?.reply_to, 's1');

  // Live card.emit preserves reply_to
  store.applyEvent(ev(9, 'card.emit', { card_id: 'c2', plugin: 'qa', kind: 'answer', title: 'Blockers', body: 'None', reply_to: 'inp_3' }));
  assert.equal(store.cards[0]?.reply_to, 'inp_3');

  // Bounded cap at 200 inputs
  for (let i = 0; i < 210; i += 1) {
    store.applyEvent(ev(10 + i, 'user.input', { input_id: `cap_${i}`, text: `Q${i}` }));
  }
  assert.equal(store.inputs.length, 200);
  assert.equal(store.inputs[0]?.input_id, 'cap_10');
  assert.equal(store.inputs[199]?.input_id, 'cap_209');
});

test('media.out queue handles priority ordering, replace_key superseding, interrupt preemption, and stale complete guard', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const t0 = 1_700_000_000_000;
  const t0Sec = t0 / 1000;

  // First play becomes active immediately
  store.applyEvent(ev(1, 'media.out', {
    media_id: 'm1', action: 'play', channel: 'secretary', priority: 0, replace_key: 'sec', text: 'Recap 1', mime: 'audio/mpeg',
  }, t0Sec), t0);
  assert.equal(store.activeMedia?.media_id, 'm1');
  assert.equal(store.mediaQueue.length, 0);

  // Enqueue secretary recap (P0), callout (P10), reply (P20), second callout (P10)
  store.applyEvent(ev(2, 'media.out', {
    media_id: 'm_sec_old', action: 'play', channel: 'secretary', priority: 0, replace_key: 'sec', text: 'Old recap',
  }, t0Sec), t0 + 100);
  store.applyEvent(ev(3, 'media.out', {
    media_id: 'm_call_1', action: 'play', channel: 'callout', priority: 10, text: 'Callout 1',
  }, t0Sec), t0 + 200);
  store.applyEvent(ev(4, 'media.out', {
    media_id: 'm_reply', action: 'play', channel: 'reply', priority: 20, text: 'Reply', reply_to: 'inp_1',
  }, t0Sec), t0 + 300);
  store.applyEvent(ev(5, 'media.out', {
    media_id: 'm_call_2', action: 'play', channel: 'callout', priority: 10, text: 'Callout 2',
  }, t0Sec), t0 + 400);

  // Newer secretary recap with same replace_key supersedes m_sec_old without interrupting active m1
  store.applyEvent(ev(6, 'media.out', {
    media_id: 'm_sec_new', action: 'play', channel: 'secretary', priority: 0, replace_key: 'sec', text: 'New recap',
  }, t0Sec), t0 + 500);

  assert.equal(store.activeMedia?.media_id, 'm1');
  assert.deepEqual(store.mediaQueue.map((m) => m.media_id), ['m_reply', 'm_call_1', 'm_call_2', 'm_sec_new']);

  // interrupt=true immediately preempts active m1 and also supersedes matching replace_key in queue
  store.applyEvent(ev(7, 'media.out', {
    media_id: 'm_urgent', action: 'play', channel: 'reply', priority: 20, interrupt: true, replace_key: 'sec', text: 'Urgent!',
  }, t0Sec), t0 + 600);
  assert.equal(store.activeMedia?.media_id, 'm_urgent');
  assert.deepEqual(store.mediaQueue.map((m) => m.media_id), ['m_reply', 'm_call_1', 'm_call_2']);
  assert.deepEqual(store.recentMedia.map((m) => m.media_id), ['m_urgent', 'm1']);

  // Stale ended callback from preempted m1 is ignored
  store.completeMedia('m1', t0 + 650);
  assert.equal(store.activeMedia?.media_id, 'm_urgent');

  // Completing active items advances strictly in priority + FIFO order
  store.completeMedia('m_urgent', t0 + 700);
  assert.equal(store.activeMedia?.media_id, 'm_reply');
  store.completeMedia('m_reply', t0 + 800);
  assert.equal(store.activeMedia?.media_id, 'm_call_1');
  store.completeMedia('m_call_1', t0 + 900);
  assert.equal(store.activeMedia?.media_id, 'm_call_2');
  store.completeMedia('m_call_2', t0 + 1000);
  assert.equal(store.activeMedia, null);
});

test('media.out drops ttl_sec stale items on arrival and when promoting queued items', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const t0 = 1_700_000_000_000;
  const t0Sec = t0 / 1000;

  // Already expired, zero, negative, and non-finite ttl_sec items are dropped immediately
  store.applyEvent(ev(1, 'media.out', { media_id: 'm_old', action: 'play', text: 'Stale', ttl_sec: 5 }, t0Sec - 6), t0);
  store.applyEvent(ev(2, 'media.out', { media_id: 'm_zero', action: 'play', text: 'Zero', ttl_sec: 0 }, t0Sec), t0);
  store.applyEvent(ev(3, 'media.out', { media_id: 'm_neg', action: 'play', text: 'Neg', ttl_sec: -2 }, t0Sec), t0);
  store.applyEvent(ev(4, 'media.out', { media_id: 'm_nan', action: 'play', text: 'NaN', ttl_sec: Number.NaN }, t0Sec), t0);
  assert.equal(store.activeMedia?.media_id ?? null, null);
  assert.equal(store.mediaQueue.length, 0);
  assert.equal(store.recentMedia.length, 0);

  // Active m1 + queued m_short (ttl 5s) + queued m_long (ttl 30s)
  store.applyEvent(ev(5, 'media.out', { media_id: 'm1', action: 'play', text: 'Active', ttl_sec: 20 }, t0Sec), t0);
  store.applyEvent(ev(6, 'media.out', { media_id: 'm_short', action: 'play', priority: 10, text: 'Expires soon', ttl_sec: 5 }, t0Sec), t0);
  store.applyEvent(ev(7, 'media.out', { media_id: 'm_long', action: 'play', priority: 0, text: 'Still fresh', ttl_sec: 30 }, t0Sec), t0);

  // Stale interrupt never preempts active m1
  store.applyEvent(ev(8, 'media.out', { media_id: 'm_stale_int', action: 'play', interrupt: true, text: 'Late', ttl_sec: 2 }, t0Sec - 5), t0);
  assert.equal(store.activeMedia?.media_id, 'm1');

  // When m1 completes at t0 + 10s, m_short is skipped as stale and m_long becomes active
  store.completeMedia('m1', t0 + 10_000);
  assert.equal(store.activeMedia?.media_id, 'm_long');
  assert.equal(store.mediaQueue.length, 0);
  assert.deepEqual(store.recentMedia.map((m) => m.media_id), ['m_long', 'm1']);
});

test('media.out action=stop clears by media_id, by channel, or all when unspecified', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const t0 = 1_700_000_000_000;
  const t0Sec = t0 / 1000;

  store.applyEvent(ev(1, 'media.out', { media_id: 'm1', action: 'play', channel: 'secretary', text: 'S1' }, t0Sec), t0);
  store.applyEvent(ev(2, 'media.out', { media_id: 'm2', action: 'play', channel: 'secretary', text: 'S2' }, t0Sec), t0);
  store.applyEvent(ev(3, 'media.out', { media_id: 'm3', action: 'play', channel: 'reply', text: 'R1' }, t0Sec), t0);
  store.applyEvent(ev(4, 'media.out', { media_id: 'm4', action: 'play', channel: 'callout', text: 'C1' }, t0Sec), t0);

  // Stop a specific queued media_id (even when server also populates its channel metadata)
  store.applyEvent(ev(5, 'media.out', { action: 'stop', media_id: 'm2', channel: 'secretary' }, t0Sec), t0);
  assert.equal(store.activeMedia?.media_id, 'm1');
  assert.deepEqual(store.mediaQueue.map((m) => m.media_id), ['m3', 'm4']);

  // Stop active channel (empty media_id) -> stops m1 and promotes m3 from another channel
  store.applyEvent(ev(6, 'media.out', { action: 'stop', media_id: '', channel: 'secretary' }, t0Sec), t0);
  assert.equal(store.activeMedia?.media_id, 'm3');
  assert.deepEqual(store.mediaQueue.map((m) => m.media_id), ['m4']);

  // Stop with neither channel nor media_id -> stops everything
  store.applyEvent(ev(7, 'media.out', { action: 'stop', media_id: '', channel: '' }, t0Sec), t0);
  assert.equal(store.activeMedia, null);
  assert.equal(store.mediaQueue.length, 0);
});

test('SidearClient sendUserInput, stopMedia, and mediaUrl hit L0 endpoints without advancing lastSeq', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const calls: { url: string; method?: string; body?: unknown }[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), method: init?.method, body: init?.body ? JSON.parse(String(init.body)) : undefined });
    return new Response(JSON.stringify({ seq: 99 }), { status: 200 });
  }) as typeof fetch;

  const store = new SidearStore('demo/1');
  t.after(() => store.dispose());
  store.applySnapshot(runningSnapshot({ session_id: 'demo/1', last_seq: 10 }));

  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo/1' }, store);
  t.after(() => client.stop());

  assert.equal(client.mediaUrl('m/42'), 'http://127.0.0.1:8765/api/sessions/demo%2F1/media/m%2F42');
  assert.equal(client.exportUrl(), 'http://127.0.0.1:8765/api/sessions/demo%2F1/export?format=md');
  assert.equal(client.exportUrl('json'), 'http://127.0.0.1:8765/api/sessions/demo%2F1/export?format=json');

  await client.sendUserInput('  What changed?  ', { target: 'qa', reply_to: 's5' });
  await client.stopMedia({ channel: 'secretary' });
  await client.stopMedia();

  assert.deepEqual(calls, [
    {
      url: 'http://127.0.0.1:8765/api/sessions/demo%2F1/inputs',
      method: 'POST',
      body: { text: 'What changed?', modality: 'text', target: 'qa', reply_to: 's5' },
    },
    {
      url: 'http://127.0.0.1:8765/api/sessions/demo%2F1/media/stop',
      method: 'POST',
      body: { channel: 'secretary' },
    },
    {
      url: 'http://127.0.0.1:8765/api/sessions/demo%2F1/media/stop',
      method: 'POST',
      body: {},
    },
  ]);
  assert.equal(store.lastSeq, 10);

  await assert.rejects(() => client.sendUserInput('   '), /Input text is required/);

  const badClient = new SidearClient(resolveSinkConfig('?api=javascript:alert(1)'), store);
  let mediaUrlErr: unknown;
  try { badClient.mediaUrl('m1'); } catch (err) { mediaUrlErr = err; }
  assert.ok(mediaUrlErr instanceof Error);
  assert.match(mediaUrlErr.message, /Invalid \?api=/);
  let exportUrlErr: unknown;
  try { badClient.exportUrl('md'); } catch (err) { exportUrlErr = err; }
  assert.ok(exportUrlErr instanceof Error);
  assert.match(exportUrlErr.message, /Invalid \?api=/);
  await assert.rejects(() => badClient.sendUserInput('hi'), /Invalid \?api=/);
  await assert.rejects(() => badClient.stopMedia(), /Invalid \?api=/);
});

test('states, deepMerge, and sanitizeColor block __proto__/constructor/prototype/toString pollution', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  assert.equal(Object.getPrototypeOf(store.states), null);
  assert.equal(store.states['toString'], undefined);

  // Malicious state.patch merge with JSON-parsed __proto__ and constructor payloads
  const poison = JSON.parse('{"__proto__":{"polluted":42},"constructor":{"bad":1},"prototype":{"x":2},"nested":{"__proto__":{"deep":9},"ok":"yes"}}') as Record<string, unknown>;
  store.applyEvent(ev(1, 'state.patch', { namespace: 'summary', op: 'replace', data: { topic: 'Sync', nested: { a: 1 } } }));
  store.applyEvent(ev(2, 'state.patch', { namespace: 'summary', op: 'merge', data: poison }));
  store.applyEvent(ev(3, 'state.patch', { namespace: '__proto__', op: 'replace', data: { pwned: true } }));
  store.applyEvent(ev(4, 'state.patch', { namespace: 'constructor', op: 'replace', data: { pwned: true } }));
  store.applyEvent(ev(5, 'state.patch', { namespace: 'prototype', op: 'replace', data: { pwned: true } }));
  store.applyEvent(ev(6, 'state.patch', { namespace: 'toString', op: 'replace', data: { label: 'safe' } }));

  const summary = store.states['summary'] as Record<string, unknown>;
  assert.equal(Object.getPrototypeOf(store.states), null);
  assert.equal(Object.getPrototypeOf(summary), null);
  assert.equal((summary as { polluted?: unknown }).polluted, undefined);
  assert.equal(({} as { polluted?: unknown }).polluted, undefined);
  assert.equal(Object.hasOwn(summary, '__proto__'), false);
  assert.equal(Object.hasOwn(summary, 'constructor'), false);
  assert.equal(Object.hasOwn(summary, 'prototype'), false);
  assert.equal(Object.hasOwn(store.states, '__proto__'), false);
  assert.equal(Object.hasOwn(store.states, 'constructor'), false);
  assert.equal(Object.hasOwn(store.states, 'prototype'), false);
  assert.deepEqual(JSON.parse(JSON.stringify(summary)), { topic: 'Sync', nested: { a: 1, ok: 'yes' } });
  assert.deepEqual(JSON.parse(JSON.stringify(store.states['toString'])), { label: 'safe' });

  // Snapshot hydration also strips prototype-tampering keys
  const rawSnap = JSON.parse('{"session_id":"demo","last_seq":10,"speakers":{},"segments":[],"states":{"__proto__":{"a":1},"summary":{"__proto__":{"polluted":99},"topic":"Clean"}},"cards":[]}') as SessionSnapshot;
  store.applySnapshot(rawSnap);
  assert.equal(Object.getPrototypeOf(store.states), null);
  assert.equal(Object.getPrototypeOf(store.states['summary']), null);
  assert.deepEqual(JSON.parse(JSON.stringify(store.states)), { summary: { topic: 'Clean' } });

  // sanitizeColor rejects JS prototype property names while allowing valid CSS colors
  for (const bad of ['constructor', 'Constructor', 'prototype', '__proto__', 'toString', 'valueOf', 'hasOwnProperty']) {
    assert.equal(sanitizeColor(bad, '#10b981'), '#10b981', `Expected ${bad} to be rejected`);
  }
  assert.equal(sanitizeColor('coral', '#10b981'), 'coral');
  assert.equal(sanitizeColor('#3b82f6', '#10b981'), '#3b82f6');
});

test('upsertSegment stores t_session and keeps empty track instead of faking file', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const byId = (id: string) => store.segments.find((s) => s.seg_id === id);

  store.applyEvent(ev(1, 'transcript.delta', {
    seg_id: 's1', track: '', speaker_id: 'spk_1', text: 'Opening', t_start: 0.5, t_end: 1.0, t_session: 3661.2,
  }));
  assert.equal(byId('s1')?.track, '');
  assert.equal(byId('s1')?.t_session, 3661.2);
  assert.equal(byId('s1')?.seq, 1);

  // Omitting track & t_session on final preserves prior values and captures final seq
  store.applyEvent(ev(2, 'transcript.final', {
    seg_id: 's1', speaker_id: 'spk_1', text: 'Opening remarks', t_end: 2.0,
  }));
  assert.equal(byId('s1')?.track, '');
  assert.equal(byId('s1')?.t_session, 3661.2);
  assert.equal(byId('s1')?.seq, 2);

  // Explicit t_session: 0 and non-empty track are preserved
  store.applyEvent(ev(3, 'transcript.final', {
    seg_id: 's2', track: 'mic', speaker_id: 'mic:spk_1', text: 'Start', t_start: 10, t_end: 11, t_session: 0,
  }));
  assert.equal(byId('s2')?.track, 'mic');
  assert.equal(byId('s2')?.t_session, 0);

  // Omitted track on brand new segment stays empty string
  store.applyEvent(ev(4, 'transcript.final', {
    seg_id: 's3', speaker_id: 'spk_2', text: 'No track', t_start: 5, t_end: 6,
  }));
  assert.equal(byId('s3')?.track, '');
  assert.equal(byId('s3')?.t_session, null);

  // segments getter sorts chronologically by (t_session ?? t_start, seq)
  assert.deepEqual(store.segments.map((s) => s.seg_id), ['s2', 's3', 's1']);
});

test('activeMedia TTL timer automatically expires muted utterances and promotes queued items', (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_700_000_000_000 });
  const store = new SidearStore('demo');
  t.after(() => {
    store.dispose();
    t.mock.timers.reset();
  });

  const nowSec = Date.now() / 1000;
  store.applyEvent(ev(1, 'media.out', {
    media_id: 'm_brief', action: 'play', channel: 'secretary', text: 'Brief recap', ttl_sec: 0.06,
  }, nowSec));
  store.applyEvent(ev(2, 'media.out', {
    media_id: 'm_next', action: 'play', channel: 'reply', text: 'Follow up', ttl_sec: 10,
  }, nowSec));

  assert.equal(store.activeMedia?.media_id, 'm_brief');
  t.mock.timers.tick(59);
  assert.equal(store.activeMedia?.media_id, 'm_brief');
  t.mock.timers.tick(1);
  assert.equal(store.activeMedia?.media_id, 'm_next');

  // Expiring the final active item clears activeMedia to null
  store.applyEvent(ev(3, 'media.out', {
    media_id: 'm_last', action: 'play', channel: 'secretary', interrupt: true, text: 'Last', ttl_sec: 0.06,
  }, Date.now() / 1000));
  assert.equal(store.activeMedia?.media_id, 'm_last');
  t.mock.timers.tick(59);
  assert.equal(store.activeMedia?.media_id, 'm_last');
  t.mock.timers.tick(1);
  assert.equal(store.activeMedia, null);
});

test('segments sort chronologically across out-of-order t_session and seq tie-breakers', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  // Live events arriving out of chronological order (e.g. dual tracks with async ASR latency)
  store.applyEvent(ev(1, 'transcript.final', {
    seg_id: 's_late', track: 'sys', speaker_id: 'sys:spk_1', text: 'Later sentence', t_start: 1.0, t_end: 2.0, t_session: 12.5,
  }));
  store.applyEvent(ev(2, 'transcript.final', {
    seg_id: 's_tie_first', track: 'mic', speaker_id: 'mic:spk_1', text: 'Tie first', t_start: 0.2, t_end: 1.0, t_session: 4.0,
  }));
  store.applyEvent(ev(3, 'transcript.final', {
    seg_id: 's_tie_second', track: 'sys', speaker_id: 'sys:spk_1', text: 'Tie second', t_start: 0.1, t_end: 0.9, t_session: 4.0,
  }));
  store.applyEvent(ev(4, 'transcript.final', {
    seg_id: 's_fallback', track: 'file', speaker_id: 'file:spk_1', text: 'Fallback t_start', t_start: 7.2, t_end: 8.0,
  }));
  store.applyEvent(ev(5, 'transcript.delta', {
    seg_id: 's_earliest', track: 'mic', speaker_id: 'mic:spk_1', text: 'Earliest', t_start: 0.0, t_end: 0.5, t_session: 1.25,
  }));

  assert.deepEqual(
    store.segments.map((s) => [s.seg_id, s.seq]),
    [
      ['s_earliest', 5],
      ['s_tie_first', 2],
      ['s_tie_second', 3],
      ['s_fallback', 4],
      ['s_late', 1],
    ],
  );

  // Snapshot preserves raw.seq and sorts by (t_session ?? t_start, seq ?? insertionOrder)
  store.applySnapshot({
    session_id: 'demo',
    last_seq: 20,
    speakers: {},
    segments: [
      { seg_id: 'snap_b', track: 'sys', speaker_id: 'sys:spk_1', text: 'B', t_start: 0, t_end: 1, t_session: 5.0, seq: 9, is_final: true },
      { seg_id: 'snap_a', track: 'mic', speaker_id: 'mic:spk_1', text: 'A', t_start: 0, t_end: 1, t_session: 5.0, seq: 4, is_final: true },
      { seg_id: 'snap_c', track: 'mic', speaker_id: 'mic:spk_1', text: 'C', t_start: 2.0, t_end: 3.0, is_final: true },
    ],
    states: {},
    cards: [],
  });
  assert.deepEqual(
    store.segments.map((s) => [s.seg_id, s.seq]),
    [
      ['snap_c', undefined],
      ['snap_a', 4],
      ['snap_b', 9],
    ],
  );
});

test('live speaker.updated with seg_id updates only the targeted segment and metadata', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());

  let notifications = 0;
  store.subscribe(() => { notifications += 1; });

  store.applyEvent(ev(1, 'transcript.final', {
    seg_id: 's1', track: 'sys', speaker_id: 'sys:spk_1', text: 'First sentence', t_start: 0, t_end: 1, t_session: 1,
  }));
  store.applyEvent(ev(2, 'transcript.final', {
    seg_id: 's2', track: 'sys', speaker_id: 'sys:spk_1', text: 'Misattributed sentence', t_start: 1, t_end: 2, t_session: 2,
  }));
  store.applyEvent(ev(3, 'speaker.updated', {
    speaker_id: 'sys:spk_alias', merge_into: 'sys:spk_canon', name: 'Canonical',
  }));
  const notifBefore = notifications;

  // Reassign only s2 to a brand-new speaker with metadata
  store.applyEvent(ev(4, 'speaker.updated', {
    seg_id: 's2', speaker_id: 'sys:spk_2', name: 'Bob', role: 'Candidate', color: '#10b981',
  }));
  assert.equal(notifications, notifBefore + 1);
  assert.equal(store.segments.find((s) => s.seg_id === 's1')?.speaker_id, 'sys:spk_1');
  assert.equal(store.segments.find((s) => s.seg_id === 's2')?.speaker_id, 'sys:spk_2');
  assert.equal(store.speakers['sys:spk_2']?.name, 'Bob');
  assert.equal(store.speakers['sys:spk_2']?.role, 'Candidate');
  assert.equal(store.speakers['sys:spk_2']?.color, '#10b981');

  // Reassign s1 to a merged alias resolves to canonical speaker_id
  store.applyEvent(ev(5, 'speaker.updated', {
    seg_id: 's1', speaker_id: 'sys:spk_alias',
  }));
  assert.equal(store.segments.find((s) => s.seg_id === 's1')?.speaker_id, 'sys:spk_canon');
  assert.equal(store.segments.find((s) => s.seg_id === 's2')?.speaker_id, 'sys:spk_2');

  // Unknown seg_id does not throw and still applies accompanying speaker updates
  assert.doesNotThrow(() => {
    store.applyEvent(ev(6, 'speaker.updated', {
      seg_id: 'missing_seg', speaker_id: 'sys:spk_2', role: 'Interviewer',
    }));
  });
  assert.equal(store.speakers['sys:spk_2']?.role, 'Interviewer');
});

test('fault alert filter and card.emit ttl_sec: 0 auto-clear protocol', (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
  const nowSec = Date.now() / 1000;

  store.applyEvent(ev(1, 'card.emit', {
    card_id: 'alert-io-mic', plugin: 'sidear-io', kind: 'error', title: 'Mic capture offline', body: 'Retrying device...', ttl_sec: null,
  }, nowSec));
  store.applyEvent(ev(2, 'card.emit', {
    card_id: 'alert-xfyun-sys', plugin: 'xfyun-asr', kind: 'warning', title: 'Speaker labels reset', body: 'Reconnected stream', ttl_sec: 15,
  }, nowSec));
  store.applyEvent(ev(3, 'card.emit', {
    card_id: 'alert-health', plugin: 'health', kind: 'warning', title: 'ASR lagging', body: 'No finals yet', ttl_sec: 30,
  }, nowSec));
  store.applyEvent(ev(4, 'card.emit', {
    card_id: 'note-warn', plugin: 'notes', kind: 'warning', title: 'Summary note', body: 'Not a fault banner', ttl_sec: 60,
  }, nowSec));
  store.applyEvent(ev(5, 'card.emit', {
    card_id: 'health-info', plugin: 'health', kind: 'info', title: 'Healthy', body: 'OK', ttl_sec: 60,
  }, nowSec));
  store.applyEvent(ev(6, 'card.emit', {
    card_id: 'llm-err', plugin: 'llm', kind: 'error', title: 'LLM error', body: 'Upstream 503', ttl_sec: null,
  }, nowSec));

  const alertIds = store.cards.filter(isFaultAlertCard).map((c) => c.card_id);
  assert.deepEqual(alertIds, ['llm-err', 'alert-health', 'alert-xfyun-sys', 'alert-io-mic']);

  // Recovery auto-clear: ttl_sec = 0 immediately removes the matching alert card
  const versionBefore = store.version;
  store.applyEvent(ev(7, 'card.emit', {
    card_id: 'alert-io-mic', plugin: 'sidear-io', kind: 'info', title: 'Recovered', body: '', ttl_sec: 0,
  }, nowSec + 1));
  assert.equal(store.version, versionBefore + 1);
  assert.equal(store.cards.some((c) => c.card_id === 'alert-io-mic'), false);
  assert.deepEqual(
    store.cards.filter(isFaultAlertCard).map((c) => c.card_id),
    ['llm-err', 'alert-health', 'alert-xfyun-sys'],
  );

  // Dismissing then receiving ttl_sec = 0 resets dismissed state so a later snapshot fault reappears
  store.dismissCard('alert-health');
  assert.equal(store.cards.some((c) => c.card_id === 'alert-health'), false);
  store.applyEvent(ev(8, 'card.emit', {
    card_id: 'alert-health', plugin: 'health', kind: 'info', title: 'Cleared', body: '', ttl_sec: 0,
  }, nowSec + 2));
  store.applySnapshot({
    session_id: 'demo',
    last_seq: 9,
    speakers: {},
    segments: [],
    states: {},
    cards: [
      { card_id: 'alert-health', plugin: 'health', kind: 'error', title: 'ASR failed again', body: '2 errors', ts: nowSec + 3, ttl_sec: null },
    ],
  });
  assert.deepEqual(store.cards.filter(isFaultAlertCard).map((c) => c.card_id), ['alert-health']);
});

test('SidearClient.reassignSegmentSpeaker posts speaker_id to /segments/{seg_id}/speaker without advancing lastSeq', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const calls: { url: string; method?: string; body?: unknown }[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), method: init?.method, body: init?.body ? JSON.parse(String(init.body)) : undefined });
    return new Response(JSON.stringify({ event: { seq: 42 }, segment: { seg_id: 'seg/1', speaker_id: 'sys:spk_2' } }), { status: 200 });
  }) as typeof fetch;

  const store = new SidearStore('demo/1');
  t.after(() => store.dispose());
  store.applySnapshot(runningSnapshot({ session_id: 'demo/1', last_seq: 10 }));

  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo/1' }, store);
  t.after(() => client.stop());

  await client.reassignSegmentSpeaker('  seg/1  ', '  sys:spk_2  ');
  assert.deepEqual(calls, [
    {
      url: 'http://127.0.0.1:8765/api/sessions/demo%2F1/segments/seg%2F1/speaker',
      method: 'POST',
      body: { speaker_id: 'sys:spk_2' },
    },
  ]);
  assert.equal(store.lastSeq, 10);

  await assert.rejects(() => client.reassignSegmentSpeaker('   ', 'sys:spk_2'), /Segment ID is required/);
  await assert.rejects(() => client.reassignSegmentSpeaker('s1', '   '), /Speaker ID is required/);

  globalThis.fetch = (async () => new Response(JSON.stringify({ detail: 'Segment not found: s9' }), { status: 404 })) as typeof fetch;
  await assert.rejects(() => client.reassignSegmentSpeaker('s9', 'sys:spk_2'), /Could not reassign segment speaker \(Segment not found: s9\)/);

  const badClient = new SidearClient(resolveSinkConfig('?api=javascript:alert(1)'), store);
  await assert.rejects(() => badClient.reassignSegmentSpeaker('s1', 'sys:spk_2'), /Invalid \?api=/);
});

test('audioPlayer PCM helpers detect MIME, parse sample rate, and decode odd-byte chunks (LE & BE)', () => {
  assert.equal(isRawPcmMime('audio/pcm'), true);
  assert.equal(isRawPcmMime('audio/L16; rate=16000'), true);
  assert.equal(isRawPcmMime('audio/wav'), false);
  assert.equal(isRawPcmMime('audio/mpeg'), false);

  assert.equal(parseSampleRate('24000', 'audio/pcm', 16000), 24000);
  assert.equal(parseSampleRate(null, 'audio/l16; rate=16000', 8000), 16000);
  assert.equal(parseSampleRate(null, 'audio/pcm', 22050), 22050);
  assert.equal(parseSampleRate(null, 'audio/pcm', null), 24000);

  // Int16LE [16384 (0.5), -16384 (-0.5)] split across odd boundary [0x00, 0x40, 0x00] + [0xc0]
  const c1 = decodePcmChunk(new Uint8Array([0x00, 0x40, 0x00]), null, true);
  assert.equal(c1.samples.length, 1);
  assert.equal(c1.samples[0], 0.5);
  assert.equal(c1.carry, 0x00);

  const c2 = decodePcmChunk(new Uint8Array([0xc0]), c1.carry, true);
  assert.equal(c2.samples.length, 1);
  assert.equal(c2.samples[0], -0.5);
  assert.equal(c2.carry, null);

  // Big-endian audio/l16 [16384 (0.5)] = [0x40, 0x00]
  const be = decodePcmChunk(new Uint8Array([0x40, 0x00]), null, false);
  assert.equal(be.samples.length, 1);
  assert.equal(be.samples[0], 0.5);
  assert.equal(be.carry, null);
});

test('createHostBridge browser fallback sets isDesktopHost=false and stays safe without __TAURI__', async () => {
  assert.equal(isTauriRuntime(null), false);
  assert.equal(isTauriRuntime({}), false);
  assert.equal(isTauriRuntime({ core: {} }), false);

  const bridge = createHostBridge(null);
  assert.equal(bridge.isDesktopHost, false);
  assert.deepEqual(await bridge.getHostInfo(), { platform: 'web', version: '0.0.0', supports_capture: false });
  assert.deepEqual(await bridge.listAudioDevices(), []);
  assert.deepEqual(await bridge.loadConfig(), DEFAULT_DESKTOP_CONFIG);
  assert.equal((await bridge.getCaptureStatus()).running, false);
  assert.equal((await bridge.stopCapture()).running, false);

  const check = await bridge.checkServer('http://127.0.0.1:8765');
  assert.equal(check.ok, false);
  assert.deepEqual(check.sessions, []);

  await assert.rejects(() => bridge.saveConfig(DEFAULT_DESKTOP_CONFIG), /unavailable in browser mode/);
  await assert.rejects(() => bridge.startCapture(DEFAULT_DESKTOP_CONFIG), /unavailable in browser mode/);

  const unsub = bridge.subscribeTelemetry(() => {
    throw new Error('should never fire in browser mode');
  });
  assert.doesNotThrow(() => unsub());
});

test('createHostBridge wires frozen Tauri IPC invoke commands and telemetry/status listeners', async (t) => {
  const invoked: { cmd: string; args?: Record<string, unknown> }[] = [];
  const handlers = new Map<string, (ev: TauriEvent<TelemetrySnapshot>) => void>();
  const unlistened: string[] = [];

  const mockDevices: AudioDevice[] = [
    { id: 'loop-1', name: 'Speakers (Loopback)', kind: 'loopback', is_default: true },
    { id: 'mic-1', name: 'USB Mic', kind: 'mic', is_default: true },
  ];
  const mockHost: HostInfo = { platform: 'windows', version: '0.3.1-rc.1', supports_capture: true };
  const mockConfig: DesktopConfig = {
    ...DEFAULT_DESKTOP_CONFIG,
    server_url: 'http://192.168.1.20:8765',
    session_id: 'interview-1',
    has_auth_token: true,
    paired_server_url: 'http://192.168.1.20:8765',
  };
  assert.equal('auth_token' in DEFAULT_DESKTOP_CONFIG, false);
  assert.equal(DEFAULT_DESKTOP_CONFIG.has_auth_token, false);
  assert.equal(DEFAULT_DESKTOP_CONFIG.paired_server_url, null);
  assert.equal('auth_token' in mockConfig, false);
  const mockCheck: ServerCheckResult = { ok: true, version: '0.3.1-rc.1', sessions: ['default', 'interview-1'], error: null };
  const mockRunning: TelemetrySnapshot = {
    running: true,
    server_url: 'http://192.168.1.20:8765',
    session_id: 'interview-1',
    aec_active: true,
    sys: { enabled: true, state: 'healthy', rms: 0.16, peak: 0.4, active: true, error: null },
    mic: { enabled: true, state: 'healthy', rms: 0.04, peak: 0.1, active: true, error: null },
    error: null,
  };
  const mockStopped = createIdleTelemetry('http://192.168.1.20:8765', 'interview-1');

  const mockTauri: TauriGlobal = {
    core: {
      invoke: async <T = unknown>(cmd: string, args?: Record<string, unknown>): Promise<T> => {
        invoked.push(args ? { cmd, args } : { cmd });
        switch (cmd) {
          case 'get_host_info': return mockHost as T;
          case 'list_audio_devices': return mockDevices as T;
          case 'load_client_config': return mockConfig as T;
          case 'save_client_config': return (args?.['config'] ?? mockConfig) as T;
          case 'check_server': return mockCheck as T;
          case 'start_capture': return mockRunning as T;
          case 'stop_capture': return mockStopped as T;
          case 'get_capture_status': return mockRunning as T;
          default: throw new Error(`Unexpected command: ${cmd}`);
        }
      },
    },
    event: {
      listen: async <T = unknown>(eventName: string, cb: (ev: TauriEvent<T>) => void) => {
        handlers.set(eventName, cb as (ev: TauriEvent<TelemetrySnapshot>) => void);
        return () => {
          unlistened.push(eventName);
          handlers.delete(eventName);
        };
      },
    },
  };

  assert.equal(isTauriRuntime(mockTauri), true);
  const bridge = createHostBridge(mockTauri);
  assert.equal(bridge.isDesktopHost, true);

  assert.deepEqual(await bridge.getHostInfo(), mockHost);
  assert.deepEqual(await bridge.listAudioDevices(), mockDevices);
  assert.deepEqual(await bridge.loadConfig(), mockConfig);
  assert.deepEqual(await bridge.saveConfig(mockConfig), mockConfig);
  assert.deepEqual(await bridge.checkServer('http://192.168.1.20:8765'), mockCheck);
  assert.deepEqual(await bridge.startCapture(mockConfig), mockRunning);
  assert.deepEqual(await bridge.getCaptureStatus(), mockRunning);
  assert.deepEqual(await bridge.stopCapture(), mockStopped);

  assert.deepEqual(invoked, [
    { cmd: 'get_host_info' },
    { cmd: 'list_audio_devices' },
    { cmd: 'load_client_config' },
    { cmd: 'save_client_config', args: { config: mockConfig } },
    { cmd: 'check_server', args: { serverUrl: 'http://192.168.1.20:8765' } },
    { cmd: 'start_capture', args: { config: mockConfig } },
    { cmd: 'get_capture_status' },
    { cmd: 'stop_capture' },
  ]);
  for (const call of invoked) {
    assert.equal(call.args ? ('authToken' in call.args) : false, false, `Unexpected authToken arg in ${call.cmd}`);
  }

  const received: TelemetrySnapshot[] = [];
  const unsub = bridge.subscribeTelemetry((snap) => received.push(snap));
  t.after(() => unsub());
  await flushMicrotasks();

  assert.deepEqual([...handlers.keys()].sort(), ['sidear://status', 'sidear://telemetry']);
  handlers.get('sidear://telemetry')?.({ payload: mockRunning });
  handlers.get('sidear://status')?.({ payload: mockStopped });
  assert.equal(received.length, 2);
  assert.equal(received[0]?.running, true);
  assert.equal(received[1]?.running, false);

  unsub();
  assert.deepEqual([...unlistened].sort(), ['sidear://status', 'sidear://telemetry']);
  assert.equal(handlers.size, 0);

  // Calling cleanup before listen() resolves still runs unlisten when the promise resolves
  let resolveDelayed!: (fn: () => void) => void;
  let delayedCleaned = 0;
  const raceBridge = createHostBridge({
    core: { invoke: async () => undefined as never },
    event: {
      listen: () => new Promise((resolve) => {
        resolveDelayed = resolve;
      }),
    },
  });
  const unsubEarly = raceBridge.subscribeTelemetry(() => undefined);
  unsubEarly();
  resolveDelayed(() => { delayedCleaned += 1; });
  await flushMicrotasks();
  assert.equal(delayedCleaned, 1);
});

test('extractLocalCaptureAlerts surfaces local capture faults and perceptualMeterLevel clamps safely', () => {
  assert.deepEqual(extractLocalCaptureAlerts(null), []);
  assert.deepEqual(extractLocalCaptureAlerts(createIdleTelemetry()), []);

  const faultSnap: TelemetrySnapshot = {
    running: true,
    server_url: 'http://127.0.0.1:8765',
    session_id: 'demo',
    aec_active: false,
    sys: { enabled: true, state: 'failed', rms: 0, peak: 0, active: false, error: 'WASAPI device invalidated' },
    mic: { enabled: true, state: 'reopening', rms: 0, peak: 0, active: false, error: 'Reopening mic' },
    error: 'Server WS upload timed out',
  };
  const alerts = extractLocalCaptureAlerts(faultSnap);
  assert.deepEqual(
    alerts.map((a) => [a.id, a.kind, a.detail, a.source]),
    [
      ['local-capture-error', 'error', 'Server WS upload timed out', 'desktop-host'],
      ['local-capture-sys', 'error', 'WASAPI device invalidated', 'desktop-host'],
      ['local-capture-mic-reopening', 'warning', 'Reopening mic', 'desktop-host'],
    ],
  );

  assert.equal(perceptualMeterLevel(0), 0);
  assert.equal(perceptualMeterLevel(-0.5), 0);
  assert.equal(perceptualMeterLevel(Number.NaN), 0);
  assert.equal(perceptualMeterLevel(0.25), 0.5);
  assert.equal(perceptualMeterLevel(2.5), 1);

  // Origin normalization and pairing status matching (default ports, case-insensitivity, mismatches)
  assert.equal(serverOriginKey('HTTP://127.0.0.1:80/api'), 'http://127.0.0.1');
  assert.equal(serverOriginKey('https://Sidear.Example:443/live'), 'https://sidear.example');
  assert.equal(serverOriginKey('ws://127.0.0.1:8765'), null);
  assert.equal(serverOriginKey(''), null);

  assert.deepEqual(
    describeDesktopPairingState('http://127.0.0.1:8765', false, 'http://127.0.0.1:8765'),
    { status: 'unpaired' },
  );
  assert.deepEqual(
    describeDesktopPairingState('http://127.0.0.1/', true, 'http://127.0.0.1:80'),
    { status: 'paired_match', pairedServerUrl: 'http://127.0.0.1:80' },
  );
  assert.deepEqual(
    describeDesktopPairingState('https://SIDEAR.EXAMPLE/sub', true, 'https://sidear.example:443'),
    { status: 'paired_match', pairedServerUrl: 'https://sidear.example:443' },
  );
  assert.deepEqual(
    describeDesktopPairingState('http://127.0.0.1:9000', true, 'http://127.0.0.1:8765'),
    { status: 'paired_mismatch', pairedServerUrl: 'http://127.0.0.1:8765', targetOrigin: 'http://127.0.0.1:9000' },
  );
  assert.deepEqual(
    describeDesktopPairingState('http://127.0.0.1:8765', true, null),
    { status: 'paired_unbound', pairedServerUrl: null },
  );
});

test('SidearClient.reconfigure switches server/session, resets store, and uses cookie credentials without raw auth tokens', async (t) => {
  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
  });

  const fetched: { url: string; method: string; auth: string | null; credentials?: RequestCredentials; body?: unknown }[] = [];
  const wsLog: { url: string; closed: boolean }[] = [];

  globalThis.WebSocket = class FakeWs {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onclose?: (e: CloseEvent) => void;
    private entry: { url: string; closed: boolean };
    constructor(url: string) {
      this.entry = { url, closed: false };
      wsLog.push(this.entry);
      queueMicrotask(() => this.onopen?.());
    }
    close() {
      this.entry.closed = true;
    }
  } as unknown as typeof WebSocket;

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const headers = new Headers(init?.headers);
    fetched.push({
      url,
      method: init?.method ?? 'GET',
      auth: headers.get('Authorization'),
      credentials: init?.credentials,
      body: init?.body ? JSON.parse(String(init.body)) : undefined,
    });
    if (url.endsWith('/api/sessions/s1/snapshot')) {
      const snap: SessionSnapshot = {
        session_id: 's1',
        last_seq: 7,
        speakers: { 'mic:spk_1': { speaker_id: 'mic:spk_1', name: 'Alice', color: '#10b981' } },
        segments: [{ seg_id: 'old_seg', track: 'mic', speaker_id: 'mic:spk_1', text: 'Old session text', t_start: 0, t_end: 1, is_final: true }],
        states: { summary: { topic: 'Old' } },
        cards: [{ card_id: 'c1', plugin: 'notes', kind: 'info', title: 'Old card', body: 'hi', ts: Date.now() / 1000 }],
        capabilities: { diagnostics: true },
        permissions: { edit_speakers: false, send_input: true, flag_anomaly: true },
      };
      return new Response(JSON.stringify(snap), { status: 200 });
    }
    if (url.endsWith('/api/sessions/s2/snapshot')) {
      const snap = runningSnapshot({
        session_id: 's2',
        last_seq: 2,
        segments: [{ seg_id: 'new_seg', track: 'sys', speaker_id: 'sys:spk_1', text: 'New session text', t_start: 0, t_end: 1, is_final: true }],
      });
      return new Response(JSON.stringify(snap), { status: 200 });
    }
    if (url.endsWith('/api/health')) {
      return new Response(JSON.stringify({ status: 'ok', version: '0.3.1-rc.1' }), { status: 200 });
    }
    if (url.endsWith('/api/sessions') && (init?.method ?? 'GET') === 'GET') {
      return new Response(JSON.stringify({ sessions: ['default', 's2'] }), { status: 200 });
    }
    if (url.endsWith('/api/sessions') && init?.method === 'POST') {
      const body = init.body ? (JSON.parse(String(init.body)) as { session_id?: string }) : {};
      if (!body.session_id) {
        return new Response(JSON.stringify({ detail: 'session_id is required' }), { status: 422 });
      }
      if (body.session_id === 'exists') {
        return new Response(JSON.stringify({ detail: 'Session already exists: exists' }), { status: 409 });
      }
      return new Response(JSON.stringify({ session_id: body.session_id }), { status: 201 });
    }
    if (url.endsWith('/api/sessions/s2') && init?.method === 'DELETE') {
      return new Response(JSON.stringify({ ok: true, session_id: 's2' }), { status: 200 });
    }
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  }) as typeof fetch;

  const store = new SidearStore('s1');
  const client = new SidearClient({ apiBase: 'http://server-a:8765', sessionId: 's1' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  client.start();
  await flushMicrotasks();
  assert.equal(store.sessionId, 's1');
  assert.equal(store.segments[0]?.seg_id, 'old_seg');
  assert.deepEqual(store.capabilities, { editSpeakers: false, sendInput: true, flagAnomaly: true, readOnly: false });
  assert.equal(wsLog[0]?.url, 'ws://server-a:8765/ws/sessions/s1/events?since_seq=7');
  assert.equal(fetched[0]?.auth, null);
  assert.equal(fetched[0]?.credentials, 'same-origin');

  // Switch server + session cleanly at runtime
  client.reconfigure({ apiBase: 'http://server-b:8765/', sessionId: 's2' });
  // Immediately after reconfigure (before fetch resolves), old WS is closed and old session state is cleared
  assert.equal(wsLog[0]?.closed, true);
  assert.equal(store.sessionId, 's2');
  assert.equal(store.segments.length, 0);
  assert.equal(store.cards.length, 0);
  assert.equal(store.lastSeq, 0);
  assert.deepEqual(store.capabilities, { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true });

  await flushMicrotasks();
  assert.equal(store.segments[0]?.seg_id, 'new_seg');
  assert.deepEqual(store.capabilities, { editSpeakers: true, sendInput: true, flagAnomaly: false, readOnly: false });
  assert.equal(wsLog[1]?.url, 'ws://server-b:8765/ws/sessions/s2/events?since_seq=2');
  assert.equal(fetched[1]?.url, 'http://server-b:8765/api/sessions/s2/snapshot');
  assert.equal(fetched[1]?.auth, null);

  // Session management helpers require explicit sessionId and propagate HTTP status without browser Bearer headers
  assert.deepEqual(await client.checkHealth(), { status: 'ok', version: '0.3.1-rc.1' });
  assert.deepEqual(await client.listSessions(), ['default', 's2']);
  assert.deepEqual(await client.createSession('interview-9'), { session_id: 'interview-9' });
  const fetchedBeforeBlank = fetched.length;
  await assert.rejects(() => client.createSession('   '), /Session ID is required/);
  assert.equal(fetched.length, fetchedBeforeBlank);
  await assert.rejects(
    () => client.createSession('exists'),
    (err: unknown) => {
      assert.ok(err instanceof Error);
      assert.equal((err as ClientRequestError).status, 409);
      return true;
    },
  );
  assert.deepEqual(await client.deleteSession('s2'), { ok: true, session_id: 's2' });

  for (const call of fetched) {
    assert.equal(call.auth, null);
    assert.equal(call.credentials, 'same-origin');
  }
});

test('ServerCapabilities requires explicit permissions (default-deny) and always posts to canonical /markers', async (t) => {
  // Missing snapshot / missing permissions default-deny rather than optimistically assuming writable
  assert.deepEqual(parseServerCapabilities(null), {
    editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true,
  });
  assert.deepEqual(parseServerCapabilities({}), {
    editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true,
  });
  assert.deepEqual(
    parseServerCapabilities({ capabilities: { diagnostics: true } }),
    { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true },
  );
  assert.deepEqual(
    parseServerCapabilities({
      capabilities: { diagnostics: true },
      permissions: { edit_speakers: true, send_input: false, flag_anomaly: false },
    }),
    { editSpeakers: true, sendInput: false, flagAnomaly: false, readOnly: false },
  );
  assert.deepEqual(
    parseServerCapabilities({
      capabilities: { diagnostics: true },
      permissions: { edit_speakers: false, send_input: true, flag_anomaly: false },
    }),
    { editSpeakers: false, sendInput: true, flagAnomaly: false, readOnly: false },
  );
  assert.deepEqual(
    parseServerCapabilities({
      capabilities: { diagnostics: true },
      permissions: { edit_speakers: false, send_input: false, flag_anomaly: true },
    }),
    { editSpeakers: false, sendInput: false, flagAnomaly: true, readOnly: false },
  );
  assert.deepEqual(
    parseServerCapabilities({
      capabilities: { diagnostics: false },
      permissions: { edit_speakers: false, send_input: false, flag_anomaly: false },
    }),
    { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true },
  );
  // viewer_role=viewer forces all three permissions false and readOnly true even if snapshot claims otherwise
  assert.deepEqual(
    parseServerCapabilities({
      capabilities: { diagnostics: true },
      permissions: { edit_speakers: true, send_input: true, flag_anomaly: true },
      viewer_role: 'viewer',
    }),
    { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true },
  );

  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const calls: { url: string; method?: string; body?: unknown }[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({
      url: String(input),
      method: init?.method,
      body: init?.body ? JSON.parse(String(init.body)) : undefined,
    });
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  }) as typeof fetch;

  const store = new SidearStore('demo');
  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'demo' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  // Default before snapshot arrives: all permissions denied -> rejects with ZERO fetch calls
  assert.deepEqual(store.capabilities, { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true });
  await assert.rejects(() => client.updateSpeaker('mic:spk_1', { name: 'Early' }), /speaker editing is disabled/);
  await assert.rejects(() => client.sendUserInput('early ask'), /sending input is disabled/);
  await assert.rejects(() => client.flagSegmentAnomaly('seg_1', 'overlap'), /not enabled/);
  assert.equal(calls.length, 0);

  // Independent gating #1: send_input: false blocks Ask AI while edit_speakers: true still works
  store.applySnapshot(runningSnapshot({
    session_id: 'demo',
    last_seq: 1,
    permissions: { edit_speakers: true, send_input: false, flag_anomaly: false },
    capabilities: { diagnostics: false },
  }));
  await assert.rejects(() => client.sendUserInput('blocked ask'), /sending input is disabled/);
  await assert.rejects(() => client.flagSegmentAnomaly('seg_1'), /not enabled/);
  assert.equal(calls.length, 0);
  await client.updateSpeaker('mic:spk_1', { name: 'Alice' });
  await client.reassignSegmentSpeaker('seg_1', 'mic:spk_1');
  assert.deepEqual(calls.map((c) => c.url), [
    'http://127.0.0.1:8765/api/sessions/demo/speakers/mic%3Aspk_1',
    'http://127.0.0.1:8765/api/sessions/demo/segments/seg_1/speaker',
  ]);

  // Independent gating #2: edit_speakers: false blocks speaker edits while send_input: true still works
  store.applySnapshot(runningSnapshot({
    session_id: 'demo',
    last_seq: 2,
    permissions: { edit_speakers: false, send_input: true, flag_anomaly: false },
    capabilities: { diagnostics: false },
  }));
  await assert.rejects(() => client.updateSpeaker('mic:spk_1', { name: 'Bob' }), /speaker editing is disabled/);
  await assert.rejects(() => client.reassignSegmentSpeaker('seg_1', 'mic:spk_2'), /speaker editing is disabled/);
  assert.equal(calls.length, 2);
  await client.sendUserInput('allowed ask');
  assert.equal(calls[2]?.url, 'http://127.0.0.1:8765/api/sessions/demo/inputs');

  // Independent gating #3: flag_anomaly: true posts strictly to canonical /markers
  store.applySnapshot(runningSnapshot({
    session_id: 'demo',
    last_seq: 3,
    permissions: { edit_speakers: false, send_input: false, flag_anomaly: true },
    capabilities: { diagnostics: true },
  }));
  assert.deepEqual(store.capabilities, { editSpeakers: false, sendInput: false, flagAnomaly: true, readOnly: false });
  await assert.rejects(() => client.updateSpeaker('mic:spk_1', { name: 'No' }), /speaker editing is disabled/);
  await assert.rejects(() => client.sendUserInput('no ask'), /sending input is disabled/);
  await client.flagSegmentAnomaly('  seg_1  ', '  speaker drift  ');
  assert.deepEqual(calls[3], {
    url: 'http://127.0.0.1:8765/api/sessions/demo/markers',
    method: 'POST',
    body: { seg_id: 'seg_1', note: 'speaker drift' },
  });

  await assert.rejects(() => client.flagSegmentAnomaly('   '), /Segment ID is required/);
});

test('extractHashPairCode parses #pair fragment, strips history immediately, and pairBrowser uses same-origin cookie', async (t) => {
  const replaced: string[] = [];
  const fakeHistory = {
    replaceState: (_data: unknown, _unused: string, url?: string | URL | null) => {
      replaced.push(String(url ?? ''));
    },
  };

  assert.equal(
    extractHashPairCode({ hash: '#pair=invite_code_123', pathname: '/live', search: '?v=1' }, fakeHistory),
    'invite_code_123',
  );
  assert.deepEqual(replaced, ['/live?v=1']);

  assert.equal(
    extractHashPairCode({ hash: '#foo=bar&pair=second_code_456&baz=1', pathname: '/', search: '' }, fakeHistory),
    'second_code_456',
  );
  assert.deepEqual(replaced, ['/live?v=1', '/']);

  // Non-pair or blank fragments return null without touching history
  assert.equal(extractHashPairCode({ hash: '#other=1', pathname: '/', search: '' }, fakeHistory), null);
  assert.equal(extractHashPairCode({ hash: '#pair=%20%20', pathname: '/', search: '' }, fakeHistory), null);
  assert.equal(extractHashPairCode({ hash: '', pathname: '/', search: '' }, fakeHistory), null);
  assert.equal(replaced.length, 2);

  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const calls: { url: string; method?: string; credentials?: RequestCredentials; body?: unknown }[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({
      url: String(input),
      method: init?.method,
      credentials: init?.credentials,
      body: init?.body ? JSON.parse(String(init.body)) : undefined,
    });
    return new Response(
      JSON.stringify({ role: 'viewer', session_id: 'call-paired', device_id: 'dev_9', token: 'secret-never-exposed' }),
      { status: 200 },
    );
  }) as typeof fetch;

  const store = new SidearStore('default');
  const client = new SidearClient({ apiBase: '', sessionId: 'default' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  const paired = await client.pairBrowser('  invite_code_123  ');
  assert.deepEqual(paired, { role: 'viewer', session_id: 'call-paired', device_id: 'dev_9' });
  assert.equal('token' in paired, false);
  assert.deepEqual(calls, [
    {
      url: '/api/pair',
      method: 'POST',
      credentials: 'same-origin',
      body: { code: 'invite_code_123' },
    },
  ]);
});

test('Desktop SidearClient routes HTTP via serverRequest and live stream via native events with zero browser sockets', async (t) => {
  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  const origEs = globalThis.EventSource;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
    globalThis.EventSource = origEs;
  });

  // Traps: Desktop mode must NEVER touch browser fetch, WebSocket, or EventSource
  globalThis.fetch = (() => { throw new Error('Browser fetch must not be called in desktop host mode'); }) as typeof fetch;
  globalThis.WebSocket = class ForbiddenWs {
    constructor() { throw new Error('Browser WebSocket must not be called in desktop host mode'); }
  } as unknown as typeof WebSocket;
  globalThis.EventSource = class ForbiddenEs {
    constructor() { throw new Error('Browser EventSource must not be called in desktop host mode'); }
  } as unknown as typeof EventSource;

  const invoked: { cmd: string; args?: Record<string, unknown> }[] = [];
  const listeners = new Map<string, (ev: TauriEvent<unknown>) => void>();
  const unlistened: string[] = [];

  const mockTauri: TauriGlobal = {
    core: {
      invoke: async <T = unknown>(cmd: string, args?: Record<string, unknown>): Promise<T> => {
        invoked.push(args ? { cmd, args } : { cmd });
        if (cmd === 'server_request') {
          const path = String(args?.['path'] ?? '');
          const method = String(args?.['method'] ?? 'GET');
          if (path === '/api/capabilities') {
            return { status: 200, ok: true, body: { pairing: true, diagnostics: true }, text: '{"pairing":true,"diagnostics":true}' } as ServerHttpResponse as T;
          }
          if (path === '/api/sessions/call-desk/invites' && method === 'POST') {
            return { status: 200, ok: true, body: { code: 'mob_code_1', expires_in: 120 }, text: '{"code":"mob_code_1","expires_in":120}' } as ServerHttpResponse as T;
          }
          if (path === '/api/sessions/call-desk/export?format=md') {
            return { status: 200, ok: true, body: undefined, text: '# Transcript\nHello' } as ServerHttpResponse as T;
          }
          return { status: 200, ok: true, body: { ok: true }, text: '{"ok":true}' } as ServerHttpResponse as T;
        }
        if (cmd === 'pair_desktop') {
          return { role: 'desktop', session_id: null, device_id: 'desk-1', paired: true } as DesktopPairResult as T;
        }
        if (cmd === 'subscribe_session_events' || cmd === 'unsubscribe_session_events' || cmd === 'clear_desktop_auth') {
          return undefined as T;
        }
        throw new Error(`Unexpected command: ${cmd}`);
      },
    },
    event: {
      listen: async <T = unknown>(eventName: string, cb: (ev: TauriEvent<T>) => void) => {
        listeners.set(eventName, cb as (ev: TauriEvent<unknown>) => void);
        return () => {
          unlistened.push(eventName);
          listeners.delete(eventName);
        };
      },
    },
  };

  const bridge = createHostBridge(mockTauri);
  assert.equal(bridge.isDesktopHost, true);

  const pairRes = await bridge.pairDesktop({ serverUrl: 'https://sidear.example', code: '  one-time-code  ' });
  assert.deepEqual(pairRes, { role: 'desktop', session_id: null, device_id: 'desk-1', paired: true });
  await bridge.clearDesktopAuth();

  const store = new SidearStore('call-desk');
  const client = new SidearClient({ apiBase: 'https://sidear.example', sessionId: 'call-desk' }, store, bridge);
  t.after(() => { client.stop(); store.dispose(); });

  client.start();
  await flushMicrotasks();

  assert.deepEqual([...listeners.keys()].sort(), [
    'sidear://session-event',
    'sidear://session-snapshot',
    'sidear://session-transport',
  ]);

  const subCall = invoked.find((c) => c.cmd === 'subscribe_session_events');
  assert.deepEqual(subCall, {
    cmd: 'subscribe_session_events',
    args: { serverUrl: 'https://sidear.example', sessionId: 'call-desk' },
  });
  for (const call of invoked) {
    assert.equal(call.args ? ('authToken' in call.args) : false, false, `Unexpected authToken arg in ${call.cmd}`);
  }

  // Deliver native snapshot, live event, and Rust RawEventMsg transport status
  listeners.get('sidear://session-snapshot')?.({
    payload: {
      session_id: 'call-desk',
      status: 'running',
      asr_mode: 'deepseek-diarized',
      last_seq: 4,
      speakers: {},
      segments: [{ seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Native start', t_start: 0, t_end: 1, is_final: true }],
      states: {},
      cards: [],
    },
  });
  listeners.get('sidear://session-transport')?.({
    payload: { status: 'ws', detail: 'Live via native WebSocket' },
  });
  listeners.get('sidear://session-event')?.({
    payload: ev(5, 'transcript.final', { seg_id: 's2', track: 'sys', speaker_id: 'sys:spk_1', text: 'Native event', t_start: 1, t_end: 2 }),
  });

  assert.equal(store.sessionStatus, 'running');
  assert.equal(store.asrMode, 'deepseek-diarized');
  assert.equal(store.transport.kind, 'ws');
  assert.equal(store.segments.length, 2);
  assert.equal(store.segments[1]?.text, 'Native event');

  // HTTP helpers route exclusively through server_request
  assert.deepEqual(await client.checkCapabilities(), { pairing: true, diagnostics: true });
  assert.deepEqual(await client.createSessionInvite(), { code: 'mob_code_1', expires_in: 120 });
  assert.equal(await client.fetchExportText('md'), '# Transcript\nHello');

  // Auth transport states propagate cleanly from native host
  listeners.get('sidear://session-transport')?.({ payload: { kind: 'auth_required', detail: 'HTTP 401' } });
  assert.equal(store.transport.kind, 'auth_required');

  client.stop();
  assert.deepEqual([...unlistened].sort(), [
    'sidear://session-event',
    'sidear://session-snapshot',
    'sidear://session-transport',
  ]);
  await flushMicrotasks();
  assert.ok(invoked.some((c) => c.cmd === 'unsubscribe_session_events'));
  for (const call of invoked) {
    assert.equal(call.args ? ('authToken' in call.args) : false, false, `Unexpected authToken arg in ${call.cmd}`);
  }
});

test('Desktop SidearClient serializes native subscribe/unsubscribe queue and never races reconfigure or start/stop', async (t) => {
  type Deferred = { cmd: string; sessionId?: string; resolve: () => void };
  const log: string[] = [];
  const pending: Deferred[] = [];
  let inFlight = 0;
  let maxConcurrent = 0;
  let unlistenCount = 0;
  let holdListen: ((unlisten: () => void) => void) | null = null;
  let delayNextListen = false;

  const mockTauri: TauriGlobal = {
    core: {
      invoke: <T = unknown>(cmd: string, args?: Record<string, unknown>): Promise<T> => {
        const sid = typeof args?.['sessionId'] === 'string' ? args['sessionId'] : undefined;
        inFlight += 1;
        if (inFlight > maxConcurrent) maxConcurrent = inFlight;
        log.push(`start:${cmd}${sid ? `:${sid}` : ''}`);
        return new Promise<T>((resolve) => {
          pending.push({
            cmd,
            sessionId: sid,
            resolve: () => {
              inFlight -= 1;
              log.push(`end:${cmd}${sid ? `:${sid}` : ''}`);
              resolve(undefined as T);
            },
          });
        });
      },
    },
    event: {
      listen: async () => {
        if (delayNextListen) {
          delayNextListen = false;
          return new Promise<() => void>((resolve) => {
            holdListen = resolve;
          });
        }
        return () => { unlistenCount += 1; };
      },
    },
  };

  const bridge = createHostBridge(mockTauri);
  const store = new SidearStore('s1');
  const client = new SidearClient({ apiBase: 'https://sidear.example', sessionId: 's1' }, store, bridge);
  t.after(() => { client.stop(); store.dispose(); });

  // 1. start(s1) in flight -> rapid reconfigure(s2) -> reconfigure(s3):
  //    ZERO unsubscribe_session_events calls, strictly serialized, stale s2 skipped!
  client.start();
  await flushMicrotasks();
  assert.equal(pending.length, 1);
  assert.equal(pending[0]?.cmd, 'subscribe_session_events');
  assert.equal(pending[0]?.sessionId, 's1');

  client.reconfigure({ sessionId: 's2' });
  client.reconfigure({ sessionId: 's3' });
  await flushMicrotasks();
  // While s1 is still pending, neither s2 nor s3 nor any unsubscribe has started
  assert.equal(pending.length, 1);
  assert.equal(maxConcurrent, 1);

  pending.shift()!.resolve();
  await flushMicrotasks();
  assert.equal(pending.length, 1);
  assert.equal(pending[0]?.cmd, 'subscribe_session_events');
  assert.equal(pending[0]?.sessionId, 's3');

  pending.shift()!.resolve();
  await flushMicrotasks();
  assert.deepEqual(log, [
    'start:subscribe_session_events:s1',
    'end:subscribe_session_events:s1',
    'start:subscribe_session_events:s3',
    'end:subscribe_session_events:s3',
  ]);
  assert.equal(maxConcurrent, 1);

  // 2. start(s3) in flight -> stop() -> start() immediately:
  //    stale stop() unsubscribe is skipped so it NEVER kills the newer subscription!
  log.length = 0;
  client.start();
  await flushMicrotasks();
  assert.equal(pending.length, 1);

  client.stop();
  client.start();
  await flushMicrotasks();
  assert.equal(pending.length, 1);

  pending.shift()!.resolve();
  await flushMicrotasks();
  assert.equal(pending.length, 1);
  assert.equal(pending[0]?.cmd, 'subscribe_session_events');

  pending.shift()!.resolve();
  await flushMicrotasks();
  assert.equal(log.some((e) => e.includes('unsubscribe_session_events')), false);
  assert.equal(maxConcurrent, 1);

  // 3. Actual teardown stop() while subscribe is in flight waits for subscribe to finish, then unsubscribes in order
  log.length = 0;
  client.reconfigure({ sessionId: 's4' });
  await flushMicrotasks();
  assert.equal(pending.length, 1);
  assert.equal(pending[0]?.sessionId, 's4');

  client.stop();
  await flushMicrotasks();
  // Still serialized: unsubscribe has NOT overlapped with s4 subscribe
  assert.equal(pending.length, 1);
  pending.shift()!.resolve();
  await flushMicrotasks();
  assert.equal(pending.length, 1);
  assert.equal(pending[0]?.cmd, 'unsubscribe_session_events');
  pending.shift()!.resolve();
  await flushMicrotasks();
  assert.deepEqual(log, [
    'start:subscribe_session_events:s4',
    'end:subscribe_session_events:s4',
    'start:unsubscribe_session_events',
    'end:unsubscribe_session_events',
  ]);
  assert.equal(maxConcurrent, 1);

  // 4. stop() while subscribeNativeSession is still pending cleans up unlisten without calling subscribe_session_events
  log.length = 0;
  delayNextListen = true;
  const unlistenBefore = unlistenCount;
  client.start();
  await flushMicrotasks();
  assert.ok(holdListen);
  client.stop();
  let delayedCleaned = 0;
  (holdListen as (fn: () => void) => void)(() => { delayedCleaned += 1; });
  await flushMicrotasks();
  assert.equal(delayedCleaned, 1);
  assert.equal(log.length, 0);
  assert.ok(unlistenCount >= unlistenBefore);
});

test('POST /api/sessions diagnostics default OFF vs opt-in, fresh UUID retry, never auto-adopt 409, and strict running snapshot checks', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  assert.match(generateSessionId(), /^call-[0-9a-f-]+$/i);

  const requests: { method: string; url: string; body?: unknown }[] = [];
  let transientFailuresLeft = 1;
  const snapshots = new Map<string, SessionSnapshot>([
    ['call-conflict', { session_id: 'call-conflict', status: 'finished', asr_mode: 'deepseek-diarized', last_seq: 9, speakers: {}, segments: [], states: {}, cards: [] }],
    ['call-dead-asr', { session_id: 'call-dead-asr', status: 'running', asr_mode: 'none', last_seq: 0, speakers: {}, segments: [], states: {}, cards: [] }],
    ['call-missing-asr', { session_id: 'call-missing-asr', status: 'running', last_seq: 0, speakers: {}, segments: [], states: {}, cards: [] }],
    ['call-finishing', { session_id: 'call-finishing', status: 'finishing', asr_mode: 'deepseek', last_seq: 3, speakers: {}, segments: [], states: {}, cards: [] }],
    ['call-no-status', { session_id: 'call-no-status', asr_mode: 'deepseek', last_seq: 0, speakers: {}, segments: [], states: {}, cards: [] }],
    ['call-ok-1', runningSnapshot({ session_id: 'call-ok-1' })],
    ['call-ok-2', runningSnapshot({ session_id: 'call-ok-2' })],
    ['call-diag-1', runningSnapshot({ session_id: 'call-diag-1', permissions: { edit_speakers: true, send_input: true, flag_anomaly: true }, capabilities: { diagnostics: true } })],
  ]);

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const method = init?.method ?? 'GET';
    const body = init?.body ? JSON.parse(String(init.body)) : undefined;
    requests.push({ method, url, body });

    if (url.endsWith('/api/sessions') && method === 'POST') {
      const sid = String((body as { session_id?: string }).session_id ?? '');
      if (sid === 'call-conflict') {
        return new Response(JSON.stringify({ detail: 'Session already exists' }), { status: 409 });
      }
      if (sid === 'call-ok-1' && transientFailuresLeft > 0) {
        transientFailuresLeft -= 1;
        return new Response(JSON.stringify({ detail: 'Temporary init failure' }), { status: 503 });
      }
      return new Response(JSON.stringify({ session_id: sid }), { status: 201 });
    }
    const snapMatch = /\/api\/sessions\/([^/]+)\/snapshot$/.exec(url);
    if (snapMatch) {
      const sid = decodeURIComponent(snapMatch[1] ?? '');
      const snap = snapshots.get(sid);
      if (snap) return new Response(JSON.stringify(snap), { status: 200 });
      return new Response(JSON.stringify({ detail: 'Not found' }), { status: 404 });
    }
    return new Response(JSON.stringify({ detail: 'Unhandled' }), { status: 404 });
  }) as typeof fetch;

  const store = new SidearStore('default');
  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'default' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  // 1. Transient 503 returns retrySessionId so retry reuses the exact same generated UUID with diagnostics: false default
  let retryId: string | null | undefined;
  await assert.rejects(
    () => prepareSessionForCapture(client, { generateId: () => 'call-ok-1' }),
    (err: unknown) => {
      retryId = (err as PrepareSessionError).retrySessionId;
      return err instanceof Error && /Temporary init failure/.test(err.message);
    },
  );
  assert.equal(retryId, 'call-ok-1');

  const okRes = await prepareSessionForCapture(client, {
    pendingSessionId: retryId,
    generateId: () => 'call-should-not-be-used',
  });
  assert.equal(okRes.sessionId, 'call-ok-1');
  assert.equal(okRes.created, true);
  assert.deepEqual(requests[0]?.body, { session_id: 'call-ok-1', diagnostics: false });
  assert.deepEqual(requests[1]?.body, { session_id: 'call-ok-1', diagnostics: false });

  // Consecutive Start (e.g. after Tray Stop or UI Stop) always generates a fresh UUID with no stale session state
  const secondRes = await prepareSessionForCapture(client, { generateId: () => 'call-ok-2' });
  assert.equal(secondRes.sessionId, 'call-ok-2');
  assert.equal(secondRes.created, true);

  // 2. Explicit diagnostics: true opt-in sends diagnostics: true
  const diagRes = await prepareSessionForCapture(client, {
    diagnostics: true,
    generateId: () => 'call-diag-1',
  });
  assert.equal(diagRes.sessionId, 'call-diag-1');
  const diagPost = requests.find((r) => r.method === 'POST' && (r.body as { session_id?: string })?.session_id === 'call-diag-1');
  assert.deepEqual(diagPost?.body, { session_id: 'call-diag-1', diagnostics: true });

  // 3. HTTP 409 NEVER auto-adopts; fetches snapshot and reports status + asr_mode
  await assert.rejects(
    () => prepareSessionForCapture(client, { generateId: () => 'call-conflict' }),
    (err: unknown) => {
      const prep = err as PrepareSessionError;
      assert.equal(prep.status, 409);
      assert.equal(prep.retrySessionId, null);
      assert.equal(prep.conflictSnapshot?.status, 'finished');
      assert.match(prep.message, /already exists.*status: finished.*ASR: deepseek-diarized/);
      return true;
    },
  );

  // 4. Aborts capture when snapshot status is not explicitly 'running' (including finishing or missing status)
  await assert.rejects(
    () => prepareSessionForCapture(client, { generateId: () => 'call-finishing' }),
    /is finishing \(must be running\)/,
  );
  await assert.rejects(
    () => prepareSessionForCapture(client, { generateId: () => 'call-no-status' }),
    /is unknown \(must be running\)/,
  );

  // 5. Aborts capture when snapshot asr_mode is 'none' or missing
  await assert.rejects(
    () => prepareSessionForCapture(client, { generateId: () => 'call-dead-asr' }),
    /no ASR engine active \(asr_mode=none\)/,
  );
  await assert.rejects(
    () => prepareSessionForCapture(client, { generateId: () => 'call-missing-asr' }),
    /no ASR engine active \(asr_mode=missing\)/,
  );
});

test('Browser WS close (1000) and SSE EOF fetch /snapshot once and stop cleanly when status=finished without retry loops', async (t) => {
  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  const origEs = globalThis.EventSource;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
    globalThis.EventSource = origEs;
  });

  // 1. WebSocket normal close (code 1000) after session finishes -> fetches /snapshot once, applies final state, stops reconnecting
  let wsFetchCount = 0;
  let wsStatus: 'running' | 'finished' = 'running';
  const wsSockets: Array<{ onopen?: () => void; onclose?: (e: CloseEvent) => void; close(): void }> = [];

  globalThis.WebSocket = class MockWs {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onclose?: (e: CloseEvent) => void;
    constructor() {
      wsSockets.push(this);
      queueMicrotask(() => this.onopen?.());
    }
    close() { /* noop */ }
  } as unknown as typeof WebSocket;

  globalThis.fetch = (async () => {
    wsFetchCount += 1;
    const snap: SessionSnapshot = wsStatus === 'finished'
      ? {
          session_id: 'call-fin-ws',
          status: 'finished',
          asr_mode: 'deepseek-diarized',
          last_seq: 9,
          speakers: { 'mic:spk_1': { speaker_id: 'mic:spk_1', name: 'Host', color: '#3b82f6' } },
          segments: [{ seg_id: 's_end', track: 'mic', speaker_id: 'mic:spk_1', text: 'Goodbye', t_start: 5, t_end: 6, is_final: true }],
          states: {},
          cards: [],
          permissions: { edit_speakers: false, send_input: false, flag_anomaly: false },
          capabilities: { diagnostics: false },
        }
      : runningSnapshot({ session_id: 'call-fin-ws', last_seq: 2 });
    return new Response(JSON.stringify(snap), { status: 200 });
  }) as typeof fetch;

  const wsStore = new SidearStore('call-fin-ws');
  const wsClient = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'call-fin-ws' }, wsStore);
  t.after(() => { wsClient.stop(); wsStore.dispose(); });

  wsClient.start();
  await flushMicrotasks();
  assert.equal(wsFetchCount, 1);
  assert.equal(wsStore.transport.kind, 'ws');
  assert.equal(wsStore.sessionStatus, 'running');

  wsStatus = 'finished';
  wsSockets[0]?.onclose?.({ code: 1000 } as CloseEvent);
  await flushMicrotasks();
  assert.equal(wsFetchCount, 2);
  assert.equal(wsStore.sessionStatus, 'finished');
  assert.equal(wsStore.segments[0]?.text, 'Goodbye');
  assert.equal(wsStore.transport.kind, 'ws');
  assert.equal(wsStore.transport.detail, 'Session finished');
  assert.equal(wsStore.capabilities.readOnly, true);
  assert.equal(wsSockets.length, 1);

  // If WS closes while session is STILL running, it fetches /snapshot once then schedules normal reconnect backoff
  const liveStore = new SidearStore('call-live-ws');
  const liveClient = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'call-live-ws' }, liveStore);
  t.after(() => { liveClient.stop(); liveStore.dispose(); });
  wsStatus = 'running';
  liveClient.start();
  await flushMicrotasks();
  const liveSock = wsSockets[wsSockets.length - 1];
  liveSock?.onclose?.({ code: 1006 } as CloseEvent);
  await flushMicrotasks();
  assert.equal(liveStore.transport.kind, 'reconnecting');

  // 2. SSE EOF (onerror) after session finishes -> closes EventSource, fetches /snapshot once, stops without retrying
  let sseFetchCount = 0;
  let sseStatus: 'running' | 'finished' = 'running';
  let sseClosed = 0;
  let lastEs: { onopen?: () => void; onerror?: () => void; close(): void } | undefined;

  globalThis.WebSocket = class NoWs {
    constructor() { throw new Error('force SSE'); }
  } as unknown as typeof WebSocket;

  globalThis.EventSource = class MockEs {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onerror?: () => void;
    constructor() {
      lastEs = this;
      queueMicrotask(() => this.onopen?.());
    }
    addEventListener() { /* noop */ }
    close() { sseClosed += 1; }
  } as unknown as typeof EventSource;

  globalThis.fetch = (async () => {
    sseFetchCount += 1;
    const snap: SessionSnapshot = sseStatus === 'finished'
      ? {
          session_id: 'call-fin-sse',
          status: 'finished',
          asr_mode: 'deepseek-diarized',
          last_seq: 12,
          speakers: {},
          segments: [{ seg_id: 's_sse', track: 'sys', speaker_id: 'sys:spk_1', text: 'Final via SSE', t_start: 8, t_end: 9, is_final: true }],
          states: {},
          cards: [],
          permissions: { edit_speakers: false, send_input: false, flag_anomaly: false },
          capabilities: { diagnostics: false },
        }
      : runningSnapshot({ session_id: 'call-fin-sse', last_seq: 4 });
    return new Response(JSON.stringify(snap), { status: 200 });
  }) as typeof fetch;

  const sseStore = new SidearStore('call-fin-sse');
  const sseClient = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'call-fin-sse' }, sseStore);
  t.after(() => { sseClient.stop(); sseStore.dispose(); });

  sseClient.start();
  await flushMicrotasks();
  assert.equal(sseFetchCount, 1);
  assert.equal(sseStore.transport.kind, 'sse');

  sseStatus = 'finished';
  lastEs?.onerror?.();
  await flushMicrotasks();
  assert.equal(sseClosed, 1);
  assert.equal(sseFetchCount, 2);
  assert.equal(sseStore.sessionStatus, 'finished');
  assert.equal(sseStore.segments[0]?.text, 'Final via SSE');
  assert.equal(sseStore.transport.kind, 'sse');
  assert.equal(sseStore.transport.detail, 'Session finished');
  assert.equal(sseStore.capabilities.readOnly, true);
});

test('POST /api/sessions/{id}/finish applies final snapshot with status finished while keeping host exportable', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const calls: { method: string; url: string; credentials?: RequestCredentials }[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const method = init?.method ?? 'GET';
    calls.push({ method, url, credentials: init?.credentials });
    if (url.endsWith('/api/sessions/call-9/finish') && method === 'POST') {
      const finalSnap: SessionSnapshot = {
        session_id: 'call-9',
        status: 'finished',
        asr_mode: 'deepseek-diarized',
        last_seq: 18,
        speakers: { 'mic:spk_1': { speaker_id: 'mic:spk_1', name: 'Host', color: '#3b82f6' } },
        segments: [
          { seg_id: 'seg_last', track: 'mic', speaker_id: 'mic:spk_1', text: 'Final flushed sentence', t_start: 10, t_end: 12, is_final: true },
        ],
        states: {},
        cards: [],
        permissions: { edit_speakers: false, send_input: false, flag_anomaly: false },
        capabilities: { diagnostics: false },
      };
      return new Response(JSON.stringify(finalSnap), { status: 200 });
    }
    if (url.endsWith('/api/sessions/call-9/export?format=md')) {
      return new Response('# call-9\nFinal flushed sentence', { status: 200 });
    }
    return new Response(JSON.stringify({ detail: 'Not found' }), { status: 404 });
  }) as typeof fetch;

  const store = new SidearStore('call-9');
  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'call-9' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  const finalSnap = await client.finishSession();
  assert.equal(finalSnap.status, 'finished');
  assert.equal(store.sessionStatus, 'finished');
  assert.equal(store.lastSeq, 18);
  assert.equal(store.segments[0]?.text, 'Final flushed sentence');
  assert.deepEqual(store.capabilities, { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true });
  assert.equal(store.isViewer, false);
  // Host can still export a finished session, while live write mutations are blocked
  assert.equal(store.canExport, true);
  assert.equal(await client.fetchExportText('md'), '# call-9\nFinal flushed sentence');
  await assert.rejects(() => client.sendUserInput('late question'), /sending input is disabled/);
  await assert.rejects(() => client.updateSpeaker('mic:spk_1', { name: 'Late' }), /speaker editing is disabled/);
  assert.equal(calls[0]?.method, 'POST');
  assert.equal(calls[0]?.url, 'http://127.0.0.1:8765/api/sessions/call-9/finish');
  assert.equal(calls[0]?.credentials, 'same-origin');
});

test('POST /api/sessions/{id}/markers (202/409/410/429) and QualitySnapshot stalled/failure alert extraction', async (t) => {
  const origFetch = globalThis.fetch;
  t.after(() => { globalThis.fetch = origFetch; });

  const markerResponses: Array<{ status: number; body: unknown }> = [
    { status: 202, body: { marker_id: 'm1', reason: 'manual', seg_id: null, status: 'pending' } },
    { status: 202, body: { marker_id: 'm2', reason: 'manual', seg_id: 'sys_1', status: 'pending' } },
    { status: 409, body: { detail: 'No recent audio available' } },
    { status: 410, body: { detail: 'Requested window expired' } },
    { status: 429, body: { detail: 'Maximum 20 clips reached' } },
  ];
  let qualityMode: 'ok' | '404' = 'ok';
  const postedBodies: unknown[] = [];

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (url.endsWith('/api/sessions/call-q/markers') && init?.method === 'POST') {
      postedBodies.push(init.body ? JSON.parse(String(init.body)) : undefined);
      const next = markerResponses.shift()!;
      return new Response(JSON.stringify(next.body), { status: next.status });
    }
    if (url.endsWith('/api/sessions/call-q/quality')) {
      if (qualityMode === '404') return new Response(JSON.stringify({ detail: 'Not found' }), { status: 404 });
      const snap: QualitySnapshot = {
        diagnostics: true,
        tracks: {
          sys: { ...metrics, last_audio_age_sec: 0.2, last_final_age_sec: 34.5, finals: 10, speakers: 2, unresolved: 1, failures: 2, stalled: true },
          mic: { ...metrics, last_audio_age_sec: 0.1, last_final_age_sec: 1.2, finals: 8, speakers: 1, unresolved: 0, failures: 0, stalled: false },
        },
        markers: [
          { marker_id: 'm1', reason: 'manual', seg_id: null, status: 'saved' },
          { marker_id: 'm2', reason: 'manual', seg_id: 'sys_1', status: 'failed', error: 'disk full' },
        ],
      };
      return new Response(JSON.stringify(snap), { status: 200 });
    }
    return new Response(JSON.stringify({ detail: 'Unexpected' }), { status: 404 });
  }) as typeof fetch;

  const store = new SidearStore('call-q');
  store.applySnapshot(runningSnapshot({
    session_id: 'call-q',
    last_seq: 1,
    permissions: { edit_speakers: true, send_input: true, flag_anomaly: true },
    capabilities: { diagnostics: true },
  }));
  const client = new SidearClient({ apiBase: 'http://127.0.0.1:8765', sessionId: 'call-q' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  // General marker ({}) and segment marker ({ seg_id }) handle 202 pending
  const m1 = await client.flagSegmentAnomaly();
  assert.equal(m1.marker_id, 'm1');
  assert.equal(m1.status, 'pending');
  assert.equal(m1.seg_id, null);

  const m2 = await client.flagSegmentAnomaly('sys_1');
  assert.equal(m2.marker_id, 'm2');
  assert.equal(m2.seg_id, 'sys_1');
  assert.deepEqual(postedBodies.slice(0, 2), [{}, { seg_id: 'sys_1' }]);

  // 409 / 410 / 429 mapped to clear actionable errors preserving HTTP status
  await assert.rejects(
    () => client.flagSegmentAnomaly(),
    (err: unknown) => (err as ClientRequestError).status === 409 && /No recent audio available/.test((err as Error).message),
  );
  await assert.rejects(
    () => client.flagSegmentAnomaly('sys_1'),
    (err: unknown) => (err as ClientRequestError).status === 410 && /Audio expired/.test((err as Error).message),
  );
  await assert.rejects(
    () => client.flagSegmentAnomaly(),
    (err: unknown) => (err as ClientRequestError).status === 429 && /limit reached/.test((err as Error).message),
  );

  // QualitySnapshot polling + stalled/failures alert extraction + 404 propagation
  const quality = await client.fetchQuality();
  assert.ok(quality);
  store.setQuality(quality);
  assert.equal(store.quality?.tracks.sys?.pending_finals, 2);
  assert.equal(store.quality?.tracks.mic?.queued_audio_sec, 0.3);
  assert.equal(store.quality?.markers[0]?.status, 'saved');
  assert.equal(store.quality?.markers[1]?.status, 'failed');

  const alerts = extractQualityAlerts(store.quality);
  assert.deepEqual(
    alerts.map((a) => [a.id, a.kind, a.detail]),
    [
      ['quality-stalled-sys', 'error', 'Track sys stalled: speech detected >30s without captions'],
      ['quality-failures-sys', 'warning', 'Track sys recorded 2 ASR failures.'],
    ],
  );

  // Alert auto-clears once stalled recovers and failures reset
  assert.deepEqual(
    extractQualityAlerts({
      diagnostics: true,
      tracks: { sys: { ...metrics, failures: 0, stalled: false } },
      markers: [],
    }),
    [],
  );

  qualityMode = '404';
  await assert.rejects(
    () => client.fetchQuality(),
    (err: unknown) => (err as ClientRequestError).status === 404,
  );
});

test('Read-only mobile viewer (viewer_role=viewer) blocks mutations, /export, /quality, /markers, and handles 401/403', async (t) => {
  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
  });

  let fetchCalls = 0;
  let snapshotStatus = 200;
  const wsInstances: Array<{ onclose?: (e: CloseEvent) => void }> = [];

  globalThis.WebSocket = class MockWs {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onclose?: (e: CloseEvent) => void;
    constructor() {
      wsInstances.push(this);
      queueMicrotask(() => this.onopen?.());
    }
    close() { /* noop */ }
  } as unknown as typeof WebSocket;

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    fetchCalls += 1;
    assert.equal(init?.credentials, 'same-origin');
    const url = String(input);
    if (url.endsWith('/api/sessions/call-mob/snapshot')) {
      if (snapshotStatus !== 200) {
        return new Response(JSON.stringify({ detail: 'Access denied' }), { status: snapshotStatus });
      }
      const snap: SessionSnapshot = {
        session_id: 'call-mob',
        status: 'running',
        asr_mode: 'deepseek-diarized',
        last_seq: 3,
        speakers: { 'mic:spk_1': { speaker_id: 'mic:spk_1', name: 'Alice', color: '#3b82f6' } },
        segments: [{ seg_id: 's1', track: 'mic', speaker_id: 'mic:spk_1', text: 'Read-only caption', t_start: 0, t_end: 1, is_final: true }],
        states: {},
        cards: [],
        inputs: [],
        permissions: { edit_speakers: false, send_input: false, flag_anomaly: false },
        capabilities: { diagnostics: true },
        viewer_role: 'viewer',
      };
      return new Response(JSON.stringify(snap), { status: 200 });
    }
    throw new Error(`Viewer must never request ${url}`);
  }) as typeof fetch;

  const store = new SidearStore('call-mob');
  const client = new SidearClient({ apiBase: '', sessionId: 'call-mob' }, store);
  t.after(() => { client.stop(); store.dispose(); });

  client.start();
  await flushMicrotasks();

  assert.equal(fetchCalls, 1);
  assert.equal(store.isViewer, true);
  assert.deepEqual(store.capabilities, { editSpeakers: false, sendInput: false, flagAnomaly: false, readOnly: true });
  assert.equal(store.canExport, false);

  // All blocked viewer endpoints must reject with ZERO network requests
  await assert.rejects(() => client.updateSpeaker('mic:spk_1', { name: 'Bob' }), /Read-only viewer/);
  await assert.rejects(() => client.reassignSegmentSpeaker('s1', 'mic:spk_2'), /Read-only viewer/);
  await assert.rejects(() => client.sendUserInput('hello'), /Read-only viewer/);
  await assert.rejects(() => client.stopMedia(), /Read-only viewer/);
  await assert.rejects(() => client.flagSegmentAnomaly('s1'), /Read-only viewer/);
  await assert.rejects(() => client.fetchExportText('md'), /Read-only viewer/);
  await assert.rejects(() => client.fetchQuality(), /Read-only viewer/);
  await assert.rejects(() => client.listSessions(), /Read-only viewer/);
  await assert.rejects(() => client.createSession('x'), /Read-only viewer/);
  await assert.rejects(() => client.finishSession(), /Read-only viewer/);
  await assert.rejects(() => client.deleteSession(), /Read-only viewer/);
  await assert.rejects(() => client.createSessionInvite(), /Read-only viewer/);
  await assert.rejects(async () => client.exportUrl('md'), /Read-only viewer/);
  await assert.rejects(async () => client.mediaUrl('m1'), /Read-only viewer/);
  assert.equal(fetchCalls, 1);

  // WS close 4403 -> forbidden without retrying
  wsInstances[0]?.onclose?.({ code: 4403 } as CloseEvent);
  assert.equal(store.transport.kind, 'forbidden');

  // HTTP 401 -> auth_required without retrying
  snapshotStatus = 401;
  client.start();
  await flushMicrotasks();
  assert.equal(store.transport.kind, 'auth_required');
  assert.match(store.transport.detail, /Pairing required/);

  // HTTP 403 -> forbidden without retrying
  snapshotStatus = 403;
  client.start();
  await flushMicrotasks();
  assert.equal(store.transport.kind, 'forbidden');
  assert.match(store.transport.detail, /Access denied/);
});

function createMockBrowserNav(initialUrl: string) {
  const current = new URL(initialUrl, 'https://sidear.example');
  const historyLog: string[] = [];
  const loc: LocationLike = {
    get pathname() { return current.pathname; },
    get search() { return current.search; },
    get hash() { return current.hash; },
  };
  const hist: HistoryLike = {
    replaceState: (_data, _unused, url) => {
      const next = String(url ?? '');
      historyLog.push(next);
      const parsed = new URL(next, current.origin);
      current.pathname = parsed.pathname;
      current.search = parsed.search;
      current.hash = parsed.hash;
    },
  };
  return { current, loc, hist, historyLog };
}

test('persistBrowserSessionInUrl preserves non-sensitive params, strips sensitive params and hash, and survives simulated reload', () => {
  const nav = createMockBrowserNav(
    'https://sidear.example/live?api=/sidear&lang=zh&theme=dark&session=default&pair=p1&PAIR=p2&code=c1&Code=c2&token=t1&TOKEN=t2&auth=a1&Auth=a2&access_token=at1&ACCESS_TOKEN=at2#pair=hash_secret',
  );

  const nextUrl = persistBrowserSessionInUrl('  call-paired-42  ', nav.loc, nav.hist);
  assert.ok(nextUrl);
  assert.deepEqual(nav.historyLog, [nextUrl]);
  assert.equal(nextUrl.includes('#'), false);
  assert.equal(nav.current.pathname, '/live');
  assert.equal(nav.current.hash, '');

  const persistedParams = nav.current.searchParams;
  assert.equal(persistedParams.get('session'), 'call-paired-42');
  assert.equal(persistedParams.get('api'), '/sidear');
  assert.equal(persistedParams.get('lang'), 'zh');
  assert.equal(persistedParams.get('theme'), 'dark');
  for (const key of persistedParams.keys()) {
    assert.equal(
      ['pair', 'code', 'token', 'auth', 'access_token'].includes(key.toLowerCase()),
      false,
      `Unexpected sensitive param retained: ${key}`,
    );
  }
  for (const secret of ['p1', 'p2', 'c1', 'c2', 't1', 't2', 'a1', 'a2', 'at1', 'at2', 'hash_secret']) {
    assert.equal(nav.current.href.includes(secret), false, `Secret "${secret}" leaked into URL`);
  }

  // Simulated browser refresh reads location.search via resolveSinkConfig -> recovers exact session_id and apiBase
  const reloadedCfg = resolveSinkConfig(nav.loc.search);
  assert.deepEqual(reloadedCfg, { apiBase: '/sidear', sessionId: 'call-paired-42' });

  // Empty/blank sessionId and null location are no-ops without mutating history
  const prevLen = nav.historyLog.length;
  assert.equal(persistBrowserSessionInUrl('   ', nav.loc, nav.hist), null);
  assert.equal(persistBrowserSessionInUrl('call-1', null, nav.hist), null);
  assert.equal(nav.historyLog.length, prevLen);

  // Empty pathname defaults to '/', protocol-relative pathname is normalized
  const rootNav = createMockBrowserNav('https://sidear.example/');
  assert.equal(persistBrowserSessionInUrl('call-root', { pathname: '', search: '' }, rootNav.hist), '/?session=call-root');
  assert.equal(persistBrowserSessionInUrl('call-safe', { pathname: '//evil.example/x', search: '' }, rootNav.hist), '/evil.example/x?session=call-safe');

  // Opaque-origin SecurityError from replaceState returns null without throwing
  const throwingHist: HistoryLike = {
    replaceState: () => { throw new Error('SecurityError: opaque origin'); },
  };
  assert.equal(persistBrowserSessionInUrl('call-opaque', { pathname: '/', search: '' }, throwingHist), null);
});

test('Shared redeemBrowserPairCode persists ?session= for both #pair= link and manual pairing, avoids 403 on reload, and skips URL mutation on desktop', async (t) => {
  const origFetch = globalThis.fetch;
  const origWs = globalThis.WebSocket;
  t.after(() => {
    globalThis.fetch = origFetch;
    globalThis.WebSocket = origWs;
  });

  globalThis.WebSocket = class MockWs {
    onopen?: () => void;
    onmessage?: (e: MessageEvent<string>) => void;
    onclose?: (e: CloseEvent) => void;
    constructor() {
      queueMicrotask(() => this.onopen?.());
    }
    close() { /* noop */ }
  } as unknown as typeof WebSocket;

  const timeline: string[] = [];
  let authorizedSession: string | null = null;

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const method = init?.method ?? 'GET';
    timeline.push(`${method} ${url}`);

    if (url.endsWith('/api/pair') && method === 'POST') {
      const body = JSON.parse(String(init?.body ?? '{}')) as { code?: string };
      if (body.code === 'link_invite_abc') {
        authorizedSession = 'call-link-77';
        return new Response(
          JSON.stringify({ role: 'viewer', session_id: 'call-link-77', device_id: 'dev_link', token: 'secret_tok_link' }),
          { status: 200 },
        );
      }
      if (body.code === 'manual_invite_xyz') {
        authorizedSession = 'call-manual-88';
        return new Response(
          JSON.stringify({ role: 'viewer', session_id: 'call-manual-88', device_id: 'dev_manual', token: 'secret_tok_manual' }),
          { status: 200 },
        );
      }
      if (body.code === 'host_wide_code') {
        authorizedSession = 'call-existing';
        return new Response(
          JSON.stringify({ role: 'host', session_id: null, device_id: 'dev_host' }),
          { status: 200 },
        );
      }
      return new Response(JSON.stringify({ detail: 'Expired pairing code' }), { status: 401 });
    }

    const snapMatch = /\/api\/sessions\/([^/]+)\/snapshot$/.exec(url);
    if (snapMatch) {
      const sid = decodeURIComponent(snapMatch[1] ?? '');
      if (!authorizedSession) {
        return new Response(JSON.stringify({ detail: 'Pairing required' }), { status: 401 });
      }
      if (sid !== authorizedSession) {
        return new Response(JSON.stringify({ detail: 'Forbidden session' }), { status: 403 });
      }
      const snap: SessionSnapshot = {
        session_id: sid,
        status: 'running',
        asr_mode: 'deepseek-diarized',
        last_seq: 1,
        speakers: {},
        segments: [],
        states: {},
        cards: [],
        viewer_role: 'viewer',
      };
      return new Response(JSON.stringify(snap), { status: 200 });
    }

    return new Response(JSON.stringify({ detail: 'Unexpected endpoint' }), { status: 404 });
  }) as typeof fetch;

  // 1. Link-hash #pair= startup flow: strip #pair= before POST /api/pair, persist ?session= before snapshot fetch, reload stays 200
  const linkNav = createMockBrowserNav('https://sidear.example/?api=/sidear&lang=zh&token=stale_tok#pair=link_invite_abc');
  const wrappedLinkHist: HistoryLike = {
    replaceState: (data, unused, url) => {
      timeline.push(`replaceState ${String(url ?? '')}`);
      linkNav.hist.replaceState?.(data, unused, url);
    },
  };
  const linkCfg = resolveSinkConfig(linkNav.loc.search);
  assert.deepEqual(linkCfg, { apiBase: '/sidear', sessionId: 'default' });
  const linkStore = new SidearStore(linkCfg.sessionId);
  const linkClient = new SidearClient(linkCfg, linkStore);
  t.after(() => { linkClient.stop(); linkStore.dispose(); });

  const hashCode = extractHashPairCode(linkNav.loc, wrappedLinkHist);
  assert.equal(hashCode, 'link_invite_abc');
  assert.equal(linkNav.loc.hash, '');

  const linkRes = await redeemBrowserPairCode(linkClient, hashCode, { loc: linkNav.loc, hist: wrappedLinkHist });
  await flushMicrotasks();

  assert.equal(linkRes.applied, true);
  assert.equal(linkRes.paired.session_id, 'call-link-77');
  assert.ok(linkRes.persistedUrl);
  assert.equal(linkStore.sessionId, 'call-link-77');
  assert.equal(linkStore.transport.kind, 'ws');
  assert.equal(linkNav.current.hash, '');
  assert.equal(linkNav.current.searchParams.get('session'), 'call-link-77');
  assert.equal(linkNav.current.searchParams.get('api'), '/sidear');
  assert.equal(linkNav.current.searchParams.get('lang'), 'zh');
  assert.equal(linkNav.current.searchParams.get('token'), null);
  assert.equal(linkNav.current.href.includes('link_invite_abc'), false);
  assert.equal(linkNav.current.href.includes('secret_tok_link'), false);

  // Strict ordering: strip #pair= -> POST /api/pair -> replaceState(?session=call-link-77) -> GET /snapshot
  const idxStrip = timeline.findIndex((entry) => entry.startsWith('replaceState /?api=/sidear'));
  const idxPair = timeline.indexOf('POST /sidear/api/pair');
  const idxPersist = timeline.findIndex((entry) => entry.startsWith('replaceState /?api=%2Fsidear') && entry.includes('session=call-link-77'));
  const idxSnap = timeline.indexOf('GET /sidear/api/sessions/call-link-77/snapshot');
  assert.ok(idxStrip >= 0 && idxPair > idxStrip && idxPersist > idxPair && idxSnap > idxPersist, `Unexpected order: ${JSON.stringify(timeline)}`);

  // Simulate full browser reload after link pairing: recovers session=call-link-77 (NOT default -> 403)
  const linkReloadCfg = resolveSinkConfig(linkNav.loc.search);
  assert.deepEqual(linkReloadCfg, { apiBase: '/sidear', sessionId: 'call-link-77' });
  const linkReloadStore = new SidearStore(linkReloadCfg.sessionId);
  const linkReloadClient = new SidearClient(linkReloadCfg, linkReloadStore);
  t.after(() => { linkReloadClient.stop(); linkReloadStore.dispose(); });
  linkReloadClient.start();
  await flushMicrotasks();
  assert.equal(linkReloadStore.sessionId, 'call-link-77');
  assert.equal(linkReloadStore.transport.kind, 'ws');

  // 2. Manual pairing code submission uses the exact same shared helper & persists ?session= for reload
  authorizedSession = null;
  const manualNav = createMockBrowserNav('https://sidear.example/watch?theme=dark&CODE=old_code');
  const manualCfg = resolveSinkConfig(manualNav.loc.search);
  assert.deepEqual(manualCfg, { apiBase: '', sessionId: 'default' });
  const manualStore = new SidearStore(manualCfg.sessionId);
  const manualClient = new SidearClient(manualCfg, manualStore);
  t.after(() => { manualClient.stop(); manualStore.dispose(); });

  manualClient.start();
  await flushMicrotasks();
  assert.equal(manualStore.transport.kind, 'auth_required');

  const manualRes = await redeemBrowserPairCode(manualClient, 'manual_invite_xyz', { loc: manualNav.loc, hist: manualNav.hist });
  await flushMicrotasks();
  assert.equal(manualRes.applied, true);
  assert.equal(manualStore.sessionId, 'call-manual-88');
  assert.equal(manualStore.transport.kind, 'ws');
  assert.equal(manualNav.current.pathname, '/watch');
  assert.equal(manualNav.current.hash, '');
  assert.equal(manualNav.current.searchParams.get('session'), 'call-manual-88');
  assert.equal(manualNav.current.searchParams.get('theme'), 'dark');
  assert.equal(manualNav.current.searchParams.get('CODE'), null);
  assert.equal(manualNav.current.href.includes('manual_invite_xyz'), false);
  assert.equal(manualNav.current.href.includes('secret_tok_manual'), false);

  // Simulate full browser reload after manual pairing -> HTTP 200 on call-manual-88, never 403 on default
  const manualReloadCfg = resolveSinkConfig(manualNav.loc.search);
  assert.deepEqual(manualReloadCfg, { apiBase: '', sessionId: 'call-manual-88' });
  const manualReloadStore = new SidearStore(manualReloadCfg.sessionId);
  const manualReloadClient = new SidearClient(manualReloadCfg, manualReloadStore);
  t.after(() => { manualReloadClient.stop(); manualReloadStore.dispose(); });
  manualReloadClient.start();
  await flushMicrotasks();
  assert.equal(manualReloadStore.sessionId, 'call-manual-88');
  assert.equal(manualReloadStore.transport.kind, 'ws');

  // 3. Failed #pair= redemption leaves #pair= stripped and does NOT write ?session=
  const failNav = createMockBrowserNav('https://sidear.example/?api=/sidear#pair=expired_code_000');
  const failStore = new SidearStore('default');
  const failClient = new SidearClient(resolveSinkConfig(failNav.loc.search), failStore);
  t.after(() => { failClient.stop(); failStore.dispose(); });

  const failCode = extractHashPairCode(failNav.loc, failNav.hist);
  assert.equal(failCode, 'expired_code_000');
  assert.equal(failNav.loc.hash, '');
  await assert.rejects(
    () => redeemBrowserPairCode(failClient, failCode, { loc: failNav.loc, hist: failNav.hist }),
    /Expired pairing code/,
  );
  assert.deepEqual(failNav.historyLog, ['/?api=/sidear']);
  assert.equal(failNav.current.hash, '');
  assert.equal(failNav.current.searchParams.get('session'), null);
  assert.equal(failNav.current.href.includes('expired_code_000'), false);

  // 4. Unmounted guard skips URL mutation and client reconfigure
  const unmountedNav = createMockBrowserNav('https://sidear.example/');
  const unmountedStore = new SidearStore('default');
  const unmountedClient = new SidearClient({ apiBase: '', sessionId: 'default' }, unmountedStore);
  t.after(() => { unmountedClient.stop(); unmountedStore.dispose(); });
  const unmountedRes = await redeemBrowserPairCode(unmountedClient, 'manual_invite_xyz', {
    loc: unmountedNav.loc,
    hist: unmountedNav.hist,
    isMounted: () => false,
  });
  assert.equal(unmountedRes.applied, false);
  assert.equal(unmountedRes.persistedUrl, null);
  assert.equal(unmountedNav.historyLog.length, 0);
  assert.equal(unmountedClient.getConfig().sessionId, 'default');

  // 5. Host-wide pairing without session_id reconnects current session without touching URL
  const hostNav = createMockBrowserNav('https://sidear.example/?session=call-existing');
  const hostStore = new SidearStore('call-existing');
  const hostClient = new SidearClient({ apiBase: '', sessionId: 'call-existing' }, hostStore);
  t.after(() => { hostClient.stop(); hostStore.dispose(); });
  const hostRes = await redeemBrowserPairCode(hostClient, 'host_wide_code', { loc: hostNav.loc, hist: hostNav.hist });
  await flushMicrotasks();
  assert.equal(hostRes.applied, true);
  assert.equal(hostRes.persistedUrl, null);
  assert.equal(hostNav.historyLog.length, 0);
  assert.equal(hostStore.transport.kind, 'ws');

  // 6. Desktop host mode never mutates browser URL even if applyBrowserPairResult is invoked
  const desktopNav = createMockBrowserNav('https://sidear.example/');
  const desktopBridge = createHostBridge({
    core: {
      invoke: async <T = unknown>(cmd: string): Promise<T> => {
        if (cmd === 'subscribe_session_events' || cmd === 'unsubscribe_session_events') return undefined as T;
        throw new Error(`Unexpected desktop cmd: ${cmd}`);
      },
    },
    event: {
      listen: async () => () => undefined,
    },
  });
  const desktopStore = new SidearStore('default');
  const desktopClient = new SidearClient({ apiBase: 'https://sidear.example', sessionId: 'default' }, desktopStore, desktopBridge);
  t.after(() => { desktopClient.stop(); desktopStore.dispose(); });
  assert.equal(desktopClient.isDesktopHost, true);
  const desktopUrl = applyBrowserPairResult(
    desktopClient,
    { role: 'desktop', session_id: 'call-desk-1', device_id: 'desk-1' },
    { loc: desktopNav.loc, hist: desktopNav.hist },
  );
  assert.equal(desktopUrl, null);
  assert.equal(desktopNav.historyLog.length, 0);
});

const metrics = {
  last_audio_age_sec: 0.1, last_delta_age_sec: 0.2, last_final_age_sec: 47, finals: 11,
  speakers: 2, unresolved: 1, short_finals: 4, short_unresolved: 1, stalls: 0,
  failures: 0, stalled: false, possible_echoes: 1, queued_audio_sec: 0.3, pending_finals: 2,
};

test('progress distinguishes a growing draft from a stall, report separates guesses and gaps', () => {
  assert.match(describeTrack(metrics, false), /draft 0s · final 47s · 0.3s queued · 2 pending/);
  assert.ok(!/pending|queued/.test(describeTrack({ ...metrics, queued_audio_sec: null, pending_finals: null }, false)));
  assert.match(describeTrack(metrics, true), /1 unresolved \(1\/4 short\).*1 possible echoes.*0 gaps/);
  assert.deepEqual(extractQualityAlerts({ diagnostics: false, tracks: { sys: metrics }, markers: [] }), []);
  const store = new SidearStore('demo');
  store.applySnapshot(runningSnapshot());
  store.setQuality({ diagnostics: false, tracks: { sys: metrics }, markers: [] });
  store.applySnapshot(runningSnapshot({ status: 'finished' }));
  assert.equal(store.quality, null);
  store.dispose();
  assert.equal(isUnassigned('mic:spk_unknown'), true);
  assert.equal(isUnassigned('sys:spk_overlap'), true);
  assert.equal(isUnassigned('sys:spk_2'), false);
});

test('preflight accepts new ASR modes and warns on missing devices and disabled AEC', () => {
  const config = { ...DEFAULT_DESKTOP_CONFIG, mic: true, sys: true, aec: true };
  const devices: AudioDevice[] = [
    { kind: 'loopback', id: 'a', name: 'Out', is_default: true },
    { kind: 'mic', id: 'b', name: 'In', is_default: true },
  ];
  assert.deepEqual(captureWarnings(config, devices, 'example-asr'), []);
  assert.deepEqual(captureWarnings({ ...config, aec: false, mic_device: 'gone' }, devices, 'none'), [
    'No running ASR detected.', 'Check microphone.', 'Echo cancellation is off.',
  ]);
});
