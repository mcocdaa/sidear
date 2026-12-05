import test from 'node:test';
import assert from 'node:assert/strict';
import { SidearClient, resolveSinkConfig } from './client.ts';
import {
  SPEAKER_PALETTE,
  SidearStore,
  sanitizeColor,
  type SessionSnapshot,
  type SidearEvent,
} from './store.ts';

function ev(seq: number, type: string, payload: Record<string, unknown>, ts = Date.now() / 1000): SidearEvent {
  return { seq, ts, session_id: 'demo', type, source: 'test', payload };
}

function flushMicrotasks(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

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
  assert.deepEqual(store.states, { summary: { topic: 'Launch' } });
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

test('card ttl_sec <= 0 expires immediately, positive TTL expires on schedule, duplicate card_id upserts', async (t) => {
  const store = new SidearStore('demo');
  t.after(() => store.dispose());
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
  await new Promise((resolve) => setTimeout(resolve, 110));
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
  store.applySnapshot({ session_id: 'demo', last_seq: 10, speakers: {}, segments: [], states: {}, cards: [] });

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
