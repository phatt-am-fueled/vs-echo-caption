// tinyasr streaming ASR worker — single-threaded WebAssembly build.
// Message protocol (main -> worker):
//   { type: 'init', wasm, vad, model }   -> { type: 'ready', ms, langs }
//   { type: 'start', lang }              -> { type: 'started', lang }
//   { type: 'audio', x: Float32Array }   -> { type: 'events', ev: [...] }   (x: 16 kHz mono float, [-1, 1])
//   { type: 'stop' }                     -> { type: 'events', ev, final? } ... { type: 'stopped' }
// Worker -> main errors: { type: 'error', text }
//
// The glue below (buffer helpers, event handling, create/stop) mirrors the tinyasr web demo:
// https://github.com/dkaraush/tinyasr (Apache-2.0). All recognition logic lives in the tinyasr wasm module.
'use strict';

let ex = null;      // wasm exports
let MEM = null;     // WebAssembly.Memory
let M = 0;          // tinyasr_models*
let S = 0;          // tinyasr_session*
let vadBytes = null;

const BEAM = 4;     // full-context pass beam width (0 = library default 4, 1 = greedy fastest)
const LANG = 'ja';  // Japanese (kanji + kana). The model also has ja-Hira / ja-Kana variants.

const mem = () => new Uint8Array(MEM.buffer);
function str(p) {
  if (!p) return '';
  const m = mem();
  let e = p;
  while (m[e]) e++;
  return new TextDecoder().decode(m.slice(p, e));
}
function put(b) {
  const p = ex.tinyasr_alloc(b.length);
  mem().set(b, p);
  return [p, b.length];
}
function free([p, n]) { ex.tinyasr_dealloc(p, n); }
function cstr(s) {
  const bytes = new TextEncoder().encode(s + '\0');
  const p = ex.tinyasr_alloc(bytes.length);
  mem().set(bytes, p);
  return [p, bytes.length];
}
function withPcm(a, f) {
  const p = ex.tinyasr_alloc(a.length * 4);
  new Float32Array(MEM.buffer, p, a.length).set(a);
  try { return f(p); } finally { ex.tinyasr_dealloc(p, a.length * 4); }
}
function eventsOf(ptr) {
  const s = str(ptr);
  if (!s) return [];
  try { return JSON.parse(s); } catch (e) { return []; }
}

function newSession(lang) {
  const l = cstr(lang);
  const err = ex.tinyasr_alloc(512);
  mem()[err] = 0;
  const p = ex.tinyasr_session_new(M, l[0], ex.tinyasr_clock(), BEAM, 0, err, 512);
  const e = str(err);
  free(l);
  ex.tinyasr_dealloc(err, 512);
  if (!p) throw new Error(e || 'could not start recognition');
  return p;
}

function stopSession(post) {
  if (!S) return;
  const ev = eventsOf(ex.tinyasr_session_finish(S));
  ex.tinyasr_session_free(S);
  S = 0;
  if (post) postMessage({ type: 'events', ev, final: true });
}

onmessage = (ev) => {
  const m = ev.data;
  try {
    if (m.type === 'init') {
      ex = new WebAssembly.Instance(new WebAssembly.Module(m.wasm), { env: { now: () => performance.now() / 1000 } }).exports;
      MEM = ex.memory;
      vadBytes = new Uint8Array(m.vad);
      const t = performance.now();
      const a = put(new Uint8Array(m.model));
      const v = put(vadBytes);
      const err = ex.tinyasr_alloc(256);
      mem()[err] = 0;
      const p = ex.tinyasr_load(a[0], a[1], v[0], v[1], err, 256);
      const e = str(err);
      free(a); free(v);
      ex.tinyasr_dealloc(err, 256);
      if (!p) throw new Error(e || 'could not load the model');
      M = p;
      const n = ex.tinyasr_lang_count(M);
      const langs = [];
      for (let i = 0; i < n; i++) langs.push(str(ex.tinyasr_lang(M, i)));
      postMessage({ type: 'ready', ms: performance.now() - t, langs });
    } else if (m.type === 'start') {
      if (S) { ex.tinyasr_session_free(S); S = 0; }
      if (!M) throw new Error('model not loaded');
      S = newSession(m.lang || LANG);
      postMessage({ type: 'started', lang: str(ex.tinyasr_session_lang(S)) });
    } else if (m.type === 'audio') {
      if (!S || !m.x || !m.x.length) return;
      const evs = eventsOf(withPcm(m.x, (p) => ex.tinyasr_session_push(S, p, m.x.length)));
      if (evs.length) postMessage({ type: 'events', ev: evs });
    } else if (m.type === 'stop') {
      stopSession(true);
      postMessage({ type: 'stopped' });
    }
  } catch (err) {
    postMessage({ type: 'error', text: String((err && err.stack) || err) });
  }
};
