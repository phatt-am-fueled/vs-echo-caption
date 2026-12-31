// Dev harness: run the same tinyasr WebAssembly build in Node against a 16 kHz mono float32 file.
// Usage: node scripts/test-asr.mjs <audio.f32> [model.tzf] [wasm]
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
const root = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const f32 = process.argv[2];
const modelPath = process.argv[3] || path.join(root, 'public/models/ja.tzf');
const wasmPath = process.argv[4] || path.join(root, 'public/vendor/tinyasr-relaxed.wasm');
const ex = new WebAssembly.Instance(new WebAssembly.Module(fs.readFileSync(wasmPath)), { env: { now: () => performance.now() / 1000 } }).exports;
const MEM = ex.memory;
const mem = () => new Uint8Array(MEM.buffer);
const str = p => { if (!p) return ''; const m = mem(); let e = p; while (m[e]) e++; return new TextDecoder().decode(m.slice(p, e)); };
const put = b => { const p = ex.tinyasr_alloc(b.length); mem().set(b, p); return [p, b.length]; };
const free = ([p, n]) => ex.tinyasr_dealloc(p, n);
const model = fs.readFileSync(modelPath), vad = fs.readFileSync(path.join(root, 'public/models/silero_vad.onnx'));
const a = put(new Uint8Array(model)), v = put(new Uint8Array(vad)), err = ex.tinyasr_alloc(512);
const t0 = performance.now();
const M = ex.tinyasr_load(a[0], a[1], v[0], v[1], err, 512);
console.log('load:', (performance.now() - t0).toFixed(0) + 'ms', 'err:', str(err));
free(a); free(v);
if (!M) process.exit(1);
const n = ex.tinyasr_lang_count(M); const langs = []; for (let i = 0; i < n; i++) langs.push(str(ex.tinyasr_lang(M, i)));
console.log('langs:', langs.join(','), 'chunk_ms:', ex.tinyasr_chunk_ms(M));
const l = put(new TextEncoder().encode('ja\0'));
const BEAM = Number(process.env.BEAM ?? 4);
const S = ex.tinyasr_session_new(M, l[0], ex.tinyasr_clock(), BEAM, 0, err, 512);
free(l);
console.log('session:', S ? 'ok' : 'NULL ' + str(err));
const raw = fs.readFileSync(f32);
const pcm = new Float32Array(raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength));
const T = performance.now();
const CH = 640, out = [];
for (let off = 0; off < pcm.length; off += CH) {
  const chunk = pcm.subarray(off, Math.min(off + CH, pcm.length));
  const p = ex.tinyasr_alloc(chunk.length * 4);
  new Float32Array(MEM.buffer, p, chunk.length).set(chunk);
  const r = str(ex.tinyasr_session_push(S, p, chunk.length));
  ex.tinyasr_dealloc(p, chunk.length * 4);
  const ev = JSON.parse(r);
  for (const e of ev) {
    if (e.type === 'partial') out.push('PARTIAL open=' + JSON.stringify(e.open) + ' tail=' + JSON.stringify(e.tail));
    else out.push(e.type.toUpperCase() + ' ' + JSON.stringify(e.words || e));
  }
}
const p = str(ex.tinyasr_session_finish(S));
for (const e of JSON.parse(p)) out.push('FINISH ' + e.type.toUpperCase() + ' ' + JSON.stringify(e.words || e));
// print only last few partials
const partials = out.filter(x => x.startsWith('PARTIAL')); const rest = out.filter(x => !x.startsWith('PARTIAL'));
console.log('partials:', partials.length); if (partials.length) console.log(partials[partials.length - 1]);
console.log(rest.join('\n'));
console.log('audio sec:', (pcm.length / 16000).toFixed(2), 'elapsed ms:', (performance.now() - T).toFixed(0));
ex.tinyasr_session_free(S); ex.tinyasr_free(M);
