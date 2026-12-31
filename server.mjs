#!/usr/bin/env node
// VS Echo Caption — local server (zero npm dependencies).
// Serves public/ and proxies source->target translation (the free Google Translate web endpoint has no CORS headers,
// so the browser cannot call it directly).
//
//   node server.mjs [--open]        (PORT=8787 HOST=127.0.0.1 by default)
import http from 'node:http';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFile } from 'node:child_process';

const ROOT = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC_DIR = path.join(ROOT, 'public');
const PORT = Number(process.env.PORT) || 8787;
const HOST = process.env.HOST || '127.0.0.1';
const URL_HOME = `http://localhost:${PORT}`;

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.wasm': 'application/wasm',
  '.onnx': 'application/octet-stream',
  '.tzf': 'application/octet-stream',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.txt': 'text/plain; charset=utf-8',
};

// The page only loads its own assets + the two embedded players; fetched speech/translation text never becomes HTML.
const CSP = [
  "default-src 'self'",
  "script-src 'self' blob: 'wasm-unsafe-eval'",
  "style-src 'self' 'unsafe-inline'",
  "img-src 'self' data: blob:",
  "media-src 'self' blob:",
  "worker-src 'self' blob:",
  "connect-src 'self'",
  "frame-src https://www.youtube.com https://www.youtube-nocookie.com https://player.twitch.tv",
  "base-uri 'none'",
  "form-action 'none'",
].join('; ');

const BASE_HEADERS = {
  'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'strict-origin-when-cross-origin',
  'Content-Security-Policy': CSP,
};

function send(res, status, body, headers = {}) {
  const buf = Buffer.from(body);
  res.writeHead(status, { ...BASE_HEADERS, 'Content-Type': 'text/plain; charset=utf-8', 'Content-Length': buf.length, ...headers });
  res.end(buf);
}

function json(res, status, obj) {
  const buf = Buffer.from(JSON.stringify(obj));
  res.writeHead(status, { ...BASE_HEADERS, 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': buf.length, 'Cache-Control': 'no-store' });
  res.end(buf);
}

// ---------- static files ----------
async function serveStatic(req, res, pathname) {
  if (req.method !== 'GET' && req.method !== 'HEAD') return send(res, 405, 'Method Not Allowed');
  let rel;
  try { rel = decodeURIComponent(pathname); } catch { return send(res, 400, 'Bad Request'); }
  if (rel === '/') rel = '/index.html';
  const file = path.normalize(path.join(PUBLIC_DIR, rel));
  if (file !== PUBLIC_DIR && !file.startsWith(PUBLIC_DIR + path.sep)) return send(res, 403, 'Forbidden');
  let st;
  try { st = await fsp.stat(file); } catch { return send(res, 404, 'Not Found'); }
  if (!st.isFile()) return send(res, 404, 'Not Found');
  const ext = path.extname(file).toLowerCase();
  const isAsset = rel.startsWith('/models/') || rel.startsWith('/vendor/');
  const headers = {
    ...BASE_HEADERS,
    'Content-Type': MIME[ext] || 'application/octet-stream',
    'Content-Length': st.size,
    'Cache-Control': isAsset ? 'public, max-age=86400' : 'no-cache',
    'Accept-Ranges': 'bytes',
  };
  const range = req.headers.range;
  if (range) {
    const m = /^bytes=(\d*)-(\d*)$/.exec(range);
    if (m) {
      let start = m[1] === '' ? null : Number(m[1]);
      let end = m[2] === '' ? null : Number(m[2]);
      if (start === null && end !== null) { start = Math.max(0, st.size - end); end = st.size - 1; }
      if (start === null) start = 0;
      if (end === null || end >= st.size) end = st.size - 1;
      if (Number.isFinite(start) && Number.isFinite(end) && start <= end && start < st.size) {
        res.writeHead(206, { ...headers, 'Content-Range': `bytes ${start}-${end}/${st.size}`, 'Content-Length': end - start + 1 });
        if (req.method === 'HEAD') return res.end();
        fs.createReadStream(file, { start, end }).on('error', () => res.destroy()).pipe(res);
        return;
      }
      res.writeHead(416, { ...BASE_HEADERS, 'Content-Range': `bytes */${st.size}` });
      return res.end();
    }
  }
  res.writeHead(200, headers);
  if (req.method === 'HEAD') return res.end();
  fs.createReadStream(file).on('error', () => res.destroy()).pipe(res);
}

// ---------- ja -> th translation ----------
// Uses the free Google Translate web endpoint (client=gtx). It is unofficial and can be rate-limited; sentences
// are short and the browser throttles live partial requests (~1/s). Results are cached by source text.
const cache = new Map();
const CACHE_MAX = 800;

async function handleTranslate(req, res) {
  if (req.method !== 'POST') return json(res, 405, { error: 'POST only' });
  let body = '';
  try {
    for await (const chunk of req) {
      body += chunk;
      if (body.length > 64 * 1024) return json(res, 413, { error: 'body too large' });
    }
    const data = JSON.parse(body);
    const text = typeof data.text === 'string' ? data.text.trim() : '';
    if (!text) return json(res, 400, { error: 'text is required' });
    if (text.length > 3000) return json(res, 413, { error: 'text too long' });
    // Target language: Thai default, or any Google Translate target code (en, ja, zh-CN, ko, es, ...).
    const rawTo = data.to === undefined || data.to === null || data.to === '' ? 'th' : String(data.to).trim().toLowerCase();
    const to = (rawTo === 'thai') ? 'th' : (rawTo === 'eng' || rawTo === 'english') ? 'en' : rawTo;
    if (!/^[a-z]{2,3}(?:-[a-z0-9]{2,8})?$/.test(to)) return json(res, 400, { error: 'invalid target language' });
    const rawFrom = data.from === undefined || data.from === null || data.from === '' ? 'ja' : String(data.from).trim().toLowerCase();
    if (!/^(auto|[a-z]{2,3}(?:-[a-z0-9]+)?)$/.test(rawFrom)) return json(res, 400, { error: 'invalid source language' });
    const from = rawFrom;
    if (from !== 'auto' && from === to) return json(res, 200, { text, from, to, same: true });
    const key = from + '\u0001' + to + '\u0001' + text;
    if (cache.has(key)) {
      const hit = cache.get(key);
      cache.delete(key); cache.set(key, hit); // LRU-ish refresh
      return json(res, 200, { text: hit, from, to, cached: true });
    }
    const ac = new AbortController();
    res.on('close', () => { if (!res.writableEnded) ac.abort(); });
    const upstream = 'https://translate.googleapis.com/translate_a/single?client=gtx&sl=' + encodeURIComponent(from) + '&tl=' + to + '&dt=t&q=' + encodeURIComponent(text);
    const r = await fetch(upstream, {
      signal: AbortSignal.any([ac.signal, AbortSignal.timeout(9000)]),
      headers: {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36',
        'Accept': 'application/json,text/plain,*/*',
      },
    });
    if (!r.ok) throw new Error('translate upstream HTTP ' + r.status);
    const parsed = await r.json();
    const out = Array.isArray(parsed) && Array.isArray(parsed[0])
      ? parsed[0].map((seg) => (Array.isArray(seg) && typeof seg[0] === 'string' ? seg[0] : '')).join('').trim()
      : '';
    if (!out) throw new Error('empty translation');
    cache.set(key, out);
    if (cache.size > CACHE_MAX) cache.delete(cache.keys().next().value);
    return json(res, 200, { text: out, to });
  } catch (err) {
    if (err && err.name === 'AbortError') return; // client went away
    const message = err && err.message ? err.message : String(err);
    if (message.startsWith('translate upstream') || message === 'empty translation' || err.name === 'TimeoutError') {
      return json(res, 502, { error: message });
    }
    if (err instanceof SyntaxError) return json(res, 400, { error: 'bad json' });
    return json(res, 500, { error: message });
  }
}

const server = http.createServer(async (req, res) => {
  try {
    const u = new URL(req.url, 'http://localhost');
    if (u.pathname === '/api/translate') return await handleTranslate(req, res);
    if (u.pathname === '/api/vod/upload' || u.pathname === '/api/vod/transcribe') {
      return json(res, 501, { error: 'VOD (rolling pre-translation) requires the Rust backend + ffmpeg — run with Docker or npm start' });
    }
    if (u.pathname.startsWith('/api/models')) {
      return json(res, 501, { error: 'Model management requires the Rust backend — run with Docker or npm start' });
    }
    if (u.pathname === '/api/health') return json(res, 200, { ok: true, port: PORT, backend: 'wasm' });
    if (u.pathname === '/api/config') {
      const langs = [];
      if (fs.existsSync(path.join(PUBLIC_DIR, 'models/ja.tzf'))) langs.push('ja');
      if (fs.existsSync(path.join(PUBLIC_DIR, 'models/en-es-it-pt.tzf'))) langs.push('en', 'es', 'it', 'pt');
      return json(res, 200, { backend: 'wasm', asr: 'tinyasr-wasm', lang: 'ja', langs, auto: false });
    }
    return await serveStatic(req, res, u.pathname);
  } catch (err) {
    console.error('request error:', err);
    if (!res.headersSent) send(res, 500, 'Internal Server Error');
    else res.destroy();
  }
});

const required = ['public/models/ja.tzf', 'public/models/en-es-it-pt.tzf', 'public/models/silero_vad.onnx', 'public/vendor/tinyasr.wasm', 'public/vendor/tinyasr-relaxed.wasm'];
const missing = required.filter((f) => !fs.existsSync(path.join(ROOT, f)));

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    console.error(`Port ${PORT} is already in use — stop the existing server or run with another PORT, e.g. PORT=8788 npm start`);
  } else console.error(err);
  process.exit(1);
});

server.listen(PORT, HOST, () => {
  console.log('');
  console.log('  VS Echo Caption — live captions for YouTube / Twitch');
  console.log(`  ▶ Open: ${URL_HOME}`);
  console.log('  Requires Chrome or Edge (tab audio sharing) · Press Ctrl+C to stop the server');
  if (missing.length) console.log('  ⚠ Missing files: ' + missing.join(', ') + ' — run ./scripts/setup-assets.sh');
  console.log('');
  if (process.argv.includes('--open')) {
    const cmd = process.platform === 'darwin' ? 'open' : process.platform === 'win32' ? 'cmd' : 'xdg-open';
    const args = process.platform === 'win32' ? ['/c', 'start', '', URL_HOME] : [URL_HOME];
    execFile(cmd, args, () => {});
  }
});
