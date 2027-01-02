'use strict';
/* VS Echo Caption — browser app.
 * Tab audio -> AudioWorklet (16 kHz mono) -> ASR transport (native Rust server over WebSocket, or legacy WASM worker)
 * -> source-language partial/commit events -> live captions -> /api/translate (from -> th | en) -> overlay + subtitle board.
 * Every dynamic string is rendered with textContent (never innerHTML). */
(() => {
  const $ = (id) => document.getElementById(id);

  // ---------- settings ----------
  const DEFAULT_SETTINGS = { translate: true, showJa: true, size: 30, from: 'ja', to: 'th', bgAlpha: 72 };
  let settings = Object.assign({}, DEFAULT_SETTINGS);
  try { Object.assign(settings, JSON.parse(localStorage.getItem('tas.settings') || '{}')); } catch (e) {}
  const TARGET_RE = /^[a-z]{2,3}(?:-[A-Za-z0-9]{2,8})?$/;
  if (typeof settings.to !== 'string' || !TARGET_RE.test(settings.to)) settings.to = 'th';
  const CONTENT_META = {
    none: { label: 'Not specified', mode: '—', cls: '' },
    'youtube-video': { label: 'YouTube Video', mode: 'High accuracy · beam 6 · live preview + final translation', cls: 'hq' },
    'youtube-stream': { label: 'YouTube Live Stream', mode: 'Live realtime · preview + sentence translation', cls: 'live' },
    'twitch-video': { label: 'Twitch VOD', mode: 'High accuracy · beam 6 · live preview + final translation', cls: 'hq' },
    'twitch-stream': { label: 'Twitch Live Stream', mode: 'Live realtime · preview + sentence translation', cls: 'live' },
    'local-file': { label: 'Local File', mode: 'High accuracy · 3-min rolling look-ahead', cls: 'hq' }
  };
  if (settings.from !== 'auto' && (typeof settings.from !== 'string' || !/^[a-z]{2,3}(?:-[A-Za-z0-9]+)?$/.test(settings.from))) settings.from = 'ja';
  const LANG_LABELS = {
    auto: 'Auto-detect', ja: 'Japanese', en: 'English', es: 'Spanish', it: 'Italian', pt: 'Portuguese',
    ko: 'Korean', zh: 'Chinese', 'zh-CN': 'Chinese (Simplified)', 'zh-TW': 'Chinese (Traditional)', fr: 'French',
    de: 'German', vi: 'Vietnamese', id: 'Indonesian', ru: 'Russian', ar: 'Arabic', hi: 'Hindi',
    am: 'Amharic', be: 'Belarusian', bg: 'Bulgarian', sr: 'Serbian', hr: 'Croatian', bs: 'Bosnian',
    sl: 'Slovenian', mk: 'Macedonian', bn: 'Bengali', el: 'Greek', fa: 'Persian', km: 'Khmer',
    uk: 'Ukrainian', gu: 'Gujarati', pa: 'Punjabi', si: 'Sinhala', or: 'Odia', as: 'Assamese', he: 'Hebrew',
    mr: 'Marathi', ur: 'Urdu', hu: 'Hungarian', fi: 'Finnish', et: 'Estonian', ms: 'Malay',
    ka: 'Georgian', hy: 'Armenian', kk: 'Kazakh', ky: 'Kyrgyz', ku: 'Kurdish', lt: 'Lithuanian',
    lv: 'Latvian', mn: 'Mongolian', my: 'Burmese', nl: 'Dutch', sv: 'Swedish', no: 'Norwegian',
    da: 'Danish', is: 'Icelandic', af: 'Afrikaans', pl: 'Polish', cs: 'Czech', sk: 'Slovak',
    ro: 'Romanian', sq: 'Albanian', ta: 'Tamil', te: 'Telugu', kn: 'Kannada', ml: 'Malayalam',
    tg: 'Tajik', th: 'Thai', lo: 'Lao', tk: 'Turkmen', tr: 'Turkish', az: 'Azerbaijani',
    tt: 'Tatar', ba: 'Bashkir', uz: 'Uzbek', yue: 'Cantonese'
  };
  const WASM_MODEL_FILES = { ja: '/models/ja.tzf', en: '/models/en-es-it-pt.tzf', es: '/models/en-es-it-pt.tzf', it: '/models/en-es-it-pt.tzf', pt: '/models/en-es-it-pt.tzf' };
  if (typeof settings.bgAlpha !== 'number' || !isFinite(settings.bgAlpha)) settings.bgAlpha = 72;
  settings.bgAlpha = Math.max(0, Math.min(95, Math.round(settings.bgAlpha)));
  function saveSettings() { try { localStorage.setItem('tas.settings', JSON.stringify(settings)); } catch (e) {} }

  // ---------- elements ----------
  const stage = $('stage'), frame = $('frame'), placeholder = $('placeholder'), localVideo = $('localVideo');
  const subs = $('subs'), subsStack = $('subsStack');
  const capBtn = $('capBtn'), capText = $('capText'), hint = $('hint'), msg = $('msg');
  const asrPill = $('asrPill'), asrText = $('asrText');
  const trList = $('trList'), trCount = $('trCount'), transcriptCard = $('transcriptCard');
  const urlInput = $('url'), urlError = $('urlError'), siteLink = $('siteLink'), clearUrlBtn = $('clearUrlBtn');
  const optTranslate = $('optTranslate'), optShowJa = $('optShowJa'), optSize = $('optSize'), sizeVal = $('sizeVal'), optFrom = $('optFrom'), optTo = $('optTo');
  const optBg = $('optBg'), bgVal = $('bgVal');
  const detectedLang = $('detectedLang'), vodFileIn = $('vodFileIn'), vodStatus = $('vodStatus');
  const contentTypeBadge = $('contentTypeBadge'), workModeBadge = $('workModeBadge');
  const sourceMeta = document.querySelector('.source-meta');
  const modelMissing = $('modelMissing'), modelDownloadBtn = $('modelDownloadBtn');
  const modelsBtn = $('modelsBtn'), modelsModal = $('modelsModal'), modelsClose = $('modelsClose');
  const modelsList = $('modelsList'), modelsMsg = $('modelsMsg'), modelFileIn = $('modelFileIn');
  const meterFill = $('meterFill'), meterDb = $('meterDb'), meterState = $('meterState');
  const perfStat = $('perfStat');
  const infoBtn = $('infoBtn'), infoPop = $('infoPop'), historyBtn = $('historyBtn');

  // ---------- tuning ----------
  const FINAL_TTL = 10000;       // finalized sentence stays in memory this long (ms)
  const SILENCE_HIDE_MS = 900;   // live overlay hides this long after the last heard audio (no speech -> gone)
  const FINAL_STALE_MS = 1500;   // a finalized sentence never lingers longer than this in the live overlay
  const VOD_CHUNK = 60;          // seconds of audio per pre-translation chunk
  const VOD_LOOKAHEAD = 180;     // pre-translate this many seconds ahead of the playhead
  const VOD_MIN_AHEAD = 36;      // when < 20% of the 3-min lookahead remains, extend the horizon
  const VOD_CAPTION_MAX_CHARS = 44; // visible chars kept on the single-line VOD overlay (Thai expands ~2x vs Japanese)
  const VOD_READ_CPS = 17;       // comfortable Thai reading speed (visible chars per second)
  const VOD_HOLD_MAX_EXTRA = 2.0; // seconds a translated caption may linger after speech so it stays readable
  const VOD_HOLD_MAX_SECS = 6.5;  // upper bound for any caption's display time (matches the server caption cap)
  const MAX_FINALS = 3;          // finalized sentences visible in the overlay at once
  const PARTIAL_MIN_GAP = 500;   // min ms between live (partial) translation updates (measured from completion)
  const MAX_PARTIAL_TRANSLATE = 160; // translate at most this many trailing chars of a long, still-open sentence

  // ---------- state ----------
  let backend = 'wasm';          // 'rust' = native server over WebSocket, 'wasm' = in-browser tinyasr worker
  let worker = null, ws = null, workerReady = false, listening = false, starting = false;
  let capture = null;            // { stream, ctx, source, node, silent, track }
  let fileFeed = null;           // { timer }
  let liveSeq = 0, live = null, partialTimer = 0, partialAbort = null, lastPartialAt = 0;
  let finalSeq = 0, finals = [], history = [], expireTimer = 0, translateErrors = 0;
  let currentSource = null;
  let pipWin = null;             // Document Picture-in-Picture window (floating subtitles)
  let autoScroll = true;
  let copyResetTimer = 0;
  let partialFailCount = 0, partialBackoffUntil = 0;   // backoff for live translation after failures
  let wsAttempt = 0, wsReconnectTimer = 0, connMsgShown = false;
  let subOnly = false, narrowVideo = false;
  let drawerOpen = false, infoOpen = false;
  let fauxFsEl = null;             // CSS fullscreen fallback when the Fullscreen API is blocked (e.g. Brave)
  let appFsActive = false;         // true while the app (stage / transcript) itself is in fullscreen
  let contentType = 'none';        // none | local-file | youtube-video | youtube-stream | twitch-video | twitch-stream
  let availableSourceLangs = [];   // languages with an enabled model currently loaded
  let autoAvailable = false;
  let modelCatalog = [];           // upstream model catalog: [{ file, stem, codes }]
  let downloadInProgress = false;
  let vod = null;                  // local VOD state: { id, url, duration, chunks, queue, busy, epoch, active, trCache }
  try {
    subOnly = localStorage.getItem('tas.subOnly') === '1';
    narrowVideo = localStorage.getItem('tas.narrowVideo') === '1';
  } catch (e) {}
  const narrowMq = window.matchMedia('(max-width: 760px)');
  // custom overlay position: {x,y} = normalized center of the subtitle stack inside the stage
  let subPos = null;
  let subDrag = null;
  try {
    const p = JSON.parse(localStorage.getItem('tas.subPos') || 'null');
    if (p && typeof p.x === 'number' && typeof p.y === 'number' && isFinite(p.x) && isFinite(p.y)) {
      subPos = { x: Math.max(0, Math.min(1, p.x)), y: Math.max(0, Math.min(1, p.y)) };
    }
  } catch (e) {}
  function saveSubPos() {
    try {
      if (subPos) localStorage.setItem('tas.subPos', JSON.stringify(subPos));
      else localStorage.removeItem('tas.subPos');
    } catch (e) {}
  }

  // audio meter state
  let meterLevel = 0, meterLastSoundAt = 0, meterHadSound = false, meterStartedAt = 0, meterExpectSound = true;
  // live overlay: true while audio is being heard; flips off SILENCE_HIDE_MS after the last sound
  let voiceActive = false, voiceTimer = 0;
  function noteVoiceSound() {
    if (!listening) return;
    voiceActive = true;
    clearTimeout(voiceTimer);
    voiceTimer = setTimeout(() => {
      voiceTimer = 0;
      if (!listening) return;
      voiceActive = false;
      renderSubs();
    }, SILENCE_HIDE_MS);
  }

  // ---------- small UI helpers ----------
  function setAsr(state, text) {
    asrPill.className = 'pill ' + state;
    const m = /^(.*?)(\d+\s*ms)$/.exec(text);
    if (m) {
      asrText.textContent = m[1];
      const ms = document.createElement('span');
      ms.className = 'pill-ms';
      ms.textContent = m[2];
      asrText.appendChild(ms);
    } else {
      asrText.textContent = text;
    }
  }
  function setMsg(text, kind) {
    if (!text) { msg.hidden = true; msg.textContent = ''; msg.className = 'msg'; return; }
    msg.hidden = false; msg.textContent = text;
    msg.className = 'msg ' + (kind || 'info');
  }
  function setHint(text) { hint.textContent = text; }

  // ---------- text helpers ----------
  // Same word joining as the tinyasr web demo: a space before each word unless it is flagged join, or a newline.
  function joinWords(ws) {
    let out = '';
    for (let i = 0; i < ws.length; i++) {
      const w = ws[i];
      if (!w || typeof w.text !== 'string') continue;
      if (w.text === '\n' || w.text === '\n\n') { out += ' '; continue; }
      if (i && !w.join) out += ' ';
      out += w.text;
    }
    return out.replace(/\s+/g, ' ').trim();
  }
  // Compare two caption texts ignoring whitespace and punctuation (for carrying a live translation over to the final).
  function norm(s) { return String(s).replace(/[\s。、,.!?！？…・「」『』（）()〜~ー\-]/g, ''); }

  // ---------- translation cache (localStorage, LRU) ----------
  // Every successful translation is kept so re-watching / seeking back to the same line never calls the
  // network again (live, VOD and after a page reload).
  const TR_CACHE_KEY = 'tas.trCache';
  const TR_CACHE_MAX = 600;
  let trCache = null;
  function loadTrCache() {
    if (trCache) return trCache;
    trCache = new Map();
    try {
      const raw = JSON.parse(localStorage.getItem(TR_CACHE_KEY) || '[]');
      if (Array.isArray(raw)) {
        for (const e of raw) {
          if (Array.isArray(e) && typeof e[0] === 'string' && typeof e[1] === 'string') trCache.set(e[0], e[1]);
        }
      }
    } catch (e) { trCache = new Map(); }
    return trCache;
  }
  function saveTrCache() {
    if (!trCache) return;
    try {
      while (trCache.size > TR_CACHE_MAX) trCache.delete(trCache.keys().next().value);
      localStorage.setItem(TR_CACHE_KEY, JSON.stringify(Array.from(trCache)));
    } catch (e) {}
  }
  function clearClientTrCache() {
    trCache = new Map();
    try { localStorage.removeItem(TR_CACHE_KEY); } catch (e) {}
  }
  function trCacheGet(key) {
    const c = loadTrCache();
    if (!c.has(key)) return null;
    const v = c.get(key);
    c.delete(key); c.set(key, v); // LRU touch
    return v;
  }
  function trCacheSet(key, value) {
    const c = loadTrCache();
    c.delete(key); c.set(key, value);
    saveTrCache();
  }

  // ---------- translation (via local /api/translate proxy) ----------
  async function translate(text, target, signal, fromOverride, context) {
    const to = (typeof target === 'string' && TARGET_RE.test(target)) ? target : 'th';
    const from = fromOverride || settings.from || 'ja';
    if (from !== 'auto' && to.toLowerCase() === from.toLowerCase()) return text;
    const cacheKey = from + '|' + to + '|' + text;
    const hit = trCacheGet(cacheKey);
    if (hit !== null) return hit;
    const payload = { text: text, from: from, to: to };
    if (context && String(context).trim()) payload.context = String(context).trim();
    const res = await fetch('/api/translate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      signal: signal,
    });
    let data = null;
    try { data = await res.json(); } catch (e) {}
    if (!res.ok || !data || typeof data.text !== 'string') {
      throw new Error((data && data.error) || ('HTTP ' + res.status));
    }
    trCacheSet(cacheKey, data.text);
    return data.text;
  }
  function noteTranslateError(err) {
    translateErrors++;
    if (translateErrors === 1 || translateErrors % 5 === 1) {
      setMsg('Translation failed: ' + (err && err.message ? err.message : err) + ' — check your internet connection and try again', 'error');
    }
  }
  function noteTranslateOk() {
    translateErrors = 0;
    if (msg.classList.contains('error')) setMsg('');
  }

  // ---------- live (partial) caption ----------
  function onPartial(open, tail) {
    const ja = joinWords((open || []).concat(tail || []));
    if (live && live.ja === ja) return;
    liveSeq++;
    if (!ja) {
      clearTimeout(partialTimer); partialTimer = 0;
      live = null; renderSubs(); renderTranscript(); return;
    }
    if (live) { live.ja = ja; live.settled = false; }
    else live = { ja: ja, th: '', thFor: '', settled: false };
    renderSubs(); renderTranscript();
    maybeTranslateLive();
  }

  // Called on every partial change and when a live request finishes. Starts a request as soon as the throttle
  // window has passed, otherwise sets one timer for the remainder. Because it is driven by worker events, live
  // captions keep translating even when Chrome throttles timers in a background tab.
  function isHighQualityMode() {
    return contentType === 'local-file' || contentType === 'youtube-video' || contentType === 'twitch-video';
  }

  function isSourceModelReady() {
    const from = settings.from || 'ja';
    if (from === 'auto') return autoAvailable;
    return availableSourceLangs.includes(from);
  }

  function pickModelFileFor(lang) {
    if (!lang || lang === 'auto') return null;
    const exact = modelCatalog.find((m) => m.file === lang + '.tzf');
    if (exact) return exact.file;
    const hit = modelCatalog.find((m) => Array.isArray(m.codes) && m.codes.includes(lang));
    return hit ? hit.file : null;
  }

  function updateModelAvailability() {
    const lang = settings.from || 'ja';
    const missing = lang !== 'auto' && !availableSourceLangs.includes(lang);
    if (modelMissing) modelMissing.hidden = !missing;
    if (optFrom) optFrom.classList.toggle('missing-model', missing);
    if (modelDownloadBtn) {
      const file = pickModelFileFor(lang);
      modelDownloadBtn.disabled = downloadInProgress || !file;
      modelDownloadBtn.textContent = downloadInProgress ? 'Downloading…' : 'Download';
      modelDownloadBtn.title = missing
        ? (file ? 'Download model ' + file + ' from upstream' : 'No model file found for this language in the catalog')
        : '';
    }
  }

  function applyContentInfo() {
    const meta = CONTENT_META[contentType] || CONTENT_META.none;
    // Keep the Content/Mode row hidden until content is actually loaded (no empty "Not specified · —" noise).
    if (sourceMeta) sourceMeta.hidden = !contentType || contentType === 'none';
    if (contentTypeBadge) {
      contentTypeBadge.textContent = meta.label;
      contentTypeBadge.className = 'content-badge ' + contentType;
      contentTypeBadge.dataset.type = contentType;
    }
    if (workModeBadge) {
      workModeBadge.textContent = meta.mode;
      workModeBadge.className = 'mode-badge' + (meta.cls ? ' ' + meta.cls : '');
    }
  }

  function setContentType(type) {
    contentType = CONTENT_META[type] ? type : 'none';
    applyContentInfo();
  }

  function maybeTranslateLive() {
    // High-quality video content also gets the live preview translation so captions show within ~1 s of speech
    // (and right after a seek); the finalized sentence is still re-translated with beam 6 + retries.
    if (!settings.translate || !live || partialAbort) return;
    const now = performance.now();
    const wait = Math.max(PARTIAL_MIN_GAP - (now - lastPartialAt), partialBackoffUntil - now);
    if (wait > 0) {
      if (!partialTimer) partialTimer = setTimeout(() => { partialTimer = 0; maybeTranslateLive(); }, wait + 10);
      return;
    }
    translateLive();
  }

  async function translateLive() {
    const l = live;
    if (!l || !settings.translate || partialAbort) return;
    const text = l.ja;
    if (norm(text).length < 3) return; // skip tiny, unstable fragments (the finalized sentence is always translated)
    // Long open sentences: only translate the tail so a growing partial does not become an unbounded request.
    const src = text.length > MAX_PARTIAL_TRANSLATE ? text.slice(-MAX_PARTIAL_TRANSLATE) : text;
    const target = settings.to;
    const ac = new AbortController();
    partialAbort = ac;
    lastPartialAt = performance.now();
    try {
      const th = await translate(src, target, ac.signal);
      if (live !== l || settings.to !== target) return;  // committed / cleared / language switched while translating
      // Apply only if the translated text is still a prefix of the current partial. Results for an older /
      // revised-away partial are dropped so they never flash on screen and get overwritten a moment later.
      const nText = norm(text), nCur = norm(l.ja);
      if (!nCur || !(nCur === nText || nCur.startsWith(nText))) return;
      l.th = th;
      l.thFor = text;
      partialFailCount = 0; partialBackoffUntil = 0;
      if (nCur === nText) { l.settled = true; noteTranslateOk(); }
      renderSubs(); renderTranscript();
    } catch (e) {
      if (e && e.name === 'AbortError') return;
      if (live === l) {
        partialFailCount++;
        partialBackoffUntil = performance.now() + Math.min(4000, 500 * partialFailCount);
        noteTranslateError(e);
      }
    } finally {
      if (partialAbort === ac) partialAbort = null;
      // Throttle the next live translation from when this one finished (not when it started): each preview
      // translation stays on screen for at least PARTIAL_MIN_GAP, so fast back-to-back updates cannot flicker.
      lastPartialAt = performance.now();
      // the sentence changed while we were translating: fetch the newer text
      if (live === l && settings.translate && l.ja !== text) maybeTranslateLive();
    }
  }

  // ---------- finalized captions ----------
  function onCommit(words) {
    const ja = joinWords(words || []);
    if (!ja) return;
    // Sentence time range from the word timestamps (seconds since the capture started) — stored in the
    // transcript / history so each translated line maps to the audio interval it was spoken in.
    const ws = (words || []).filter((w) => w && typeof w.text === 'string');
    const w0 = ws[0], wN = ws[ws.length - 1];
    const start = w0 && isFinite(Number(w0.start)) ? Number(w0.start) : null;
    const end = wN && isFinite(Number(wN.end)) ? Number(wN.end) : null;
    clearTimeout(partialTimer); partialTimer = 0;
    if (partialAbort) { partialAbort.abort(); partialAbort = null; }
    liveSeq++;
    const prev = live;
    live = null;
    const item = { id: ++finalSeq, ja: ja, th: '', status: settings.translate ? 'pending' : 'off', at: Date.now(), carried: false, start: start, end: end };
    // Keep showing the preview translation across the live -> final handoff (even if the final text differs
    // slightly) so the caption never blanks or flashes back to the source while the final translation loads.
    if (prev && prev.th) { item.th = prev.th; item.carried = true; }
    finals.push(item);
    history.push(item);
    if (history.length > 300) history.splice(0, history.length - 300);
    trimFinals();
    scheduleExpire();
    renderSubs(); renderTranscript();
    if (settings.translate) translateFinal(item, 0);
  }

  async function translateFinal(item, attempt) {
    const target = settings.to;
    try {
      const th = await translate(item.ja, target);
      if (settings.to !== target) return; // language switched while translating; old-language captions were cleared
      // Keep the carried preview translation when the finalized sentence only differs by punctuation, so the
      // caption does not change (e.g. a lone " ." appended) a moment after the handoff.
      if (!(item.carried && item.th && norm(th) === norm(item.th))) item.th = th;
      item.status = 'done'; item.carried = false; item.at = Date.now();
      noteTranslateOk();
    } catch (e) {
      if (settings.to !== target) return;
      if (attempt < 2) {
        setTimeout(() => translateFinal(item, attempt + 1), 700 * (attempt + 1));
        return;
      }
      item.status = 'error'; item.at = Date.now();
      noteTranslateError(e);
    }
    trimFinals(); scheduleExpire(); renderSubs(); renderTranscript();
  }

  function trimFinals() {
    const now = Date.now();
    finals = finals.filter((f) => now - f.at < FINAL_TTL);
    if (finals.length > MAX_FINALS) finals = finals.slice(finals.length - MAX_FINALS);
  }

  function scheduleExpire() {
    clearTimeout(expireTimer); expireTimer = 0;
    const now = Date.now();
    const due = finals.map((f) => f.at + FINAL_TTL).filter((t) => t > now);
    if (!due.length) {
      if (finals.length) { finals = []; renderSubs(); }
      return;
    }
    const wait = Math.min.apply(null, due) - now + 40;
    expireTimer = setTimeout(() => {
      trimFinals();
      if (finals.length) scheduleExpire();
      renderSubs();
    }, wait);
  }

  function clearCaptions() {
    if (vod && vod.active) { resetVodAll(); return; }
    finals = []; history = [];
    renderSubs(); renderTranscript();
  }

  // ---------- rendering (DOM + textContent only) ----------
  function subRow(doc, kind, th, ja, pending) {
    // Never fall back to the untranslated source when the user only wants translated subtitles:
    // hide the row until its translation arrives (source is still shown if translation is off or show-source is on).
    const allowSource = settings.showJa || !settings.translate;
    if (!th && !allowSource) return null;
    const row = doc.createElement('div');
    row.className = 'sub-row ' + kind + (pending ? ' pending' : '');
    const thDiv = doc.createElement('div');
    thDiv.className = 'sub-th';
    if (th) thDiv.textContent = th;
    else { thDiv.textContent = ja; if (settings.translate) thDiv.classList.add('fallback'); }
    row.appendChild(thDiv);
    if (th && settings.showJa && ja) {
      const jaDiv = doc.createElement('div');
      jaDiv.className = 'sub-ja';
      jaDiv.textContent = ja;
      row.appendChild(jaDiv);
    }
    return row;
  }

  // Long open sentences would otherwise cover half the screen: keep the newest part for the overlay only
  // (the subtitle board always keeps the full text).
  function clipTail(s, max) {
    if (!s || s.length <= max) return s;
    let cut = s.length - max;
    const code = s.charCodeAt(cut);
    if (code >= 0xdc00 && code <= 0xdfff) cut--; // don't split a surrogate pair
    return '…' + s.slice(cut);
  }

  // Visible characters = everything except whitespace (combining Thai marks still count; close enough for limits).
  function visibleCharCount(s) {
    let n = 0;
    for (const c of String(s || '')) { if (!/\s/.test(c)) n++; }
    return n;
  }

  // Keep a translated VOD caption within one readable line (<= 44 visible chars), cutting at a Thai word
  // boundary and marking the cut with an ellipsis. The transcript drawer keeps the full translation.
  function fitVodCaption(s, max) {
    const text = String(s || '');
    const limit = Math.max(1, (max || VOD_CAPTION_MAX_CHARS));
    if (visibleCharCount(text) <= limit) return text;
    const budget = limit - 1; // room for the ellipsis
    let out = '';
    let count = 0;
    try {
      if (typeof Intl !== 'undefined' && Intl.Segmenter) {
        const seg = new Intl.Segmenter('th', { granularity: 'word' });
        for (const part of seg.segment(text)) {
          const piece = part.segment;
          const n = visibleCharCount(piece);
          if (count + n > budget) break;
          out += piece;
          count += n;
        }
      }
    } catch (e) { out = ''; count = 0; }
    if (!out) {
      for (const ch of Array.from(text)) {
        const n = /\s/.test(ch) ? 0 : 1;
        if (count + n > budget) break;
        out += ch;
        count += n;
      }
    }
    return out.trimEnd() + '…';
  }

  // Live overlay is always a SINGLE line: the caption for the speech happening right now.
  // While audio is heard it shows the live partial (or the just-finalized sentence); once the sound stops for
  // SILENCE_HIDE_MS the overlay is emptied, so silence hides the subtitle completely.
  function buildSubRows(doc) {
    if (!voiceActive) return [];
    if (live) {
      // Keep the last translated preview on screen while the open sentence is revised (partials correct
      // themselves word by word) until the next translation arrives: dropping it on every revision made the
      // overlay flash back to the previous finalized line or blank for a moment.
      if (live.th && live.thFor) {
        const row = subRow(doc, 'live', clipTail(live.th, 140), clipTail(live.thFor, 90), false);
        if (row) return [row];
      } else if (!settings.translate) {
        const row = subRow(doc, 'live', '', clipTail(live.ja, 90), false);
        if (row) return [row];
      }
      // While the translation for a new partial is loading: fall through to the last finalized caption (or
      // stay empty) instead of flashing the untranslated source text in the main line.
    }
    const last = finals[finals.length - 1];
    if (last && Date.now() - last.at < FINAL_STALE_MS) {
      const th = clipTail(last.th, 260), ja = clipTail(last.ja, 180);
      const row = last.th ? subRow(doc, 'final', th, ja, last.status === 'pending')
                          : subRow(doc, 'final', '', ja, last.status === 'pending');
      if (row) return [row];
    }
    return [];
  }

  function renderSubs() {
    const rows = vod && vod.active ? vodSubRows(document) : buildSubRows(document);
    if (!rows.length) { subs.hidden = true; subsStack.replaceChildren(); }
    else { subs.hidden = false; subsStack.replaceChildren.apply(subsStack, rows); }
    applySubPos();
    renderPip();
  }

  // ---------- draggable subtitle overlay ----------
  function applySubPos() {
    if (!subPos) {
      subs.classList.remove('custom-pos');
      subsStack.style.left = '';
      subsStack.style.top = '';
      return;
    }
    const sr = stage.getBoundingClientRect();
    if (!sr.width || !sr.height || subs.hidden) return;
    subs.classList.add('custom-pos');
    const w = subsStack.offsetWidth, h = subsStack.offsetHeight;
    const margin = 8;
    let cx = subPos.x * sr.width, cy = subPos.y * sr.height;
    cx = Math.min(sr.width - margin - w / 2, Math.max(margin + w / 2, cx));
    cy = Math.min(sr.height - margin - h / 2, Math.max(margin + h / 2, cy));
    subsStack.style.left = cx.toFixed(1) + 'px';
    subsStack.style.top = cy.toFixed(1) + 'px';
  }

  function resetSubPos() {
    subPos = null;
    saveSubPos();
    applySubPos();
  }

  function bindSubDrag() {
    let lastDownAt = 0, lastDownX = 0, lastDownY = 0;
    subsStack.addEventListener('pointerdown', (e) => {
      if (e.button !== 0 && e.pointerType === 'mouse') return;
      if (subs.hidden) return;
      const now = performance.now();
      if (now - lastDownAt < 380 && Math.hypot(e.clientX - lastDownX, e.clientY - lastDownY) < 16) {
        lastDownAt = 0; subDrag = null;
        resetSubPos();
        return;
      }
      lastDownAt = now; lastDownX = e.clientX; lastDownY = e.clientY;
      const sr = stage.getBoundingClientRect();
      const st = subsStack.getBoundingClientRect();
      if (!sr.width || !sr.height) return;
      subDrag = {
        id: e.pointerId, startX: e.clientX, startY: e.clientY, moved: false,
        cx: st.left + st.width / 2 - sr.left, cy: st.top + st.height / 2 - sr.top
      };
      try { subsStack.setPointerCapture(e.pointerId); } catch (err) {}
    });
    subsStack.addEventListener('pointermove', (e) => {
      if (!subDrag || e.pointerId !== subDrag.id) return;
      const dx = e.clientX - subDrag.startX, dy = e.clientY - subDrag.startY;
      if (!subDrag.moved) {
        if (Math.hypot(dx, dy) < 5) return;
        subDrag.moved = true;
        subs.classList.add('custom-pos', 'dragging');
        subDrag.w = subsStack.offsetWidth; subDrag.h = subsStack.offsetHeight;
      }
      e.preventDefault();
      const sr = stage.getBoundingClientRect();
      const margin = 8;
      let cx = subDrag.cx + dx, cy = subDrag.cy + dy;
      cx = Math.min(sr.width - margin - subDrag.w / 2, Math.max(margin + subDrag.w / 2, cx));
      cy = Math.min(sr.height - margin - subDrag.h / 2, Math.max(margin + subDrag.h / 2, cy));
      subsStack.style.left = cx.toFixed(1) + 'px';
      subsStack.style.top = cy.toFixed(1) + 'px';
      subDrag.lastCx = cx; subDrag.lastCy = cy; subDrag.lastW = sr.width; subDrag.lastH = sr.height;
    });
    const endDrag = (e) => {
      if (!subDrag || e.pointerId !== subDrag.id) return;
      const d = subDrag;
      subDrag = null;
      subs.classList.remove('dragging');
      if (d.moved && d.lastW && d.lastH) {
        subPos = { x: d.lastCx / d.lastW, y: d.lastCy / d.lastH };
        saveSubPos();
      }
      applySubPos();
    };
    subsStack.addEventListener('pointerup', endDrag);
    subsStack.addEventListener('pointercancel', endDrag);
    subsStack.addEventListener('dblclick', () => resetSubPos());
    window.addEventListener('resize', () => applySubPos());
  }

  function renderPip() {
    if (!pipWin) return;
    let doc, stack;
    try { doc = pipWin.document; stack = doc.getElementById('pipStack'); } catch (e) { return; }
    if (!stack) return;
    doc.documentElement.style.setProperty('--sub-size', settings.size + 'px');
    doc.documentElement.style.setProperty('--sub-bg-alpha', (settings.bgAlpha / 100).toFixed(2));
    const rows = vod && vod.active ? vodSubRows(doc) : buildSubRows(doc);
    if (!rows.length) {
      if (listening) { stack.replaceChildren(); return; }
      const idle = doc.createElement('div');
      idle.className = 'pip-idle';
      idle.textContent = 'Click “Start tab captions” and live subtitles will float here';
      stack.replaceChildren(idle);
    } else {
      stack.replaceChildren.apply(stack, rows);
    }
  }

  function renderTranscript() {
    if (vod && vod.active) { renderVodTranscript(); return; }
    const prevTop = trList.scrollTop;
    if (!history.length && !live) {
      const d = document.createElement('div');
      d.className = 'empty';
      d.textContent = 'Recognized text and translations will appear here…';
      trList.replaceChildren(d);
      trCount.textContent = '';
      return;
    }
    const frag = document.createDocumentFragment();
    for (const h of history.slice(-120)) {
      const item = document.createElement('div');
      item.className = 'tr-item';
      if (h.start != null && h.end != null && h.end > h.start) {
        const tm = document.createElement('div'); tm.className = 'tr-time';
        tm.textContent = fmtSpan(h.start, h.end);
        item.appendChild(tm);
      }
      const ja = document.createElement('div'); ja.className = 'tr-ja'; ja.textContent = h.ja;
      const th = document.createElement('div');
      th.className = 'tr-th' + (h.th ? '' : ' pending');
      if (h.th) th.textContent = h.th;
      else if (!settings.translate) th.hidden = true;
      else th.textContent = h.status === 'error' ? '— Translation failed —' : '…';
      item.appendChild(ja); item.appendChild(th);
      frag.appendChild(item);
    }
    if (live) {
      const item = document.createElement('div'); item.className = 'tr-item is-live';
      const ja = document.createElement('div'); ja.className = 'tr-ja'; ja.textContent = live.ja;
      const th = document.createElement('div');
      th.className = 'tr-th' + (live.th ? '' : ' pending');
      if (live.th) th.textContent = live.th;
      else if (!settings.translate) th.hidden = true;
      else th.textContent = '…';
      item.appendChild(ja); item.appendChild(th);
      frag.appendChild(item);
    }
    trList.replaceChildren(frag);
    trCount.textContent = history.length ? '· ' + history.length + (history.length === 1 ? ' sentence' : ' sentences') : '';
    trList.scrollTop = autoScroll ? trList.scrollHeight : prevTop;
  }

  function toggleAutoScroll() {
    autoScroll = !autoScroll;
    const b = $('autoScrollBtn');
    b.classList.toggle('on', autoScroll);
    b.setAttribute('aria-pressed', autoScroll ? 'true' : 'false');
    b.textContent = autoScroll ? 'Auto-scroll: On' : 'Auto-scroll: Off';
    if (autoScroll) trList.scrollTop = trList.scrollHeight;
  }

  async function copyAll() {
    const lines = [];
    const tag = '[' + String(settings.to || 'th').toUpperCase() + '] ';
    if (vod && vod.active) {
      for (const s of vodCollectSegments()) {
        lines.push(s.text);
        if (s.th) lines.push(tag + s.th);
      }
    } else {
      for (const h of history) {
        lines.push(h.ja);
        if (h.th) lines.push(tag + h.th);
      }
      if (live) {
        lines.push(live.ja);
        if (live.th) lines.push(tag + live.th);
      }
    }
    const text = lines.join('\n');
    if (!text.trim()) { setMsg('Nothing to copy yet', 'warn'); return; }
    let ok = false;
    try { await navigator.clipboard.writeText(text); ok = true; } catch (e) {}
    if (!ok) {
      try {
        const ta = document.createElement('textarea');
        ta.value = text; ta.style.position = 'fixed'; ta.style.opacity = '0';
        document.body.appendChild(ta); ta.select(); ok = document.execCommand('copy'); ta.remove();
      } catch (e) { ok = false; }
    }
    const btn = $('copyBtn');
    if (!ok) { setMsg('Copy failed — the browser denied clipboard access', 'warn'); return; }
    clearTimeout(copyResetTimer);
    btn.textContent = 'Copied ✓'; btn.classList.add('on');
    copyResetTimer = setTimeout(() => { btn.textContent = 'Copy all'; btn.classList.remove('on'); }, 1600);
  }

  // ---------- local VOD player: rolling look-ahead ASR + translation + seek queue ----------
  function fmtVodTime(sec) {
    sec = Math.max(0, Number(sec) || 0);
    const m = Math.floor(sec / 60), s = Math.floor(sec % 60);
    return m + ':' + (s < 10 ? '0' : '') + s;
  }

  // Live sentence timestamps (session-relative seconds) need tenth-of-a-second precision for short lines.
  function fmtSpan(a, b) {
    const f = (s) => {
      s = Math.max(0, Number(s) || 0);
      const m = Math.floor(s / 60), r = s - m * 60;
      return m + ':' + (r < 10 ? '0' : '') + r.toFixed(1);
    };
    return f(a) + ' – ' + f(b);
  }

  function setVodStatus(text, kind) {
    if (!vodStatus) return;
    if (!text) { vodStatus.hidden = true; vodStatus.textContent = ''; vodStatus.className = 'vod-status'; return; }
    vodStatus.hidden = false;
    vodStatus.textContent = text;
    vodStatus.className = 'vod-status' + (kind ? ' ' + kind : '');
  }

  function vodChunkStart(t) {
    return Math.max(0, Math.floor((Number(t) || 0) / VOD_CHUNK) * VOD_CHUNK);
  }

  function vodCollectSegments() {
    if (!vod) return [];
    const all = [];
    for (const entry of vod.chunks.values()) {
      if (entry && entry.status === 'done' && entry.segments) {
        for (const s of entry.segments) all.push(s);
      }
    }
    all.sort((a, b) => a.start - b.start);
    const out = [];
    for (const s of all) {
      const last = out[out.length - 1];
      if (last && Math.abs(last.start - s.start) < 0.8) {
        if (s.text === last.text) {
          if (!s.th && last.th) s.th = last.th;
          out[out.length - 1] = s;
        } else if ((s.text || '').length > (last.text || '').length) {
          out[out.length - 1] = s;
        } else if (!last.th && s.th) {
          last.th = s.th;
        }
        continue;
      }
      out.push(s);
    }
    return out;
  }

  // Seconds a VOD caption should stay on screen: at least its speech span, extended into the following
  // silence only as long as needed for comfortable reading (17 chars/sec, +2 s max, never overlapping
  // the next caption and never beyond the 6.5 s caption bound).
  function vodCaptionEndAt(segs, i) {
    const s = segs[i];
    let end = s.end;
    const shown = s.th ? fitVodCaption(s.th, VOD_CAPTION_MAX_CHARS) : '';
    if (!shown) return end;
    const own = Math.max(0, end - s.start);
    const need = visibleCharCount(shown) / VOD_READ_CPS;
    if (need <= own) return end;
    let hold = end + Math.min(need - own, VOD_HOLD_MAX_EXTRA);
    hold = Math.min(hold, s.start + VOD_HOLD_MAX_SECS);
    if (i + 1 < segs.length) hold = Math.min(hold, segs[i + 1].start - 0.05);
    return Math.max(end, hold);
  }

  function vodActiveSegments(t) {
    const segs = vodCollectSegments();
    for (let i = segs.length - 1; i >= 0; i--) {
      const s = segs[i];
      if (s.start - 0.08 > t) continue;
      if (t <= vodCaptionEndAt(segs, i) + 0.08) return [s];
      return [];
    }
    return [];
  }

  function vodSubRows(doc) {
    if (!vod || !vod.active) return [];
    const rows = [];
    const t = localVideo.currentTime || 0;
    for (const seg of vodActiveSegments(t)) {
      const th = seg.th ? fitVodCaption(seg.th, VOD_CAPTION_MAX_CHARS) : '';
      const orig = clipTail(seg.text, 180);
      const row = subRow(doc, 'final', th, orig, !th && settings.translate);
      if (row) rows.push(row);
    }
    return rows;
  }

  function updateVodAtPlayback() {
    if (!vod || !vod.active) return;
    renderSubs();
    if (drawerOpen) renderVodTranscript();
  }

  function renderVodTranscript() {
    if (!vod || !vod.active) return;
    const prevTop = trList.scrollTop;
    const segs = vodCollectSegments();
    if (!segs.length) {
      const d = document.createElement('div');
      d.className = 'empty';
      d.textContent = 'VOD text will appear here as it is pre-translated…';
      trList.replaceChildren(d);
      trCount.textContent = '';
      return;
    }
    const t = localVideo.currentTime || 0;
    const frag = document.createDocumentFragment();
    const baseIdx = Math.max(0, segs.length - 160);
    const shown = segs.slice(-160);
    for (let si = 0; si < shown.length; si++) {
      const h = shown[si];
      const item = document.createElement('div');
      const active = t >= h.start - 0.08 && t <= vodCaptionEndAt(segs, baseIdx + si) + 0.08;
      item.className = 'tr-item clickable' + (active ? ' is-live' : '');
      item.title = 'Seek to ' + fmtVodTime(h.start);
      const tm = document.createElement('div'); tm.className = 'tr-time';
      tm.textContent = fmtVodTime(h.start) + ' – ' + fmtVodTime(h.end);
      const ja = document.createElement('div'); ja.className = 'tr-ja';
      ja.textContent = h.text;
      const th = document.createElement('div');
      th.className = 'tr-th' + (h.th ? '' : ' pending');
      if (h.th) th.textContent = h.th;
      else if (!settings.translate) th.hidden = true;
      else th.textContent = '…';
      item.appendChild(tm); item.appendChild(ja); item.appendChild(th);
      item.addEventListener('click', () => {
        if (!vod || !vod.active) return;
        try { localVideo.currentTime = Math.max(0, Number(h.start) || 0); } catch (e) {}
      });
      frag.appendChild(item);
    }
    trList.replaceChildren(frag);
    trCount.textContent = '· ' + segs.length + (segs.length === 1 ? ' sentence' : ' sentences');
    trList.scrollTop = autoScroll ? trList.scrollHeight : prevTop;
  }

  function vodCoverageAhead(t) {
    if (!vod) return 0;
    const cs = vodChunkStart(t);
    let cursor = cs;
    while (vod.chunks.get(cursor) && vod.chunks.get(cursor).status === 'done') cursor += VOD_CHUNK;
    return Math.max(0, cursor - t);
  }

  function updateVodStatus() {
    if (!vod || !vod.active) return;
    if (vod.busy || vod.queue.length) {
      setVodStatus('Pre-translating…');
    } else {
      const ahead = vodCoverageAhead(localVideo.currentTime || 0);
      if (ahead > 1) setVodStatus('Pre-translated to ' + fmtVodTime(Math.min(vod.duration || (localVideo.currentTime + ahead), (localVideo.currentTime || 0) + ahead)));
      else setVodStatus('Ready');
    }
  }

  function scheduleVodAround(t, force) {
    if (!vod || !vod.active || !vod.id || !vod.duration) return;
    if (force) {
      // Seeking only re-plans the queue. Completed chunks and any in-flight chunk keep running and their
      // translations are stored, so jumping away and back never re-transcribes or re-translates the same range.
      vod.queue = [];
      for (const [k, v] of [...vod.chunks]) {
        if (k === vod.loadingStart) continue;
        if (!v || v.status !== 'done') vod.chunks.delete(k);
      }
    }
    const duration = Number(vod.duration) || 0;
    const now = Math.max(0, Number(t) || 0);
    // At the very end of the file no chunk can start there: a zero-length request would be rejected by the server.
    if (now >= duration - 0.05) { updateVodStatus(); return; }
    const cs = vodChunkStart(now);
    const currentEntry = vod.chunks.get(cs);
    const currentLoaded = currentEntry && currentEntry.status === 'done';
    const remaining = vodCoverageAhead(now);
    if (!force && currentLoaded && remaining >= VOD_MIN_AHEAD) return;
    const targetEnd = Math.min(vod.duration, now + VOD_LOOKAHEAD);
    const lastStart = vodChunkStart(Math.max(now, targetEnd - 0.5));
    let added = false;
    for (let s = cs; s <= lastStart; s += VOD_CHUNK) {
      if (s >= duration - 0.05) continue;
      const entry = vod.chunks.get(s);
      if (entry && entry.status === 'done') continue;
      if (vod.loadingStart === s || vod.queue.includes(s)) continue;
      vod.queue.push(s);
      added = true;
    }
    if (added) processVodQueue();
    updateVodStatus();
  }

  async function translateVodEntry(entry, epoch) {
    if (!settings.translate || !entry.segments || !entry.segments.length) return;
    const target = settings.to;
    const list = entry.segments;
    let idx = 0;
    async function worker() {
      while (idx < list.length) {
        if (!vod || !vod.active || vod.epoch !== epoch) return;
        const seg = list[idx++];
        if (!seg.text || !seg.text.trim()) continue;
        const fromLang = seg.lang || 'ja';
        const key = fromLang + '|' + target + '|' + seg.text;
        if (vod.trCache.has(key)) { seg.th = vod.trCache.get(key); continue; }
        try {
          const prev = idx > 1 ? list[idx - 2] : null;
          const context = prev && prev.text && seg.start - prev.end <= 2.0 ? prev.text : undefined;
          const th = await translate(seg.text, target, undefined, fromLang, context);
          if (!vod || vod.epoch !== epoch) return;
          seg.th = th;
          vod.trCache.set(key, th);
        } catch (e) {
          if (!vod || vod.epoch !== epoch) return;
          seg.th = '';
        }
      }
    }
    const workers = [];
    const n = Math.min(2, list.length);
    for (let i = 0; i < n; i++) workers.push(worker());
    await Promise.all(workers);
  }

  async function processVodQueue() {
    if (!vod || !vod.active || vod.busy) return;
    const start = vod.queue.shift();
    if (start === undefined) { updateVodStatus(); return; }
    if (vod.chunks.get(start) && vod.chunks.get(start).status === 'done') { processVodQueue(); return; }
    const epoch = vod.epoch;
    const currentVod = vod;
    const end = Math.min(currentVod.duration, start + VOD_CHUNK);
    if (!(end > start + 0.05)) { processVodQueue(); return; }
    vod.busy = true;
    vod.loadingStart = start;
    updateVodStatus();
    try {
      const res = await fetch('/api/vod/transcribe', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ id: currentVod.id, start: start, end: end, lang: settings.from, beam: 6 }),
      });
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      if (currentVod !== vod || !vod || !vod.active || epoch !== vod.epoch) {
        if (vod) vod.busy = false;
        if (vod) vod.loadingStart = null;
        if (vod && vod.active) processVodQueue();
        return;
      }
      const segs = (data.segments || []).map((s) => ({
        start: Number(s.start) || 0,
        end: Number(s.end) || 0,
        text: String(s.text || ''),
        th: '',
        lang: data.lang || (settings.from === 'auto' ? 'auto' : settings.from),
      }));
      const entry = { status: 'done', segments: segs, lang: data.lang || '' };
      vod.chunks.set(start, entry);
      await translateVodEntry(entry, epoch);
      if (currentVod !== vod || !vod || !vod.active) {
        if (vod) { vod.busy = false; vod.loadingStart = null; }
        return;
      }
      if (epoch === vod.epoch) {
        renderTranscript();
        updateVodAtPlayback();
      }
    } catch (e) {
      if (currentVod === vod && vod && vod.active && epoch === vod.epoch) {
        vod.chunks.set(start, { status: 'error', segments: [], error: String(e && e.message ? e.message : e) });
        setMsg('VOD translation failed: ' + (e && e.message ? e.message : e), 'error');
      }
    }
    if (vod) {
      vod.busy = false;
      vod.loadingStart = null;
      if (vod.active) {
        processVodQueue();
        updateVodStatus();
      }
    }
  }

  function resetVodAll() {
    if (!vod || !vod.active) return;
    vod.epoch++;
    vod.queue = [];
    vod.loadingStart = null;
    vod.chunks.clear();
    vod.trCache.clear();
    setMsg('');
    renderTranscript();
    updateVodAtPlayback();
    scheduleVodAround(localVideo.currentTime || 0, true);
  }

  function stopVod(restoreStage) {
    if (vod) {
      vod.active = false;
      vod.epoch++;
      vod.queue = [];
      const url = vod.url;
      vod = null;
      try { localVideo.pause(); localVideo.removeAttribute('src'); localVideo.load(); } catch (e) {}
      localVideo.hidden = true;
      if (url) { try { URL.revokeObjectURL(url); } catch (e) {} }
      document.body.classList.remove('vod-mode');
      setVodStatus('');
      if (restoreStage) {
        if (frame && frame.getAttribute('src')) { frame.hidden = false; placeholder.hidden = true; }
        else { frame.hidden = true; placeholder.hidden = false; }
      }
      updateUrlClear();
    }
  }

  async function uploadVod(file) {
    const res = await fetch('/api/vod/upload', {
      method: 'POST',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: file,
    });
    let data = null;
    try { data = await res.json(); } catch (e) {}
    if (!res.ok || !data || !data.id) throw new Error((data && data.error) || ('HTTP ' + res.status));
    return data.id;
  }

  async function startVodFile(file) {
    if (!file) return;
    if (!isSourceModelReady()) { setMsg('No model for this source language yet — click “Download” next to the language menu first', 'warn'); return; }
    if (listening) stopListening();
    setMsg('');
    stopVod(false);
    clearCaptions();
    const url = URL.createObjectURL(file);
    localVideo.src = url;
    localVideo.hidden = false;
    frame.hidden = true;
    placeholder.hidden = true;
    document.body.classList.add('vod-mode');
    setContentType('local-file');
    updateUrlClear();
    vod = { id: '', url: url, duration: 0, chunks: new Map(), queue: [], busy: false, epoch: 0, active: true, trCache: new Map(), loadingStart: null };
    localVideo.load();
    setVodStatus('Uploading file…');
    renderTranscript();
    updateVodAtPlayback();
    try {
      const id = await uploadVod(file);
      if (!vod || !vod.active) return;
      vod.id = id;
      setVodStatus('Ready');
      if (vod.duration) scheduleVodAround(localVideo.currentTime || 0, true);
    } catch (e) {
      setMsg('VOD upload failed: ' + (e && e.message ? e.message : e), 'error');
      setVodStatus('Upload failed', 'err');
    }
  }

  // ---------- floating subtitle window (Document Picture-in-Picture) ----------
  async function togglePip() {
    if (pipWin) {
      const w = pipWin; pipWin = null;
      try { w.close(); } catch (e) {}
      updateModeButtons();
      return;
    }
    if (!('documentPictureInPicture' in window)) {
      setMsg('This browser does not support floating subtitles (Document Picture-in-Picture) — use Chrome/Edge 116+ or Subtitles-only mode instead', 'warn');
      return;
    }
    try {
      const w = await documentPictureInPicture.requestWindow({ width: 720, height: 170 });
      pipWin = w;
      const d = w.document;
      d.title = 'VS Echo Caption — Floating subtitles';
      const link = d.createElement('link');
      link.rel = 'stylesheet';
      link.href = location.origin + '/style.css';
      d.head.appendChild(link);
      d.body.className = 'pip';
      const stack = d.createElement('div');
      stack.id = 'pipStack';
      d.body.appendChild(stack);
      w.addEventListener('pagehide', () => { if (pipWin === w) { pipWin = null; updateModeButtons(); } });
      noteTranslateOk();
      renderPip();
    } catch (e) {
      pipWin = null;
      setMsg('Could not open floating subtitles: ' + (e && e.message ? e.message : e), 'error');
    }
    updateModeButtons();
  }

  // ---------- ASR transport (Rust WebSocket or in-browser WASM worker; identical message shapes) ----------
  function onAsrMessage(m) {
    if (!m || typeof m !== 'object') return;
    if (m.type === 'ready') {
      if (Array.isArray(m.langs) && m.auto !== undefined) setSourceLanguages(m.langs, m.auto === true);
      workerReady = true;
      if (connMsgShown) { connMsgShown = false; setMsg(''); }
      if (m.backend === 'rust') {
        setAsr('ok', 'Ready · Rust ' + (m.threads || 1) + ' threads · ' + Math.round(m.ms) + ' ms');
      } else {
        setAsr('ok', 'Ready · WASM · ' + Math.round(m.ms) + ' ms');
      }
      updateControls();
    } else if (m.type === 'events') {
      const evs = m.ev || [];
      for (let i = 0; i < evs.length; i++) {
        const e = evs[i];
        if (e.type === 'commit') onCommit(e.words);
        else if (e.type === 'partial') onPartial(e.open, e.tail);
        // 'replace' only happens when the optional tinypar paragraph model is loaded; 'eou' is informational.
      }
    } else if (m.type === 'detecting') {
      detectedLang.hidden = false;
      detectedLang.textContent = 'Detecting language…';
    } else if (m.type === 'started') {
      if (m.detected && m.lang) {
        detectedLang.hidden = false;
        detectedLang.textContent = 'Detected: ' + (LANG_LABELS[m.lang] || m.lang);
      } else if (m.lang && settings.from !== 'auto') {
        detectedLang.hidden = true;
        detectedLang.textContent = '';
      }
    } else if (m.type === 'stats') {
      const q = Math.max(0, Math.round(m.pending_ms || m.queue_ms || 0));
      const d = Math.max(0, Math.round(m.decode_ms || 0));
      const dr = m.dropped || 0;
      perfStat.hidden = false;
      perfStat.textContent = '⚡ Audio queue ' + q + ' ms · Decode ' + d + ' ms' + (dr ? ' · Dropped ' + dr + ' chunks' : '');
      perfStat.classList.toggle('warn', q > 400 || dr > 0);
    } else if (m.type === 'stopped') {
      // session finished and freed in the worker
      detectedLang.hidden = true;
      detectedLang.textContent = '';
    } else if (m.type === 'models') {
      if (Array.isArray(m.langs)) { setSourceLanguages(m.langs, m.auto === true); applySettings(); }
    } else if (m.type === 'error') {
      setAsr('err', 'tinyasr error');
      setMsg('tinyasr: ' + m.text, 'error');
      console.error('tinyasr error:', m.text);
    }
  }

  function sendAsr(msg, transfer) {
    if (backend === 'rust') {
      if (!ws || ws.readyState !== 1) return;
      if (msg.type === 'audio') ws.send(msg.x.buffer);
      else ws.send(JSON.stringify(msg));
      return;
    }
    if (worker) worker.postMessage(msg, transfer || []);
  }

  function sendAudio(x) {
    updateMeter(x);
    sendAsr({ type: 'audio', x: x }, [x.buffer]);
  }

  async function fetchBytes(url, onProgress) {
    const res = await fetch(url);
    if (!res.ok) throw new Error(url + ': HTTP ' + res.status);
    const total = Number(res.headers.get('content-length')) || 0;
    if (!onProgress || !res.body) return new Uint8Array(await res.arrayBuffer());
    const reader = res.body.getReader();
    const parts = [];
    let got = 0;
    for (;;) {
      const step = await reader.read();
      if (step.done) break;
      parts.push(step.value);
      got += step.value.length;
      onProgress(got, total);
    }
    const out = new Uint8Array(got);
    let off = 0;
    for (const p of parts) { out.set(p, off); off += p.length; }
    return out;
  }

  async function boot() {
    let cfg = null;
    try {
      const res = await fetch('/api/config');
      if (res.ok) cfg = await res.json();
    } catch (e) {}
    if (cfg && (Array.isArray(cfg.langs) || Array.isArray(cfg.catalog))) setSourceLanguages(cfg.langs, cfg.auto === true, cfg.catalog);
    if (cfg && cfg.backend === 'rust') {
      backend = 'rust';
      bootRust();
    } else {
      backend = 'wasm';
      bootWasm(settings.from);
    }
  }

  function bootRust() {
    clearTimeout(wsReconnectTimer); wsReconnectTimer = 0;
    if (ws && (ws.readyState === 0 || ws.readyState === 1)) return;
    setAsr('loading', wsAttempt ? 'Reconnecting (attempt ' + (wsAttempt + 1) + ')…' : 'Connecting to tinyasr native (Rust)…');
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    let sock;
    try { sock = new WebSocket(proto + '//' + location.host + '/ws'); }
    catch (e) {
      setAsr('err', 'Connection failed');
      scheduleWsReconnect();
      return;
    }
    ws = sock;
    sock.binaryType = 'arraybuffer';
    sock.onmessage = (ev) => {
      if (ws !== sock || typeof ev.data !== 'string') return;
      let m;
      try { m = JSON.parse(ev.data); } catch (e) { return; }
      if (m.type === 'ready') wsAttempt = 0;
      onAsrMessage(m);
    };
    sock.onclose = () => {
      if (ws !== sock) return;
      ws = null;
      workerReady = false;
      if (listening) stopListening();
      updateControls();
      connMsgShown = true;
      setAsr('err', 'Disconnected — reconnecting…');
      setMsg('Rust server is not responding — reconnecting automatically (check that the server is running)', 'warn');
      scheduleWsReconnect();
    };
  }

  function scheduleWsReconnect() {
    clearTimeout(wsReconnectTimer);
    const delay = Math.min(5000, Math.round(600 * Math.pow(1.6, wsAttempt)));
    wsAttempt++;
    wsReconnectTimer = setTimeout(bootRust, delay);
  }

  async function bootWasm(lang) {
    lang = lang || settings.from || 'ja';
    const modelUrl = WASM_MODEL_FILES[lang] || WASM_MODEL_FILES.ja;
    const langName = LANG_LABELS[lang] || lang;
    setAsr('loading', 'Loading tinyasr (WASM)…');
    try {
      const relaxed = await fetchBytes('/vendor/tinyasr-relaxed.wasm').catch(() => null);
      let wasm = relaxed && WebAssembly.validate(relaxed) ? relaxed : null;
      if (!wasm) wasm = await fetchBytes('/vendor/tinyasr.wasm');
      setAsr('loading', 'Loading Silero VAD…');
      const vad = await fetchBytes('/models/silero_vad.onnx');
      setAsr('loading', 'Loading ' + langName + ' model…');
      const model = await fetchBytes(modelUrl, (got, total) => {
        const pct = total ? Math.floor((got / total) * 100) : 0;
        setAsr('loading', 'Loading ' + langName + ' model ' + Math.floor(got / 1e6) + ' MB' + (total ? ' / ' + Math.round(total / 1e6) + ' MB (' + pct + '%)' : ''));
      });
      setAsr('loading', 'Preparing model…');
      worker = new Worker('/asr-worker.js');
      worker.onmessage = (ev) => onAsrMessage(ev.data);
      worker.onerror = (e) => {
        setAsr('err', 'Worker failed');
        setMsg('Failed to load asr-worker: ' + (e && e.message ? e.message : 'error'), 'error');
      };
      worker.postMessage(
        { type: 'init', wasm: wasm.buffer, vad: vad.buffer, model: model.buffer, lang: lang },
        [wasm.buffer, vad.buffer, model.buffer]
      );
    } catch (err) {
      setAsr('err', 'Model load failed');
      setMsg('Model load failed: ' + (err && err.message ? err.message : err) + ' — run ./scripts/setup-assets.sh first', 'error');
    }
  }

  // ---------- audio meter ----------
  function meterReset() {
    meterLevel = 0; meterLastSoundAt = 0; meterHadSound = false; meterStartedAt = Date.now();
    clearTimeout(voiceTimer); voiceTimer = 0; voiceActive = false;
    meterFill.style.width = '0%';
    meterDb.textContent = '—';
    meterState.className = 'meter-state';
    meterState.textContent = listening ? 'Waiting for audio…' : '';
    const steps = $('steps').children;
    if (steps[2]) steps[2].classList.remove('warn');
  }

  function updateMeter(x) {
    if (!listening) return;
    let sum = 0;
    for (let i = 0; i < x.length; i++) { const v = x[i]; sum += v * v; }
    const rms = Math.sqrt(sum / Math.max(1, x.length));
    const db = 20 * Math.log10(rms + 1e-7);
    const pct = Math.max(0, Math.min(100, ((db + 60) / 60) * 100));
    meterLevel = Math.max(pct, meterLevel * 0.87);
    meterFill.style.width = meterLevel.toFixed(1) + '%';
    const now = Date.now();
    if (!meterStartedAt) meterStartedAt = now;
    const hasSound = rms > 1e-4;
    if (hasSound) { meterLastSoundAt = now; meterHadSound = true; noteVoiceSound(); }
    if (hasSound || meterLevel > 2) meterDb.textContent = Math.round(db) + ' dB';
    else meterDb.textContent = 'No audio';
    const silentFor = meterHadSound ? (now - meterLastSoundAt > 2000) : (now - meterStartedAt > 2600);
    const warn = meterExpectSound && silentFor;
    if (hasSound) { meterState.textContent = 'Audio detected ✓'; meterState.className = 'meter-state ok'; }
    else if (warn) { meterState.textContent = 'No audio — make sure “Share tab audio” is ticked'; meterState.className = 'meter-state warn'; }
    else { meterState.textContent = 'Listening…'; meterState.className = 'meter-state'; }
    const steps = $('steps').children;
    if (steps[2]) steps[2].classList.toggle('warn', warn);
  }

  // ---------- audio capture (Chrome tab audio via getDisplayMedia) ----------
  function updateControls() {
    capBtn.disabled = starting || (!workerReady && !listening);
    capBtn.classList.toggle('on', listening);
    capText.textContent = listening ? 'Stop captions' : 'Start tab captions';
    document.body.classList.toggle('is-listening', listening);
    const steps = $('steps').children;
    for (let i = 0; i < steps.length; i++) steps[i].classList.remove('active', 'done', 'warn');
    if (listening) {
      for (let i = 0; i < steps.length; i++) steps[i].classList.add('done');
    } else if (starting) {
      steps[0].classList.add('done');
      steps[1].classList.add('active');
      steps[2].classList.add('active');
    } else {
      steps[0].classList.add('active');
    }
    if (listening) setHint('Listening to tab audio — click “Stop captions” when finished (or click “Stop sharing” in the Chrome bar)');
    else if (starting) setHint('Choose the tab to share in the Chrome dialog and tick “Share tab audio”');
    else setHint('');
  }

  async function startCapture() {
    if (listening || starting) return;
    if (!isSourceModelReady()) { setMsg('No model for this source language yet — click “Download” next to the language menu or enable it in the Models dialog first', 'warn'); return; }
    if (vod && vod.active) stopVod(true);
    if (!workerReady) { setMsg('The model is still loading, please wait…', 'warn'); return; }
    if (!navigator.mediaDevices || !navigator.mediaDevices.getDisplayMedia) {
      setMsg('This browser does not support tab audio capture — use desktop Chrome or Edge', 'error');
      return;
    }
    setMsg('');
    starting = true; updateControls();
    let ctx = null, stream = null;
    try {
      // Create the AudioContext synchronously inside the click gesture so it is allowed to start.
      ctx = new AudioContext();
      try {
        stream = await navigator.mediaDevices.getDisplayMedia({
          video: true,          // Chrome requires a video request to offer tab audio; the video track is stopped right away
          audio: true,
          preferCurrentTab: true,
          systemAudio: 'include',
        });
      } catch (e) {
        if (!e || e.name !== 'NotAllowedError') setMsg('Tab sharing failed: ' + (e && e.message ? e.message : e), 'error');
        try { ctx.close(); } catch (e2) {}
        return;
      }
      const track = stream.getAudioTracks()[0];
      stream.getVideoTracks().forEach((t) => t.stop());
      if (!track) {
        stream.getTracks().forEach((t) => t.stop());
        ctx.close();
        setMsg('No audio was shared — click “Start tab captions” again and tick “Share tab audio” in the dialog', 'error');
        return;
      }
      await ctx.audioWorklet.addModule('/pcm-worklet.js');
      const source = ctx.createMediaStreamSource(new MediaStream([track]));
      const node = new AudioWorkletNode(ctx, 'pcm16k', {
        numberOfInputs: 1, numberOfOutputs: 1,
        channelCount: 1, channelCountMode: 'explicit', channelInterpretation: 'speakers',
      });
      const silent = ctx.createGain();
      silent.gain.value = 0;
      source.connect(node);
      node.connect(silent);
      silent.connect(ctx.destination);
      if (ctx.state === 'suspended') await ctx.resume();
      node.port.onmessage = (ev) => {
        if (!listening) return;
        sendAudio(ev.data);
      };
      capture = { stream: stream, ctx: ctx, source: source, node: node, silent: silent, track: track };
      track.addEventListener('ended', () => { if (listening) stopListening(); });
      beginSession();
    } catch (e) {
      if (stream) stream.getTracks().forEach((t) => t.stop());
      if (ctx) { try { ctx.close(); } catch (e2) {} }
      capture = null;
      setMsg('Could not capture audio: ' + (e && e.message ? e.message : e), 'error');
    } finally {
      starting = false;
      updateControls();
    }
  }

  function beginSession() {
    clearTimeout(partialTimer); partialTimer = 0;
    if (partialAbort) { partialAbort.abort(); partialAbort = null; }
    liveSeq++; live = null; finals = []; history = []; translateErrors = 0;
    partialFailCount = 0; partialBackoffUntil = 0;
    clearTimeout(expireTimer); expireTimer = 0;
    perfStat.hidden = true; perfStat.textContent = ''; perfStat.classList.remove('warn');
    detectedLang.hidden = true; detectedLang.textContent = '';
    sendStartMessage();
    listening = true;
    meterExpectSound = true;
    updateControls();
    meterReset();
    renderSubs(); renderTranscript();
  }

  function stopListening() {
    if (!listening) return;
    listening = false;
    if (fileFeed) { clearInterval(fileFeed.timer); fileFeed = null; }
    if (capture) {
      const c = capture; capture = null;
      try { c.node.port.onmessage = null; c.track.stop(); c.stream.getTracks().forEach((t) => t.stop()); } catch (e) {}
      try { c.ctx.close(); } catch (e) {}
    }
    sendAsr({ type: 'stop' });
    updateControls();
    meterReset();
    renderSubs();
  }

  // ---------- "test with an audio file": feeds decoded 16 kHz audio at real-time pace, same pipeline ----------
  async function startFileTest(file) {
    if (starting) return;
    if (!isSourceModelReady()) { setMsg('No model for this source language yet — click “Download” next to the language menu first', 'warn'); return; }
    setContentType('local-file');
    if (listening) stopListening();
    if (!workerReady) { setMsg('The model is still loading, please wait…', 'warn'); return; }
    setMsg('');
    try {
      const ab = await file.arrayBuffer();
      const dec = new AudioContext();
      let buf;
      try { buf = await dec.decodeAudioData(ab); } finally { try { dec.close(); } catch (e) {} }
      const off = new OfflineAudioContext(1, Math.max(1, Math.ceil(buf.duration * 16000)), 16000);
      const src = off.createBufferSource(); src.buffer = buf; src.connect(off.destination); src.start();
      const rendered = await off.startRendering();
      const pcm = rendered.getChannelData(0).slice();
      beginSession();
      meterExpectSound = false;
      meterReset();
      const STEP = 640;
      let pos = 0;
      const timer = setInterval(() => {
        if (!listening) { clearInterval(timer); return; }
        if (pos >= pcm.length) { clearInterval(timer); fileFeed = null; stopListening(); return; }
        const x = pcm.slice(pos, Math.min(pos + STEP, pcm.length));
        pos += STEP;
        sendAudio(x);
      }, 40);
      fileFeed = { timer: timer };
      setHint('Testing with audio file “' + file.name + '” (fed into the model in real time like a live stream)');
    } catch (e) {
      setMsg('Could not read audio file: ' + (e && e.message ? e.message : e), 'error');
    }
  }

  // ---------- source parsing + embedded player ----------
  const YT_ID = /^[A-Za-z0-9_-]{11}$/;
  function parseSource(raw) {
    let s = String(raw || '').trim();
    if (!s) return null;
    if (!/^https?:\/\//i.test(s)) s = 'https://' + s;
    let u; try { u = new URL(s); } catch (e) { return null; }
    const host = u.hostname.toLowerCase().replace(/^(www\.|m\.|music\.)/, '');
    if (host === 'youtu.be') {
      const id = u.pathname.split('/').filter(Boolean)[0] || '';
      return YT_ID.test(id) ? { kind: 'youtube', id: id, contentType: 'youtube-video' } : null;
    }
    if (host === 'youtube.com' || host === 'youtube-nocookie.com') {
      let id = u.searchParams.get('v') || '';
      const isLivePath = /^\/live\//.test(u.pathname);
      if (!YT_ID.test(id)) {
        const m = u.pathname.match(/^\/(?:live|shorts|embed|v)\/([A-Za-z0-9_-]{11})/);
        id = m ? m[1] : '';
      }
      return YT_ID.test(id) ? { kind: 'youtube', id: id, contentType: isLivePath ? 'youtube-stream' : 'youtube-video' } : null;
    }
    if (host === 'twitch.tv') {
      const parts = u.pathname.split('/').filter(Boolean).map((x) => x.toLowerCase());
      if (parts[0] === 'videos' && /^\d{5,}$/.test(parts[1] || '')) return { kind: 'twitch-video', id: parts[1], contentType: 'twitch-video' };
      const reserved = ['directory', 'downloads', 'settings', 'search', 'following', 'inventory', 'wallet', 'turbo', 'popout', 'moderator', 'store'];
      if (parts[0] && reserved.indexOf(parts[0]) < 0 && /^[a-z0-9_]{2,30}$/.test(parts[0])) return { kind: 'twitch-channel', id: parts[0], contentType: 'twitch-stream' };
      return null;
    }
    if (host === 'player.twitch.tv') {
      const ch = (u.searchParams.get('channel') || '').toLowerCase();
      if (/^[a-z0-9_]{2,30}$/.test(ch)) return { kind: 'twitch-channel', id: ch, contentType: 'twitch-stream' };
      const v = u.searchParams.get('video') || '';
      if (/^\d{5,}$/.test(v)) return { kind: 'twitch-video', id: v, contentType: 'twitch-video' };
    }
    return null;
  }

  function embedUrl(src) {
    const parent = location.hostname || 'localhost';
    if (src.kind === 'youtube') return 'https://www.youtube-nocookie.com/embed/' + src.id + '?autoplay=1&rel=0';
    if (src.kind === 'twitch-channel') return 'https://player.twitch.tv/?channel=' + encodeURIComponent(src.id) + '&parent=' + encodeURIComponent(parent) + '&autoplay=true';
    return 'https://player.twitch.tv/?video=' + encodeURIComponent(src.id) + '&parent=' + encodeURIComponent(parent) + '&autoplay=true';
  }
  function siteUrl(src) {
    if (src.kind === 'youtube') return 'https://www.youtube.com/watch?v=' + src.id;
    if (src.kind === 'twitch-channel') return 'https://www.twitch.tv/' + src.id;
    return 'https://www.twitch.tv/videos/' + src.id;
  }

  function updateUrlClear() {
    if (!clearUrlBtn) return;
    const hasPlayer = !!currentSource || (vod && vod.active) || !localVideo.hidden;
    clearUrlBtn.hidden = !urlInput.value && !hasPlayer;
  }

  function clearUrlField() {
    urlInput.value = '';
    urlError.hidden = true;
    urlError.textContent = '';
    try { localStorage.removeItem('tas.url'); } catch (e) {}
    currentSource = null;
    if (vod && vod.active) {
      stopVod(true);
    } else {
      localVideo.pause();
      localVideo.hidden = true;
    }
    frame.hidden = true;
    frame.removeAttribute('src');
    placeholder.hidden = false;
    siteLink.hidden = true;
    siteLink.removeAttribute('href');
    clearCaptions();
    detectedLang.hidden = true;
    detectedLang.textContent = '';
    setMsg('');
    setContentType('none');
    updateUrlClear();
    urlInput.focus();
  }

  function loadSource(raw, opts) {
    if (vod && vod.active) stopVod(true);
    const src = parseSource(raw);
    if (!src) {
      urlError.hidden = false;
      urlError.textContent = 'Invalid link — supports YouTube (watch / live / youtu.be / shorts) and Twitch (channel / video) links · if embedding is blocked, open it in a real tab and share that tab instead';
      return false;
    }
    urlError.hidden = true;
    currentSource = src;
    setContentType(src.contentType);
    frame.hidden = false;
    placeholder.hidden = true;
    frame.src = embedUrl(src);
    siteLink.hidden = false;
    siteLink.href = siteUrl(src);
    if (!opts || opts.remember !== false) {
      urlInput.value = raw.trim();
      try { localStorage.setItem('tas.url', raw.trim()); } catch (e) {}
    }
    updateUrlClear();
    return true;
  }

  // ---------- layout modes: subtitle-only, narrow auto-collapse, fullscreen ----------
  function videoVisibleNow() {
    if (subOnly) return false;
    if (narrowMq.matches && !narrowVideo) return false;
    return true;
  }

  function updateFsLabels() {
    const fsEl = document.fullscreenElement;
    const on = !!fsEl || !!fauxFsEl;
    $('fsBtn2').textContent = on ? 'Exit fullscreen' : 'Fullscreen (F)';
    $('fsBtn2').classList.toggle('on', on);
    $('fsExitBtn').hidden = !(fsEl === transcriptCard || fauxFsEl === transcriptCard);
  }

  // ---------- collapsible transcript drawer + info popover ----------
  function setDrawerOpen(open) {
    drawerOpen = !!open;
    transcriptCard.hidden = !drawerOpen;
    historyBtn.setAttribute('aria-expanded', drawerOpen ? 'true' : 'false');
    historyBtn.textContent = drawerOpen ? 'Transcript ▴' : 'Transcript ▾';
    historyBtn.classList.toggle('on', drawerOpen);
    if (drawerOpen && autoScroll) trList.scrollTop = trList.scrollHeight;
  }

  function setInfoOpen(open) {
    infoOpen = !!open;
    infoPop.hidden = !infoOpen;
    infoBtn.setAttribute('aria-expanded', infoOpen ? 'true' : 'false');
    infoBtn.classList.toggle('on', infoOpen);
  }

  function updateModeButtons() {
    $('pipBtn').textContent = pipWin ? 'Close floating' : 'Float';
    $('pipBtn').classList.toggle('on', !!pipWin);
    const vis = videoVisibleNow();
    const theaterBtn = $('theaterBtn');
    theaterBtn.textContent = 'Subtitles only';
    theaterBtn.title = vis ? 'Hide video (subtitles only)' : 'Show video';
    theaterBtn.classList.toggle('on', !vis);
    theaterBtn.setAttribute('aria-pressed', vis ? 'false' : 'true');
    updateFsLabels();
  }

  function applyLayout() {
    document.body.classList.toggle('sub-only', subOnly);
    document.body.classList.toggle('narrow-video', narrowVideo);
    try {
      localStorage.setItem('tas.subOnly', subOnly ? '1' : '0');
      localStorage.setItem('tas.narrowVideo', narrowVideo ? '1' : '0');
    } catch (e) {}
    updateModeButtons();
  }

  function toggleVideo() {
    if (videoVisibleNow()) {
      // hide the video (subtitle-only mode)
      subOnly = true;
      narrowVideo = false;
    } else {
      // show the video; on narrow screens remember the user explicitly wants it visible here
      subOnly = false;
      if (narrowMq.matches) narrowVideo = true;
    }
    applyLayout();
    if (!videoVisibleNow()) setDrawerOpen(true);
  }

  function nativeFullscreenAllowed() {
    // Brave can block the Fullscreen API through its permissions policy; calling it anyway logs
    // "[Violation] Permissions policy violation: fullscreen is not allowed in this document."
    // Even when the JS policy object still reports the feature as allowed, so skip the native call in Brave
    // entirely and use the CSS fixed-overlay fullscreen fallback (no console noise, same behaviour).
    try {
      if (navigator.brave && typeof navigator.brave.isBrave === 'function') return false;
    } catch (e) {}
    try {
      const pp = document.permissionsPolicy || document.featurePolicy;
      if (pp && typeof pp.allowsFeature === 'function') return pp.allowsFeature('fullscreen');
    } catch (e) {}
    return true;
  }

  function blurEmbedFocus() {
    // If the embedded YouTube/Twitch iframe had keyboard focus, key events (Esc / F) stayed inside the
    // cross-origin iframe and never reached the page — move focus back so Esc and F work right away.
    try { if (document.activeElement === frame) frame.blur(); } catch (e) {}
  }

  function exitFauxFullscreen() {
    if (!fauxFsEl) return;
    const el = fauxFsEl;
    fauxFsEl = null;
    appFsActive = false;
    el.classList.remove('faux-fullscreen');
    document.body.classList.remove('faux-fs');
    updateFsLabels();
    requestAnimationFrame(() => { applySubPos(); requestAnimationFrame(applySubPos); });
  }

  function enterFauxFullscreen(target) {
    if (fauxFsEl) fauxFsEl.classList.remove('faux-fullscreen');
    fauxFsEl = target;
    appFsActive = true;
    target.classList.add('faux-fullscreen');
    document.body.classList.add('faux-fs');
    setMsg('');
    blurEmbedFocus();
    updateFsLabels();
    requestAnimationFrame(() => { applySubPos(); requestAnimationFrame(applySubPos); });
  }

  // Exiting fullscreen can restore a parent fullscreen element (e.g. an iframe opened fullscreen on top of
  // the fullscreen stage), so keep exiting until nothing is fullscreen anymore.
  function exitAllNativeFullscreen() {
    let guard = 0;
    const step = () => {
      const fsEl = document.fullscreenElement || document.webkitFullscreenElement;
      if (!fsEl || guard++ > 4) return;
      try {
        if (document.exitFullscreen) {
          const p = document.exitFullscreen();
          if (p && typeof p.then === 'function') p.then(step).catch(() => {});
          else step();
        } else if (document.webkitExitFullscreen) {
          document.webkitExitFullscreen();
          step();
        }
      } catch (e) {}
    };
    step();
  }

  function toggleFullscreen() {
    if (document.fullscreenElement || document.webkitFullscreenElement) {
      exitAllNativeFullscreen();
      return;
    }
    if (fauxFsEl) { exitFauxFullscreen(); return; }
    // Narrow screens hide the video by default: if the user explicitly asks for fullscreen, show the video and fullscreen it.
    // Only subtitle-only mode (where the stage is intentionally hidden) fullscreens the subtitle board instead.
    if (!subOnly && narrowMq.matches && !narrowVideo) {
      narrowVideo = true;
      applyLayout();
    }
    const target = videoVisibleNow() ? stage : transcriptCard;
    if (target === transcriptCard) setDrawerOpen(true);
    // Brave (and some embedded contexts) can disable the Fullscreen API via permissions policy.
    // Use a CSS fixed-overlay fullscreen fallback in that case instead of failing.
    if (!nativeFullscreenAllowed()) { enterFauxFullscreen(target); return; }
    const fail = () => { enterFauxFullscreen(target); };
    try {
      if (typeof target.requestFullscreen === 'function') {
        const p = target.requestFullscreen();
        if (p && typeof p.then === 'function') p.then(() => {
          if (!document.fullscreenElement) enterFauxFullscreen(target);
          else blurEmbedFocus();
        }).catch(fail);
      } else if (typeof target.webkitRequestFullscreen === 'function') {
        target.webkitRequestFullscreen();
        blurEmbedFocus();
      } else {
        enterFauxFullscreen(target);
      }
    } catch (e) { fail(); }
  }

  // ---------- settings UI ----------
  function sendStartMessage() {
    const m = { type: 'start', lang: settings.from || 'ja' };
    if (isHighQualityMode()) m.beam = 6;
    sendAsr(m);
  }

  function applySettings() {
    optTranslate.checked = settings.translate;
    optShowJa.checked = settings.showJa;
    if ([...optFrom.options].some((o) => o.value === settings.from)) optFrom.value = settings.from;
    optTo.value = settings.to;
    optTo.disabled = !settings.translate;
    optSize.value = String(settings.size);
    sizeVal.textContent = settings.size + 'px';
    optBg.value = String(settings.bgAlpha);
    bgVal.textContent = settings.bgAlpha + '%';
    document.documentElement.style.setProperty('--sub-size', settings.size + 'px');
    document.documentElement.style.setProperty('--sub-bg-alpha', (settings.bgAlpha / 100).toFixed(2));
    saveSettings();
    updateModelAvailability();
  }

  function setSourceLanguages(langs, autoOk, catalog) {
    if (Array.isArray(catalog) && catalog.length) modelCatalog = catalog.slice();
    if (Array.isArray(langs)) availableSourceLangs = [...new Set(langs.map((x) => String(x)).filter((x) => x && x !== 'auto'))];
    autoAvailable = autoOk === true;
    if (!availableSourceLangs.length && !autoAvailable && !modelCatalog.length) return;
    const labelFor = (code) => code === 'auto' ? LANG_LABELS.auto : (LANG_LABELS[code] ? LANG_LABELS[code] + ' (' + code + ')' : code.toUpperCase());
    const missingCodes = [];
    for (const entry of modelCatalog) {
      for (const c of (entry.codes || [])) {
        if (!availableSourceLangs.includes(c) && !missingCodes.includes(c)) missingCodes.push(c);
      }
    }
    const nodes = [];
    if (autoAvailable) {
      const o = document.createElement('option');
      o.value = 'auto';
      o.textContent = LANG_LABELS.auto;
      nodes.push(o);
    }
    if (modelCatalog.length) {
      if (availableSourceLangs.length) {
        const g = document.createElement('optgroup');
        g.label = 'Available locally';
        for (const code of availableSourceLangs) {
          const o = document.createElement('option');
          o.value = code;
          o.textContent = labelFor(code);
          g.appendChild(o);
        }
        nodes.push(g);
      }
      if (missingCodes.length) {
        const g = document.createElement('optgroup');
        g.label = 'Not downloaded yet';
        for (const code of missingCodes) {
          const o = document.createElement('option');
          o.value = code;
          o.textContent = labelFor(code);
          g.appendChild(o);
        }
        nodes.push(g);
      }
    } else {
      for (const code of availableSourceLangs) {
        const o = document.createElement('option');
        o.value = code;
        o.textContent = labelFor(code);
        nodes.push(o);
      }
    }
    if (!nodes.length) return;
    const prev = settings.from;
    const allCodes = [...(autoAvailable ? ['auto'] : []), ...availableSourceLangs, ...missingCodes];
    optFrom.replaceChildren(...nodes);
    if (allCodes.includes(prev)) optFrom.value = prev;
    else {
      settings.from = allCodes.includes('ja') ? 'ja' : (availableSourceLangs[0] || allCodes[0] || 'ja');
      optFrom.value = settings.from;
      saveSettings();
    }
    updateModelAvailability();
  }

  async function onSourceChanged() {
    const next = optFrom.value;
    if (!next || next === settings.from) return;
    settings.from = next;
    applySettings();
    detectedLang.hidden = true; detectedLang.textContent = '';
    if (partialAbort) { partialAbort.abort(); partialAbort = null; }
    clearTimeout(partialTimer); partialTimer = 0;
    partialFailCount = 0; partialBackoffUntil = 0;
    if (live) { live.th = ''; live.settled = false; }
    if (!isSourceModelReady()) {
      if (listening) stopListening();
      if (vod && vod.active) {
        localVideo.pause();
        vod.epoch++; vod.queue = []; vod.loadingStart = null; vod.chunks.clear(); vod.trCache.clear();
        setVodStatus('Download the language model first', 'err');
        renderTranscript(); updateVodAtPlayback();
      } else {
        clearCaptions(); renderSubs(); renderTranscript();
      }
      setMsg('No model for this source language yet — click “Download” next to the language menu', 'warn');
      return;
    }
    if (vod && vod.active) { resetVodAll(); return; }
    clearCaptions();
    renderSubs(); renderTranscript();
    if (backend === 'rust') {
      if (listening) sendStartMessage();
    } else {
      if (settings.from === 'auto') { settings.from = 'ja'; applySettings(); }
      if (listening) stopListening();
      workerReady = false;
      if (worker) { try { worker.terminate(); } catch (e) {} worker = null; }
      updateControls();
      bootWasm(settings.from);
    }
  }

  // Switching Thai <-> English: captions already on screen are in the old language, so clear them and
  // re-translate the sentence that is currently being spoken.
  function onTargetChanged() {
    settings.to = TARGET_RE.test(optTo.value) ? optTo.value : 'th';
    applySettings();
    if (vod && vod.active) { resetVodAll(); return; }
    clearCaptions();
    if (partialAbort) { partialAbort.abort(); partialAbort = null; }
    clearTimeout(partialTimer); partialTimer = 0;
    partialFailCount = 0; partialBackoffUntil = 0;
    if (live) { live.th = ''; live.settled = false; }
    renderSubs(); renderTranscript();
    if (settings.translate && live) maybeTranslateLive();
  }

  function onSettingsChanged() {
    applySettings();
    if (settings.translate) {
      for (const f of finals) {
        if (!f.th && f.status !== 'pending') { f.status = 'pending'; translateFinal(f, 0); }
      }
      if (live) maybeTranslateLive();
    } else {
      clearTimeout(partialTimer); partialTimer = 0;
      if (partialAbort) { partialAbort.abort(); partialAbort = null; }
    }
    renderSubs(); renderTranscript();
  }

  // ---------- model manager modal (list / toggle / upload / delete) ----------
  function showModelsMsg(text, kind) {
    if (!modelsMsg) return;
    if (!text) { modelsMsg.hidden = true; modelsMsg.textContent = ''; modelsMsg.className = 'models-msg'; return; }
    modelsMsg.hidden = false;
    modelsMsg.textContent = text;
    modelsMsg.className = 'models-msg' + (kind === 'ok' ? ' ok' : kind === 'err' ? ' err' : '');
  }

  function syncModelsPayload(data) {
    if (data && (Array.isArray(data.langs) || Array.isArray(data.catalog))) {
      setSourceLanguages(data.langs, data.auto === true, data.catalog);
      applySettings();
    }
  }

  async function downloadMissingModel() {
    if (downloadInProgress) return;
    const lang = settings.from || 'ja';
    const file = pickModelFileFor(lang);
    if (!file) {
      setMsg('No model file for ' + (LANG_LABELS[lang] || lang) + ' in the upstream catalog', 'warn');
      return;
    }
    downloadInProgress = true;
    updateModelAvailability();
    setMsg('');
    try {
      const res = await fetch('/api/models/download', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ file: file }),
      });
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      syncModelsPayload(data);
      if (modelsModal && !modelsModal.hidden) renderModels(data);
      if (vod && vod.active && isSourceModelReady()) {
        setVodStatus('Ready');
        resetVodAll();
      }
      setMsg('Downloaded model ' + file + ' — ' + (LANG_LABELS[lang] || lang) + ' is ready');
    } catch (e) {
      setMsg('Model download failed: ' + (e && e.message ? e.message : e), 'error');
    } finally {
      downloadInProgress = false;
      updateModelAvailability();
    }
  }

  function renderModels(data) {
    if (!modelsList) return;
    const list = (data && Array.isArray(data.models)) ? data.models : [];
    const cnt = $('mAsrCount');
    if (cnt) cnt.textContent = list.length ? '(' + list.length + ')' : '';
    if (!list.length) {
      const d = document.createElement('div');
      d.className = 'tmodel-empty';
      d.textContent = 'No TinyASR model files in public/models/ yet';
      modelsList.replaceChildren(d);
      return;
    }
    const frag = document.createDocumentFragment();
    for (const m of list) {
      // Same card language as the translation model rows: name + badge + note + action pills.
      const row = document.createElement('div');
      row.className = 'tmodel-row asr-row';
      const info = document.createElement('span');
      info.className = 'tmodel-info';
      const top = document.createElement('span');
      top.className = 'tmodel-top';
      const name = document.createElement('span');
      name.className = 'tmodel-name';
      name.textContent = m.file;
      name.title = m.file;
      const badge = document.createElement('span');
      badge.className = 'tmodel-mode' + (m.enabled ? ' on' : ' off');
      badge.textContent = m.enabled ? 'Enabled' : 'Disabled';
      top.appendChild(name); top.appendChild(badge);
      info.appendChild(top);
      const note = document.createElement('span');
      note.className = 'tmodel-note';
      const primary = (m.primary_langs && m.primary_langs.length ? m.primary_langs : (m.langs || [])).map((c) => (LANG_LABELS[c] || c.toUpperCase()) + ' (' + c + ')').join(', ');
      const mb = (Number(m.size || 0) / 1048576).toFixed(1);
      note.textContent = (primary ? primary + ' · ' : '') + mb + ' MB';
      info.appendChild(note);
      const actions = document.createElement('span');
      actions.className = 'asr-actions';
      const toggle = document.createElement('button');
      toggle.type = 'button';
      toggle.className = 'tmodel-state';
      toggle.textContent = m.enabled ? 'Disable' : 'Enable';
      toggle.title = m.enabled ? 'Disable this model (re-enable anytime)' : 'Enable this model';
      toggle.setAttribute('aria-label', (m.enabled ? 'Disable ' : 'Enable ') + m.file);
      toggle.addEventListener('click', () => toggleModel(m.file, !m.enabled, toggle));
      const del = document.createElement('button');
      del.type = 'button';
      del.className = 'tmodel-state asr-del';
      del.textContent = 'Delete';
      del.title = 'Delete the model file from this machine';
      del.addEventListener('click', () => deleteModel(m.file));
      actions.appendChild(toggle); actions.appendChild(del);
      row.appendChild(info); row.appendChild(actions);
      frag.appendChild(row);
    }
    modelsList.replaceChildren(frag);
  }

  async function loadModels() {
    showModelsMsg('');
    try {
      const res = await fetch('/api/models');
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      renderModels(data);
      syncModelsPayload(data);
    } catch (e) {
      const d = document.createElement('div');
      d.className = 'tmodel-empty';
      d.textContent = 'Could not load models: ' + (e && e.message ? e.message : e) + ' (requires Rust backend)';
      modelsList.replaceChildren(d);
      showModelsMsg('Could not load model list', 'err');
    }
  }

  async function toggleModel(file, enabled, button) {
    if (button) button.disabled = true;
    try {
      const res = await fetch('/api/models/toggle', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ file: file, enabled: !!enabled }),
      });
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      renderModels(data);
      syncModelsPayload(data);
      showModelsMsg((enabled ? 'Enabled ' : 'Disabled ') + file, 'ok');
    } catch (e) {
      if (button) button.disabled = false;
      showModelsMsg('Could not change state: ' + (e && e.message ? e.message : e), 'err');
    }
  }

  async function deleteModel(file) {
    if (!window.confirm('Delete model file ' + file + ' from this machine?')) return;
    try {
      const res = await fetch('/api/models/delete', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ file: file }),
      });
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      renderModels(data);
      syncModelsPayload(data);
      showModelsMsg('Deleted ' + file, 'ok');
    } catch (e) {
      showModelsMsg('Delete failed: ' + (e && e.message ? e.message : e), 'err');
    }
  }

  async function uploadModel(file) {
    if (!file) return;
    const lname = String(file.name || '').toLowerCase();
    if (!lname.endsWith('.tzf') && !lname.endsWith('.tzf.gz')) {
      showModelsMsg('Only .tzf or .tzf.gz model files are supported', 'err');
      return;
    }
    const mb = (file.size / 1048576).toFixed(1);
    showModelsMsg('Uploading ' + file.name + ' (' + mb + ' MB)…');
    if (modelFileIn) modelFileIn.disabled = true;
    try {
      const res = await fetch('/api/models/upload?name=' + encodeURIComponent(file.name), {
        method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: file,
      });
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      renderModels(data);
      syncModelsPayload(data);
      const loaded = (data.loaded_langs || []).map((c) => LANG_LABELS[c] || c).join(', ');
      showModelsMsg('Model added: ' + data.file + (loaded ? ' (' + loaded + ')' : ''), 'ok');
    } catch (e) {
      showModelsMsg('Upload failed: ' + (e && e.message ? e.message : e), 'err');
    } finally {
      if (modelFileIn) modelFileIn.disabled = false;
    }
  }

  function openModelsModal() {
    if (!modelsModal) return;
    modelsModal.hidden = false;
    const hint = $('cMeterHint');
    if (hint) hint.hidden = true;
    showModelsMsg('');
    loadModels();
    loadCustomModels();
  }
  function closeModelsModal() {
    if (!modelsModal) return;
    modelsModal.hidden = true;
    showModelsMsg('');
    showCustomMsg('');
  }

  // ---------- translation model picker (ready models on this machine) ----------
  let selectingModel = false;
  function showCustomMsg(text, kind) {
    const el = $('cMsg');
    if (!el) return;
    if (!text) { el.hidden = true; el.textContent = ''; el.className = 'models-msg'; return; }
    el.hidden = false;
    el.textContent = text;
    el.className = 'models-msg' + (kind === 'err' ? ' err' : kind === 'ok' ? ' ok' : '');
  }

  function modelMeter(label, value, kind, title) {
    const wrap = document.createElement('span');
    wrap.className = 'tmeter';
    wrap.title = title;
    const lab = document.createElement('span');
    lab.className = 'tmeter-label';
    lab.textContent = label;
    const segs = document.createElement('span');
    segs.className = 'tmeter-segs ' + kind;
    const n = Math.max(1, Math.min(5, Number(value) || 0));
    for (let i = 1; i <= 5; i++) {
      const seg = document.createElement('span');
      seg.className = 'tmeter-seg' + (i <= n ? ' on' : '') + (kind === 'res' ? ' r' + i : '');
      segs.appendChild(seg);
    }
    const val = document.createElement('span');
    val.className = 'tmeter-val';
    val.textContent = n + '/5';
    wrap.appendChild(lab); wrap.appendChild(segs); wrap.appendChild(val);
    return wrap;
  }

  const METER_TEXT = { 1: 'Very low', 2: 'Low', 3: 'Medium', 4: 'High', 5: 'Very high' };
  const SPEED_TEXT = { 1: 'Slowest', 2: 'Slow', 3: 'Medium', 4: 'Fast', 5: 'Fastest' };
  const QUALITY_TEXT = { 1: 'Basic', 2: 'Fair', 3: 'Good', 4: 'High', 5: 'Best' };

  // Measured ja→th result shown on models that were benchmarked (replaces the estimate meters).
  function buildBenchmarkStrip(b) {
    const pair = b.pair || 'ja→th';
    const chrf = Number(b.chrf);
    const med = Number(b.median_ms);
    const p95 = Number(b.p95_ms);
    const lines = Number(b.lines) || 0;
    const total = Number(b.total_sec);
    const fmtSec = (ms) => Number.isFinite(ms) ? (ms / 1000).toFixed(2) + ' s/line' : '—';
    const wrap = document.createElement('span');
    wrap.className = 'tmodel-bench';
    wrap.title = 'Tested ' + pair + ': chrF-6 ' + (Number.isFinite(chrf) ? chrf.toFixed(1) : '—')
      + ' against a Google Translate reference on ' + lines + ' ASR lines (higher is better); median '
      + (Number.isFinite(med) ? (med / 1000).toFixed(2) : '—') + ' s/line, p95 '
      + (Number.isFinite(p95) ? (p95 / 1000).toFixed(2) : '—') + ' s'
      + (Number.isFinite(total) ? ', ' + total.toFixed(1) + ' s total for 10 one-minute chunks' : '') + '.';
    const tag = document.createElement('span');
    tag.className = 'tbench-tag';
    tag.textContent = 'Tested ' + pair;
    const score = document.createElement('span');
    score.className = 'tbench-score';
    score.textContent = 'chrF ' + (Number.isFinite(chrf) ? chrf.toFixed(1) : '—');
    const speed = document.createElement('span');
    speed.className = 'tbench-speed';
    speed.textContent = fmtSec(med);
    const vals = document.createElement('span');
    vals.className = 'tbench-vals';
    vals.appendChild(score); vals.appendChild(speed);
    wrap.appendChild(tag); wrap.appendChild(vals);
    return wrap;
  }

  function buildModelCard(m, opts) {
    opts = opts || {};
    const hero = !!opts.hero;
    const row = document.createElement(hero ? 'div' : 'button');
    if (!hero) row.type = 'button';
    row.className = 'tmodel-row' + (hero ? ' hero' : '');
    if (hero) row.setAttribute('aria-current', 'true');
    else {
      row.setAttribute('role', 'option');
      row.setAttribute('aria-selected', 'false');
    }
    row.dataset.id = m.id;
    const info = document.createElement('span');
    info.className = 'tmodel-info';
    const top = document.createElement('span');
    top.className = 'tmodel-top';
    if (opts.rank != null) {
      const rank = document.createElement('span');
      rank.className = 'tmodel-rank';
      rank.textContent = '#' + opts.rank;
      rank.title = 'Ranked by test score when available, then speed, then local resource use';
      top.appendChild(rank);
    }
    const name = document.createElement('span');
    name.className = 'tmodel-name';
    name.textContent = m.label || m.model || m.id;
    name.title = m.model || m.id;
    top.appendChild(name);
    if (m.mode) {
      const mode = document.createElement('span');
      mode.className = 'tmodel-mode';
      mode.textContent = m.mode;
      top.appendChild(mode);
    }
    info.appendChild(top);
    const note = document.createElement('span');
    note.className = 'tmodel-note';
    note.textContent = m.note || '';
    info.appendChild(note);
    const hasBench = !!m.benchmark;
    if (hasBench || m.quality || m.speed || m.resource) {
      const stats = document.createElement('span');
      stats.className = 'tmodel-stats';
      if (hasBench) stats.appendChild(buildBenchmarkStrip(m.benchmark));
      if (m.quality || m.speed || m.resource) {
        const meters = document.createElement('span');
        meters.className = 'tmodel-meters';
        const qTitle = hasBench
          ? 'Quality level from the measured ja→th benchmark: ' + (QUALITY_TEXT[m.quality] || m.quality)
          : 'Estimated translation quality: ' + (QUALITY_TEXT[m.quality] || m.quality);
        const sTitle = hasBench
          ? 'Speed level from the measured median latency: ' + (SPEED_TEXT[m.speed] || m.speed)
          : 'Estimated translation speed: ' + (SPEED_TEXT[m.speed] || m.speed);
        meters.appendChild(modelMeter('Quality', m.quality, 'qual', qTitle));
        meters.appendChild(modelMeter('Speed', m.speed, 'speed', sTitle));
        meters.appendChild(modelMeter('RAM', m.resource, 'res', 'Local resource use (RAM/VRAM): ' + (METER_TEXT[m.resource] || m.resource) + ' — green is lighter, red is heavier'));
        stats.appendChild(meters);
      }
      info.appendChild(stats);
    }
    const state = document.createElement('span');
    state.className = 'tmodel-state';
    state.textContent = hero ? 'Active' : 'Use';
    row.appendChild(info);
    row.appendChild(state);
    if (!hero && opts.onSelect) row.addEventListener('click', opts.onSelect);
    return row;
  }

  function renderReadyModels(data) {
    const list = $('cList');
    const cur = $('cCurrent');
    if (!list) return;
    const models = Array.isArray(data && data.models) ? data.models : [];
    const active = data.active || '';
    const activeModel = models.find((m) => m.id === active) || null;
    if (cur) {
      cur.replaceChildren();
      if (activeModel) {
        cur.appendChild(buildModelCard(activeModel, { hero: true }));
      } else {
        const d = document.createElement('div');
        d.className = 'tmodel-current-empty';
        d.textContent = data.active_label ? 'Active provider: ' + data.active_label : 'No active local translation model';
        cur.appendChild(d);
      }
    }
    const others = models.filter((m) => !activeModel || m.id !== activeModel.id);
    if (!others.length) {
      const empty = document.createElement('div');
      empty.className = 'tmodel-empty';
      empty.textContent = models.length
        ? 'No other translation models installed on this machine.'
        : 'No ready translation models found on this machine.';
      list.replaceChildren(empty);
      return;
    }
    const frag = document.createDocumentFragment();
    others.forEach((m, idx) => {
      const label = m.label || m.model || m.id;
      frag.appendChild(buildModelCard(m, { rank: idx + 1, onSelect: () => selectTranslationModel(m.id, label) }));
    });
    list.replaceChildren(frag);
  }

  async function loadCustomModels(keepMsg) {
    if (!keepMsg) showCustomMsg('');
    const list = $('cList');
    if (!list) return null;
    if (!keepMsg) {
      const loading = document.createElement('div');
      loading.className = 'tmodel-empty';
      loading.textContent = 'Loading ready models…';
      list.replaceChildren(loading);
    }
    try {
      const res = await fetch('/api/translation-models');
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      renderReadyModels(data);
      return data;
    } catch (e) {
      const err = document.createElement('div');
      err.className = 'tmodel-empty';
      err.textContent = 'Could not load models: ' + (e && e.message ? e.message : e);
      list.replaceChildren(err);
      showCustomMsg('Could not load ready models', 'err');
      return null;
    }
  }

  async function selectTranslationModel(id, label) {
    if (selectingModel) return;
    selectingModel = true;
    const list = $('cList');
    if (list) list.classList.add('busy');
    showCustomMsg('Switching to ' + label + '…', '');
    try {
      const res = await fetch('/api/translation-models/select', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: id }),
      });
      let data = null;
      try { data = await res.json(); } catch (e) {}
      if (!res.ok || !data) throw new Error((data && data.error) || ('HTTP ' + res.status));
      clearClientTrCache();
      await loadCustomModels(true);
      const w = data.warmup;
      if (w && w.ok === false) showCustomMsg('Selected ' + label + ', but the test translation failed: ' + (w.error || 'error'), 'err');
      else showCustomMsg('Using ' + label + (w && w.ms ? ' — ready in ' + (w.ms / 1000).toFixed(1) + ' s' : ' — ready'), 'ok');
    } catch (e) {
      showCustomMsg('Could not switch model: ' + (e && e.message ? e.message : e), 'err');
    } finally {
      selectingModel = false;
      if (list) list.classList.remove('busy');
    }
  }

  function bindUI() {
    $('openBtn').addEventListener('click', () => loadSource(urlInput.value));
    urlInput.addEventListener('input', updateUrlClear);
    clearUrlBtn.addEventListener('click', clearUrlField);
    urlInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') { e.preventDefault(); loadSource(urlInput.value); }
    });
    capBtn.addEventListener('click', () => { if (listening) stopListening(); else startCapture(); });
    $('fsBtn2').addEventListener('click', toggleFullscreen);
    $('fsExitBtn').addEventListener('click', toggleFullscreen);
    $('pipBtn').addEventListener('click', togglePip);
    $('theaterBtn').addEventListener('click', toggleVideo);
    $('clearBtn').addEventListener('click', clearCaptions);
    $('copyBtn').addEventListener('click', copyAll);
    $('autoScrollBtn').addEventListener('click', toggleAutoScroll);
    $('fileIn').addEventListener('change', (e) => {
      const f = e.target.files && e.target.files[0];
      e.target.value = '';
      if (f) startFileTest(f);
    });
    optTranslate.addEventListener('change', () => { settings.translate = optTranslate.checked; onSettingsChanged(); if (vod && vod.active) resetVodAll(); });
    optShowJa.addEventListener('change', () => { settings.showJa = optShowJa.checked; onSettingsChanged(); });
    optSize.addEventListener('input', () => { settings.size = Number(optSize.value) || 30; onSettingsChanged(); });
    optBg.addEventListener('input', () => {
      settings.bgAlpha = Math.max(0, Math.min(95, Number(optBg.value) || 0));
      onSettingsChanged();
    });
    optFrom.addEventListener('change', onSourceChanged);
    optTo.addEventListener('change', onTargetChanged);
    modelDownloadBtn.addEventListener('click', downloadMissingModel);
    modelsBtn.addEventListener('click', openModelsModal);
    const cMeterInfo = $('cMeterInfo'), cMeterHint = $('cMeterHint');
    if (cMeterInfo && cMeterHint) {
      cMeterInfo.addEventListener('click', () => {
        cMeterHint.hidden = !cMeterHint.hidden;
        cMeterInfo.classList.toggle('on', !cMeterHint.hidden);
        cMeterInfo.setAttribute('aria-expanded', cMeterHint.hidden ? 'false' : 'true');
      });
    }
    modelsClose.addEventListener('click', closeModelsModal);
    modelsModal.addEventListener('click', (e) => { if (e.target === modelsModal) closeModelsModal(); });
    modelFileIn.addEventListener('change', (e) => {
      const f = e.target.files && e.target.files[0];
      e.target.value = '';
      if (f) uploadModel(f);
    });
    vodFileIn.addEventListener('change', (e) => {
      const f = e.target.files && e.target.files[0];
      e.target.value = '';
      if (f) startVodFile(f);
    });
    localVideo.addEventListener('loadedmetadata', () => {
      if (!vod || !vod.active) return;
      vod.duration = isFinite(localVideo.duration) ? localVideo.duration : 0;
      updateVodAtPlayback();
      scheduleVodAround(localVideo.currentTime || 0, true);
    });
    localVideo.addEventListener('timeupdate', () => {
      if (!vod || !vod.active) return;
      updateVodAtPlayback();
      scheduleVodAround(localVideo.currentTime || 0, false);
    });
    localVideo.addEventListener('seeked', () => {
      if (!vod || !vod.active) return;
      updateVodAtPlayback();
      scheduleVodAround(localVideo.currentTime || 0, true);
    });
    localVideo.addEventListener('ended', () => { if (vod && vod.active) updateVodAtPlayback(); });
    document.addEventListener('fullscreenchange', () => {
      const fsEl = document.fullscreenElement;
      // The embedded YouTube / Twitch player requested fullscreen with its own (bottom-right) button.
      if (fsEl && fsEl === frame) {
        if (appFsActive) {
          // We were already fullscreen as the whole stage: pressing the player's own fullscreen button
          // again means "exit fullscreen" — leave fullscreen instead of promoting back in.
          appFsActive = false;
          if (fauxFsEl) exitFauxFullscreen();
          exitAllNativeFullscreen();
          return;
        }
        // Windowed -> hand fullscreen over to the whole stage so subtitles stay on top of the player
        // (native stage fullscreen, or the CSS fallback when native is unavailable).
        const promote = () => {
          if (!nativeFullscreenAllowed()) { enterFauxFullscreen(stage); return; }
          try {
            if (typeof stage.requestFullscreen === 'function') {
              const r = stage.requestFullscreen();
              if (r && typeof r.then === 'function') r.then(blurEmbedFocus).catch(() => enterFauxFullscreen(stage));
              else blurEmbedFocus();
            } else enterFauxFullscreen(stage);
          } catch (e) { enterFauxFullscreen(stage); }
        };
        try {
          const ex = document.exitFullscreen ? document.exitFullscreen() : null;
          if (ex && typeof ex.then === 'function') ex.then(promote).catch(promote); else promote();
        } catch (e) { promote(); }
        return;
      }
      if (fsEl === stage) appFsActive = true;
      // Keep the flag while the CSS fallback fullscreen is active (a trailing native fullscreenchange(null)
      // fires after the iframe request is handed over to the CSS overlay).
      else if (!fsEl && !fauxFsEl) appFsActive = false;
      document.body.classList.toggle('is-fullscreen', !!fsEl);
      updateFsLabels();
      requestAnimationFrame(() => { applySubPos(); requestAnimationFrame(applySubPos); });
    });
    $('resetSubPosBtn').addEventListener('click', resetSubPos);
    historyBtn.addEventListener('click', () => setDrawerOpen(!drawerOpen));
    infoBtn.addEventListener('click', (e) => { e.stopPropagation(); setInfoOpen(!infoOpen); });
    document.addEventListener('click', (e) => {
      if (infoOpen && !infoPop.contains(e.target) && e.target !== infoBtn) setInfoOpen(false);
    });
    bindSubDrag();
    // F = toggle fullscreen (skipped while typing in a field / select)
    document.addEventListener('keydown', (e) => {
      if (e.key !== 'f' && e.key !== 'F') return;
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      const t = e.target;
      if (t && (t.tagName === 'INPUT' || t.tagName === 'TEXTAREA' || t.tagName === 'SELECT' || t.isContentEditable)) return;
      e.preventDefault();
      toggleFullscreen();
    });
    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape' && e.key !== 'Esc') return;
      if (modelsModal && !modelsModal.hidden) {
        const hint = $('cMeterHint');
        if (hint && !hint.hidden) { hint.hidden = true; const bi = $('cMeterInfo'); if (bi) { bi.classList.remove('on'); bi.setAttribute('aria-expanded', 'false'); } return; }
        closeModelsModal();
        return;
      }
      if (infoOpen) setInfoOpen(false);
      if (fauxFsEl) { e.preventDefault(); exitFauxFullscreen(); return; }
      // Exit native fullscreen explicitly as well: some browsers/environments deliver Esc to the page
      // instead of handling it in browser chrome, and calling exitFullscreen() is harmless otherwise.
      if (document.fullscreenElement || document.webkitFullscreenElement) {
        e.preventDefault();
        exitAllNativeFullscreen();
      }
    }, true);
    if (narrowMq.addEventListener) narrowMq.addEventListener('change', () => applyLayout());
    else if (narrowMq.addListener) narrowMq.addListener(() => applyLayout());
  }

  // ---------- start ----------
  applyContentInfo();
  applySettings();
  bindUI();
  try {
    const last = localStorage.getItem('tas.url');
    if (last) { urlInput.value = last; loadSource(last, { remember: false }); }
  } catch (e) {}
  updateUrlClear();
  applyLayout();
  if (subOnly) setDrawerOpen(true);
  updateControls();
  meterReset();
  renderTranscript();
  boot();
})();
