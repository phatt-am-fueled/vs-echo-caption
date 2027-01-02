//! VS Echo Caption — native Rust server.
//!
//! - serves the browser UI from `public/`
//! - receives 16 kHz mono f32 audio from the browser over WebSocket (`/ws`)
//! - runs tinyasr natively on a dedicated thread (+ worker threads for its matrix steps) and emits the same
//!   `events` JSON the WASM worker produced (`partial` / `commit` / `replace` / `eou`)
//! - proxies ja -> th translation (`POST /api/translate`) with a warm keep-alive HTTP client and an LRU-ish cache
//!
//! Run: vs-echo-caption-server [--port 8787] [--host 127.0.0.1] [--public public] [--threads N] [--beam 4] [--open]

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, Query, Request, State};
use axum::http::{header, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::sync::{broadcast, mpsc, Mutex};
use tower_http::services::ServeDir;

use tinyasr::{lid, Event, Models, Options, Session, Word};

const DEFAULT_PORT: u16 = 8787;
const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_LANG: &str = "ja";
const CACHE_MAX: usize = 800;
/// Hard cap on queued live audio (samples at 16 kHz): 10 s. Beyond this the oldest-arriving chunks are dropped
/// instead of letting the queue (and the subtitle delay) grow without bound.
const MAX_PENDING_SAMPLES: usize = 16_000 * 10;

const CSP: &str = "default-src 'self'; script-src 'self' blob: 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob:; worker-src 'self' blob:; connect-src 'self' ws://localhost:* ws://127.0.0.1:*; frame-src https://www.youtube.com https://www.youtube-nocookie.com https://player.twitch.tv; base-uri 'none'; form-action 'none'";

struct Config {
    host: String,
    port: u16,
    public: String,
    threads: usize,
    beam: usize,
    lang: String,
    open: bool,
}

fn print_help() {
    println!(
        "vs-echo-caption-server — native Rust backend for TinyASR Live\n\n\
         USAGE: vs-echo-caption-server [OPTIONS]\n\n\
         OPTIONS:\n  \
         --port <PORT>      HTTP port (default 8787, env PORT)\n  \
         --host <HOST>      bind address (default 127.0.0.1, env HOST)\n  \
         --public <DIR>     static files + models directory (default public)\n  \
         --threads <N>      tinyasr worker threads (default: macOS performance cores, env TINYASR_THREADS)\n  \
         --beam <N>         full-context pass beam width (default 4, 1 = greedy fastest)\n  \
         --lang <CODE>      default recognition language (default ja)\n  \
         --open             open the browser after starting\n  \
         -h, --help         show this help"
    );
}

fn fast_cores() -> usize {
    if let Some(n) = std::env::var("TINYASR_THREADS").ok().and_then(|s| s.parse::<usize>().ok()) {
        return n.max(1);
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("sysctl").args(["-n", "hw.perflevel0.physicalcpu"]).output() {
            if let Ok(n) = String::from_utf8_lossy(&out.stdout).trim().parse::<usize>() {
                if n > 0 {
                    return n.min(6);
                }
            }
        }
    }
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(4)
}

fn parse_args() -> Config {
    let mut cfg = Config {
        host: std::env::var("HOST").unwrap_or_else(|_| DEFAULT_HOST.to_string()),
        port: std::env::var("PORT").ok().and_then(|s| s.parse().ok()).unwrap_or(DEFAULT_PORT),
        public: "public".to_string(),
        threads: fast_cores(),
        beam: std::env::var("TINYASR_BEAM").ok().and_then(|s| s.parse().ok()).unwrap_or(4).max(1),
        lang: DEFAULT_LANG.to_string(),
        open: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--open" => cfg.open = true,
            "--port" => {
                if let Some(v) = it.next().and_then(|v| v.parse().ok()) {
                    cfg.port = v;
                }
            }
            "--host" => {
                if let Some(v) = it.next() {
                    cfg.host = v;
                }
            }
            "--public" => {
                if let Some(v) = it.next() {
                    cfg.public = v;
                }
            }
            "--threads" => {
                if let Some(v) = it.next().and_then(|v| v.parse::<usize>().ok()) {
                    cfg.threads = v.max(1);
                }
            }
            "--beam" => {
                if let Some(v) = it.next().and_then(|v| v.parse::<usize>().ok()) {
                    cfg.beam = v.max(1);
                }
            }
            "--lang" => {
                if let Some(v) = it.next() {
                    cfg.lang = v;
                }
            }
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            other => {
                eprintln!("Unknown argument: {other} (see --help)");
                std::process::exit(2);
            }
        }
    }
    cfg
}

fn open_browser(url: &str) {
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).spawn();
    }
    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    }
    #[cfg(target_os = "windows")]
    {
        let _ = std::process::Command::new("cmd").args(["/C", "start", "", url]).spawn();
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        let _ = url;
    }
}

// ---------------------------------------------------------------------------
// ASR thread
// ---------------------------------------------------------------------------

enum AsrCmd {
    Start { lang: String, beam: Option<usize> },
    Audio(Vec<f32>, Instant),
    Stop,
}

fn join_words(ws: &[Word]) -> String {
    let mut s = String::new();
    for (i, w) in ws.iter().enumerate() {
        if w.text == "\n" || w.text == "\n\n" {
            s.push(' ');
            continue;
        }
        if i > 0 && !w.join {
            s.push(' ');
        }
        s.push_str(&w.text);
    }
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Live-session self-test fixture: 2.0 s of Japanese speech ("こんにちは、ようこそ配信へ。"), 16 kHz mono s16le.
/// Decoding it with a fresh session catches the rare degraded-process state (garbled text, ~2x word timestamps)
/// before a capture starts.
static SELFTEST_JA_S16: &[u8] = include_bytes!("selftest_ja.pcm");
const SELFTEST_END_MIN: f32 = 1.0;
const SELFTEST_END_MAX: f32 = 2.1;
const SELFTEST_ELAPSED_MAX: f32 = 2.15;

fn selftest_pcm() -> Vec<f32> {
    SELFTEST_JA_S16
        .chunks_exact(2)
        .map(|c| i16::from_le_bytes([c[0], c[1]]) as f32 / 32768.0)
        .collect()
}

/// Strip whitespace and punctuation before comparing the self-test recognition text.
fn selftest_norm(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_whitespace() && !"，、。．.!?！？…「」『』（）()・ー〜~,.".contains(*c))
        .collect()
}

/// Validate the words of the self-test pass: expected text and sane timestamps (the degraded state doubled
/// every word time, so a >2x end timestamp is the clearest signal).
fn check_selftest_words(words: &[Word]) -> Result<(String, f32, f32), String> {
    let (Some(first), Some(last)) = (words.first(), words.last()) else {
        return Err("no committed words".to_string());
    };
    let text = join_words(words);
    let norm = selftest_norm(&text);
    if !norm.contains("こんにちは") || !norm.contains("ようこそ") {
        return Err(format!("unexpected text {text:?}"));
    }
    for w in words {
        if !w.start.is_finite() || !w.end.is_finite() || w.start < 0.0 || w.end < w.start || w.end > SELFTEST_ELAPSED_MAX + 0.05 {
            return Err(format!("bad word timing {:.2}-{:.2}s for {:?}", w.start, w.end, w.text));
        }
    }
    if last.end < SELFTEST_END_MIN || last.end > SELFTEST_END_MAX {
        return Err(format!("last word ends at {:.2}s, expected {:.2}-{:.2}s", last.end, SELFTEST_END_MIN, SELFTEST_END_MAX));
    }
    Ok((text, first.start, last.end))
}

/// Run the embedded Japanese fixture through a fresh tinyasr session.
fn run_selftest(models: &Models, beam: usize) -> Result<(String, f32, f32, u128), String> {
    let t0 = Instant::now();
    let pcm = selftest_pcm();
    let opts = Options { beam: beam.clamp(1, 16), ..Options::default() };
    let mut s = Session::new(models, "ja", opts).map_err(|e| format!("session: {e}"))?;
    let mut words: Vec<Word> = Vec::new();
    for chunk in pcm.chunks(640) {
        for ev in s.push(chunk) {
            if let Event::Commit(ws) = ev {
                words.extend(ws);
            }
        }
    }
    for ev in s.finish() {
        if let Event::Commit(ws) = ev {
            words.extend(ws);
        }
    }
    let (text, first, last) = check_selftest_words(&words)?;
    Ok((text, first, last, t0.elapsed().as_millis()))
}

/// Guard a new capture session with the live self-test. When it fails, log and exit so Docker's restart
/// policy brings up a clean process instead of streaming garbled captions until someone restarts it by hand.
fn selftest_guard(entries: &[&'static ModelEntry], beam: usize, exit_on_fail: bool) -> bool {
    let Some(entry) = entries.iter().copied().find(|e| e.has_lang("ja")) else {
        return true;
    };
    match run_selftest(&entry.models, beam) {
        Ok((text, first, last, ms)) => {
            eprintln!("  ASR self-test ok ({ms} ms): {first:.2}-{last:.2}s {text}");
            true
        }
        Err(e) => {
            eprintln!("  ASR self-test FAILED: {e}");
            if exit_on_fail {
                eprintln!("  Exiting so the container restarts with a clean ASR process");
                let _ = std::io::Write::flush(&mut std::io::stderr());
                std::process::exit(1);
            }
            false
        }
    }
}

#[derive(Serialize)]
struct WordOut {
    text: String,
    start: f32,
    end: f32,
    #[serde(skip_serializing_if = "is_false")]
    join: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum EventOut {
    Commit { words: Vec<WordOut> },
    Replace { words: Vec<WordOut> },
    Partial { open: Vec<WordOut>, tail: Vec<WordOut> },
    Eou { at: f32, p: f32 },
}

fn words_out(ws: &[Word]) -> Vec<WordOut> {
    ws.iter()
        .map(|w| WordOut { text: w.text.clone(), start: w.start, end: w.end, join: w.join })
        .collect()
}

impl EventOut {
    fn from_event(e: &Event) -> EventOut {
        match e {
            Event::Commit(w) => EventOut::Commit { words: words_out(w) },
            Event::Replace(w) => EventOut::Replace { words: words_out(w) },
            Event::Partial { open, tail } => EventOut::Partial { open: words_out(open), tail: words_out(tail) },
            Event::Eou { at, p } => EventOut::Eou { at: *at, p: *p },
        }
    }
}

struct ModelEntry {
    file: String,
    langs: Vec<String>,
    models: Models,
}

type ModelRegistry = Arc<RwLock<Vec<&'static ModelEntry>>>;

#[derive(Serialize, Deserialize, Default, Clone)]
struct ModelsState {
    #[serde(default)]
    disabled: Vec<String>,
    #[serde(default)]
    meta: HashMap<String, Vec<String>>,
}

fn models_state_path(dir: &std::path::Path) -> PathBuf {
    dir.join(".models-state.json")
}

fn read_models_state(dir: &std::path::Path) -> ModelsState {
    std::fs::read_to_string(models_state_path(dir))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn write_models_state(dir: &std::path::Path, st: &ModelsState) -> Result<(), String> {
    let body = serde_json::to_string_pretty(st).map_err(|e| e.to_string())?;
    std::fs::write(models_state_path(dir), body).map_err(|e| format!("Failed to save model state: {e}"))
}

fn load_model_entry(path: &std::path::Path, file_label: &str, vad_path: &std::path::Path, threads: usize) -> Result<&'static ModelEntry, String> {
    let mut models = Models::load_file(path, vad_path).map_err(|e| format!("Failed to load model: {e}"))?;
    if threads > 1 {
        models.set_threads(threads);
    }
    let langs: Vec<String> = models.langs().into_iter().map(|s| s.to_string()).collect();
    if langs.is_empty() {
        return Err("Model has no languages".to_string());
    }
    Ok(Box::leak(Box::new(ModelEntry {
        file: file_label.to_string(),
        langs,
        models,
    })))
}

fn registry_snapshot(reg: &ModelRegistry) -> Vec<&'static ModelEntry> {
    reg.read().map(|g| g.clone()).unwrap_or_default()
}

fn primary_lang_codes(entries: &[&'static ModelEntry], default_lang: &str) -> Vec<String> {
    let mut langs: Vec<String> = Vec::new();
    let def = default_lang.trim().to_ascii_lowercase();
    if entries.iter().any(|m| m.has_lang(&def)) && !def.is_empty() {
        langs.push(def);
    }
    for entry in entries {
        for l in &entry.langs {
            let base = l.split('-').next().unwrap_or(l).to_ascii_lowercase();
            if !base.is_empty() && !langs.iter().any(|x| x == &base) {
                langs.push(base);
            }
        }
    }
    langs
}

impl ModelEntry {
    fn has_lang(&self, lang: &str) -> bool {
        let want = lang.trim().to_ascii_lowercase();
        if want.is_empty() {
            return false;
        }
        self.langs.iter().any(|l| {
            let l = l.to_ascii_lowercase();
            l == want || l.starts_with(&format!("{want}-"))
        })
    }
}

fn send_events(bus: &broadcast::Sender<String>, evs: &[Event], last: bool) {
    if evs.is_empty() && !last {
        return;
    }
    let out: Vec<EventOut> = evs.iter().map(EventOut::from_event).collect();
    let msg = if last {
        json!({ "type": "events", "ev": out, "final": true })
    } else {
        json!({ "type": "events", "ev": out })
    };
    let _ = bus.send(msg.to_string());
}

const DEFAULT_LIVE_MAX_OPEN: f64 = 8.0;

/// How long (seconds) a live open sentence may grow before a re-decode cuts it at the best word pause.
/// Override with VS_LIVE_MAX_OPEN (0 disables the extra cut; the built-in 20 s cap still applies) or the
/// UI Custom panel (runtime override, no restart).
fn live_max_open() -> f64 {
    if let Some(s) = SETTINGS.get() {
        if let Some(v) = s.read().unwrap().live_max_open {
            if v.is_finite() && v >= 0.0 {
                return v.min(60.0);
            }
        }
    }
    static V: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("VS_LIVE_MAX_OPEN")
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(|v| v.min(60.0))
            .unwrap_or(DEFAULT_LIVE_MAX_OPEN)
    })
}

fn asr_loop(
    models: ModelRegistry,
    lid_model: Option<Arc<lid::Model>>,
    mut rx: mpsc::UnboundedReceiver<AsrCmd>,
    bus: broadcast::Sender<String>,
    beam: usize,
    default_lang: String,
    pending: Arc<AtomicUsize>,
    dropped: Arc<AtomicU64>,
) {
    let clock0 = Instant::now();
    let mut session: Option<Session<'static>> = None;
    let mut last_stats = Instant::now() - Duration::from_millis(600);
    let mut auto_mode = false;
    let mut auto_beam = beam;
    let mut auto_buf: Vec<f32> = Vec::new();
    let mut auto_next_try: usize = 24_000; // first detection attempt after ~1.5 s of audio
    while let Some(cmd) = rx.blocking_recv() {
        match cmd {
            AsrCmd::Start { lang, beam: req_beam } => {
                session = None;
                auto_mode = false;
                auto_buf.clear();
                auto_next_try = 24_000;
                let session_beam = req_beam.unwrap_or(beam).clamp(1, 16);
                auto_beam = session_beam;
                let requested = if lang.trim().is_empty() { default_lang.clone() } else { lang };
                if requested.trim().eq_ignore_ascii_case("auto") {
                    if lid_model.is_some() {
                        auto_mode = true;
                        let _ = bus.send(json!({ "type": "detecting" }).to_string());
                    } else {
                        let _ = bus.send(json!({ "type": "error", "text": "Language detection model (tinylid.bin) is missing — choose the source language manually or run ./scripts/setup-assets.sh" }).to_string());
                    }
                } else {
                    let opts = Options {
                        clock: Some(Box::new(move || clock0.elapsed().as_secs_f64())),
                        beam: session_beam,
                        max_open: live_max_open(),
                        ..Options::default()
                    };
                    let snapshot = registry_snapshot(&models);
                    match snapshot.iter().copied().find(|m| m.has_lang(&requested)) {
                        Some(entry) => {
                            selftest_guard(&snapshot, session_beam, true);
                            match Session::new(&entry.models, &requested, opts) {
                                Ok(s) => {
                                    let l = s.lang().to_string();
                                    session = Some(s);
                                    let _ = bus.send(json!({ "type": "started", "lang": l }).to_string());
                                }
                                Err(e) => {
                                    let _ = bus.send(json!({ "type": "error", "text": e }).to_string());
                                }
                            }
                        }
                        None => {
                            let available: Vec<&str> = snapshot.iter().flat_map(|m| m.langs.iter().map(|s| s.as_str())).collect();
                            let _ = bus.send(json!({ "type": "error", "text": format!("No model for language {requested} (available: {})", available.join(", ")) }).to_string());
                        }
                    }
                }
            }
            AsrCmd::Audio(pcm, queued_at) => {
                let n = pcm.len();
                pending.fetch_sub(n, Ordering::Relaxed);
                let queue_ms = queued_at.elapsed().as_secs_f64() * 1000.0;
                let t0 = Instant::now();
                if auto_mode {
                    auto_buf.extend_from_slice(&pcm);
                    if auto_buf.len() >= auto_next_try {
                        auto_next_try = auto_buf.len() + 10_240; // try every ~0.64 s of new audio
                        if let Some(lidm) = lid_model.as_ref() {
                            let snapshot = registry_snapshot(&models);
                            let candidate_langs = primary_lang_codes(&snapshot, &default_lang);
                            let cands: Vec<&str> = candidate_langs.iter().map(|s| s.as_str()).collect();
                            if let Some((det, prob)) = lidm.detect(&auto_buf, &cands) {
                                // Accept early when confident, or after ~3.5 s of audio at the latest.
                                if prob >= 0.5 || auto_buf.len() >= 56_000 {
                                    let opts = Options {
                                        clock: Some(Box::new(move || clock0.elapsed().as_secs_f64())),
                                        beam: auto_beam,
                                        max_open: live_max_open(),
                                        ..Options::default()
                                    };
                                    match snapshot.iter().copied().find(|m| m.has_lang(&det)) {
                                        Some(entry) => {
                                            selftest_guard(&snapshot, auto_beam, true);
                                            match Session::new(&entry.models, &det, opts) {
                                                Ok(mut s) => {
                                                    let l = s.lang().to_string();
                                                    let _ = bus.send(json!({ "type": "started", "lang": l, "detected": true, "prob": prob }).to_string());
                                                    let evs = s.push(&auto_buf);
                                                    send_events(&bus, &evs, false);
                                                    session = Some(s);
                                                    auto_mode = false;
                                                    auto_buf.clear();
                                                }
                                                Err(e) => {
                                                    auto_mode = false;
                                                    auto_buf.clear();
                                                    let _ = bus.send(json!({ "type": "error", "text": e }).to_string());
                                                }
                                            }
                                        }
                                        None => {
                                            auto_mode = false;
                                            auto_buf.clear();
                                            let _ = bus.send(json!({ "type": "error", "text": format!("Detected language {det}, but no model supports it") }).to_string());
                                        }
                                    }
                                }
                            }
                        }
                    }
                } else if let Some(s) = session.as_mut() {
                    let evs = s.push(&pcm);
                    send_events(&bus, &evs, false);
                }
                let decode_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if last_stats.elapsed() >= Duration::from_millis(500) {
                    last_stats = Instant::now();
                    let pending_ms = (pending.load(Ordering::Relaxed) as f64 / 16.0).round() as u64;
                    let msg = json!({
                        "type": "stats",
                        "queue_ms": queue_ms.round() as u64,
                        "decode_ms": decode_ms.round() as u64,
                        "pending_ms": pending_ms,
                        "dropped": dropped.load(Ordering::Relaxed),
                    });
                    let _ = bus.send(msg.to_string());
                }
            }
            AsrCmd::Stop => {
                auto_mode = false;
                auto_buf.clear();
                if let Some(mut s) = session.take() {
                    let evs = s.finish();
                    send_events(&bus, &evs, true);
                }
                let _ = bus.send(json!({ "type": "stopped" }).to_string());
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Translation proxy (ja -> th via the free Google Translate web endpoint)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct TrCache {
    map: HashMap<String, String>,
    order: VecDeque<String>,
}

fn cache_get(c: &mut TrCache, key: &str) -> Option<String> {
    let hit = c.map.get(key).cloned()?;
    if let Some(pos) = c.order.iter().position(|x| x == key) {
        c.order.remove(pos);
    }
    c.order.push_back(key.to_string());
    Some(hit)
}

fn cache_put(c: &mut TrCache, key: String, val: String) {
    if c.map.insert(key.clone(), val).is_none() {
        c.order.push_back(key);
    }
    while c.order.len() > CACHE_MAX {
        if let Some(old) = c.order.pop_front() {
            c.map.remove(&old);
        }
    }
}

/// Runtime settings editable from the UI "Custom" panel. Every field is an optional override on
/// top of the environment defaults (`None` = use the env/default). Saved as JSON on disk so the
/// overrides survive container restarts; changing a field applies immediately, no rebuild needed.
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct Settings {
    translator: Option<String>,
    nmt_url: Option<String>,
    nmt_model: Option<String>,
    local_url: Option<String>,
    local_model: Option<String>,
    local_key: Option<String>,
    local_reasoning_effort: Option<String>,
    gemini_model: Option<String>,
    gemini_key: Option<String>,
    llm_instruction: Option<String>,
    live_max_open: Option<f64>,
    vod_audio_filter: Option<String>,
}

/// Current settings, shared by the HTTP handlers and the live ASR / VOD knobs (live_max_open, vod filter).
static SETTINGS: std::sync::OnceLock<Arc<RwLock<Settings>>> = std::sync::OnceLock::new();

fn clean_opt(v: Option<String>) -> Option<String> {
    v.map(|x| x.trim().to_string()).filter(|x| !x.is_empty())
}

fn is_http_url(s: &str) -> bool {
    (s.starts_with("http://") || s.starts_with("https://"))
        && s.len() <= 500
        && !s.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn normalize_translator_kind(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "local" | "ollama" | "lmstudio" | "openai" => "local",
        "nmt" | "nllb" => "nmt",
        "gemini" => "gemini",
        _ => "google",
    }
    .to_string()
}

impl Settings {
    /// Trim fields, reject invalid values, and normalize names before storing/applying.
    fn normalized(mut self) -> Result<Self, String> {
        self.translator = match clean_opt(self.translator) {
            Some(v) => match v.to_ascii_lowercase().as_str() {
                "nmt" | "nllb" => Some("nmt".to_string()),
                "local" | "ollama" | "lmstudio" | "openai" => Some("local".to_string()),
                "gemini" => Some("gemini".to_string()),
                "google" => Some("google".to_string()),
                _ => return Err(format!("unknown translation provider: {v}")),
            },
            None => None,
        };
        self.nmt_url = clean_opt(self.nmt_url);
        if let Some(u) = &self.nmt_url {
            if !is_http_url(u) {
                return Err("NMT URL must start with http:// or https://".to_string());
            }
        }
        self.nmt_model = clean_opt(self.nmt_model);
        if let Some(m) = &self.nmt_model {
            if m.len() > 100 || !m.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')) {
                return Err("NMT model name may only contain letters, digits, '-', '_' and '.'".to_string());
            }
        }
        self.local_url = clean_opt(self.local_url);
        if let Some(u) = &self.local_url {
            if !is_http_url(u) {
                return Err("LLM URL must start with http:// or https://".to_string());
            }
        }
        self.local_model = clean_opt(self.local_model);
        if let Some(m) = &self.local_model {
            if m.len() > 200 || m.chars().any(|c| c.is_control()) {
                return Err("invalid LLM model name".to_string());
            }
        }
        self.local_key = clean_opt(self.local_key);
        if self.local_key.as_ref().is_some_and(|k| k.len() > 500) {
            return Err("LLM API key is too long".to_string());
        }
        self.local_reasoning_effort = match clean_opt(self.local_reasoning_effort) {
            Some(v) => {
                let low = v.to_ascii_lowercase();
                if !matches!(low.as_str(), "none" | "low" | "medium" | "high") {
                    return Err("reasoning effort must be none, low, medium or high".to_string());
                }
                Some(low)
            }
            None => None,
        };
        self.gemini_model = clean_opt(self.gemini_model);
        if let Some(m) = &self.gemini_model {
            if m.len() > 100 || !m.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')) {
                return Err("invalid Gemini model name".to_string());
            }
        }
        self.gemini_key = clean_opt(self.gemini_key);
        if self.gemini_key.as_ref().is_some_and(|k| k.len() > 500) {
            return Err("Gemini API key is too long".to_string());
        }
        self.llm_instruction = clean_opt(self.llm_instruction);
        if let Some(t) = &self.llm_instruction {
            if t.chars().count() > 2000 {
                return Err("custom instruction is too long (max 2000 characters)".to_string());
            }
        }
        if let Some(v) = self.live_max_open {
            if !v.is_finite() || !(0.0..=60.0).contains(&v) {
                return Err("live max open must be between 0 and 60 seconds".to_string());
            }
        }
        // Empty string is meaningful here: it disables the VOD audio filter (override = no filter).
        self.vod_audio_filter = self.vod_audio_filter.map(|x| x.trim().to_string());
        if let Some(f) = &self.vod_audio_filter {
            if f.len() > 300 || f.chars().any(|c| c.is_control()) {
                return Err("VOD audio filter is too long or contains control characters".to_string());
            }
        }
        Ok(self)
    }

    fn to_json(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

fn settings_file_path() -> PathBuf {
    if let Ok(p) = std::env::var("VS_SETTINGS_FILE") {
        let p = p.trim();
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let container = PathBuf::from("/app/data");
    if container.is_dir() {
        return container.join("settings.json");
    }
    PathBuf::from("data/settings.json")
}

fn load_settings(path: &PathBuf) -> Settings {
    let Ok(txt) = std::fs::read_to_string(path) else { return Settings::default(); };
    match serde_json::from_str::<Settings>(&txt) {
        Ok(s) => match s.normalized() {
            Ok(s) => s,
            Err(e) => {
                eprintln!("Ignoring invalid settings file {}: {e}", path.display());
                Settings::default()
            }
        },
        Err(e) => {
            eprintln!("Ignoring unreadable settings file {}: {e}", path.display());
            Settings::default()
        }
    }
}

fn persist_settings(path: &PathBuf, s: &Settings) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
    }
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_string_pretty(s).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, body).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(())
}

/// Translation provider chosen at startup:
///   VS_TRANSLATOR=google (default) — free Google Translate web endpoints
///   VS_TRANSLATOR=local            — Ollama / LM Studio / any OpenAI-compatible chat server
///                                    (VS_LOCAL_URL, VS_LOCAL_MODEL, optional VS_LOCAL_API_KEY,
///                                     optional VS_LOCAL_REASONING_EFFORT e.g. "none" to disable thinking,
///                                     optional VS_LLM_INSTRUCTION appended to the system prompt)
///   VS_TRANSLATOR=nmt              — local NLLB-200 NMT service (nmt/nmt_server.py, VS_NMT_URL, optional VS_NMT_MODEL)
///   VS_TRANSLATOR=gemini           — Gemini API (GEMINI_API_KEY, VS_GEMINI_MODEL)
/// The UI Custom panel can override any of these at runtime (see Settings).
#[derive(Clone)]
struct TranslatorCfg {
    kind: String,
    local_url: String,
    local_model: String,
    local_key: Option<String>,
    local_reasoning_effort: Option<String>,
    nmt_url: String,
    nmt_model: String,
    gemini_key: String,
    gemini_model: String,
    llm_instruction: Option<String>,
}

impl TranslatorCfg {
    fn from_env() -> Self {
        let raw = std::env::var("VS_TRANSLATOR").unwrap_or_else(|_| "google".to_string());
        let kind = normalize_translator_kind(&raw);
        let local_url = std::env::var("VS_LOCAL_URL")
            .or_else(|_| std::env::var("VS_OLLAMA_URL"))
            .unwrap_or_else(|_| "http://127.0.0.1:11434/v1".to_string());
        let local_model = std::env::var("VS_LOCAL_MODEL")
            .or_else(|_| std::env::var("VS_OLLAMA_MODEL"))
            .unwrap_or_else(|_| "qwen2.5:3b".to_string());
        let local_key = std::env::var("VS_LOCAL_API_KEY").ok().filter(|s| !s.trim().is_empty());
        // OpenAI-compatible request field for reasoning models; on Ollama "none" turns thinking off
        // (Qwen3.5 otherwise spends seconds on chain-of-thought before the subtitle translation).
        let local_reasoning_effort = std::env::var("VS_LOCAL_REASONING_EFFORT")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let nmt_url = std::env::var("VS_NMT_URL").unwrap_or_else(|_| "http://127.0.0.1:8765/translate".to_string());
        let nmt_model = std::env::var("VS_NMT_MODEL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_default();
        let gemini_key = std::env::var("GEMINI_API_KEY")
            .or_else(|_| std::env::var("VS_GEMINI_API_KEY"))
            .unwrap_or_default();
        let gemini_model = std::env::var("VS_GEMINI_MODEL").unwrap_or_else(|_| "gemini-2.5-flash".to_string());
        let llm_instruction = std::env::var("VS_LLM_INSTRUCTION")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            kind,
            local_url,
            local_model,
            local_key,
            local_reasoning_effort,
            nmt_url,
            nmt_model,
            gemini_key,
            gemini_model,
            llm_instruction,
        }
    }

    fn resolved(s: &Settings) -> Self {
        let mut c = Self::from_env();
        c.apply(s);
        c
    }

    fn apply(&mut self, s: &Settings) {
        if let Some(v) = &s.translator {
            self.kind = v.clone();
        }
        if let Some(v) = &s.nmt_url {
            self.nmt_url = v.clone();
        }
        if let Some(v) = &s.nmt_model {
            self.nmt_model = v.clone();
        }
        if let Some(v) = &s.local_url {
            self.local_url = v.clone();
        }
        if let Some(v) = &s.local_model {
            self.local_model = v.clone();
        }
        if let Some(v) = &s.local_key {
            self.local_key = Some(v.clone());
        }
        if let Some(v) = &s.local_reasoning_effort {
            self.local_reasoning_effort = Some(v.clone());
        }
        if let Some(v) = &s.gemini_model {
            self.gemini_model = v.clone();
        }
        if let Some(v) = &s.gemini_key {
            self.gemini_key = v.clone();
        }
        if let Some(v) = &s.llm_instruction {
            self.llm_instruction = Some(v.clone());
        }
    }

    fn label(&self) -> String {
        match self.kind.as_str() {
            "local" => format!("local LLM ({}) at {}", self.local_model, self.local_url),
            "nmt" => {
                if self.nmt_model.is_empty() {
                    format!("local NMT at {}", self.nmt_url)
                } else {
                    format!("local NMT ({}) at {}", self.nmt_model, self.nmt_url)
                }
            }
            "gemini" => format!("gemini ({})", self.gemini_model),
            _ => "google".to_string(),
        }
    }
}

fn lang_name(code: &str) -> String {
    let base = code.split('-').next().unwrap_or(code).to_ascii_lowercase();
    let name = match base.as_str() {
        "auto" => "the detected source language",
        "ja" => "Japanese", "en" => "English", "th" => "Thai", "zh" => "Chinese", "ko" => "Korean",
        "es" => "Spanish", "fr" => "French", "de" => "German", "pt" => "Portuguese", "it" => "Italian",
        "vi" => "Vietnamese", "id" => "Indonesian", "ru" => "Russian", "ar" => "Arabic", "hi" => "Hindi",
        _ => return code.to_string(),
    };
    name.to_string()
}

fn llm_system_prompt(from: &str, to: &str, instruction: Option<&str>) -> String {
    let mut p = if from == "auto" {
        format!(
            "You are a professional subtitle translator. Translate the user's text into {}. Detect the source language yourself. Output only the translation, with no quotes, notes or explanations.",
            lang_name(to)
        )
    } else {
        format!(
            "You are a professional subtitle translator. Translate the user's text from {} to {}. Output only the translation, with no quotes, notes or explanations.",
            lang_name(from),
            lang_name(to)
        )
    };
    if let Some(extra) = instruction.map(str::trim).filter(|s| !s.is_empty()) {
        p.push_str(" Additional instruction: ");
        p.push_str(extra);
    }
    p
}

// Local models sometimes wrap answers in reasoning tags or quotes; keep only the translated text.
fn clean_llm_output(s: &str) -> String {
    let mut t = s.trim().to_string();
    let open_tag = concat!("<", "think>");
    let close_tag = concat!("<", "/think>");
    if let (Some(a), Some(b)) = (t.find(open_tag), t.find(close_tag)) {
        if b > a {
            t = t[b + close_tag.len()..].trim().to_string();
        }
    }
    t.trim().trim_matches('"').trim().to_string()
}

// Dedicated translation models expect their own prompt format (a generic "translate from X to Y"
// instruction makes plamo answer in English, and the HF Hy-MT3 GGUF template needs a bare instruction).
fn local_model_family(model: &str) -> &'static str {
    let m = model.to_ascii_lowercase();
    if m.contains("plamo-3-translate") {
        "plamo"
    } else if m.contains("hy-mt3") {
        "hy-mt3"
    } else {
        "generic"
    }
}

fn local_text_context(context: Option<&str>) -> Option<String> {
    context
        .map(|c| c.trim())
        .filter(|c| !c.is_empty())
        .map(|c| c.chars().take(400).collect::<String>())
}

fn local_chat_payload(cfg: &TranslatorCfg, text: &str, from: &str, to: &str, context: Option<&str>) -> Value {
    let model = cfg.local_model.trim();
    let family = local_model_family(model);
    let ctx = local_text_context(context);
    let messages = match family {
        "plamo" => {
            let mut sys = format!("[plamo-translate]\ntarget_lang={to}");
            if from != "auto" {
                sys.push_str(&format!("\nsource_lang={from}"));
            }
            json!([
                { "role": "system", "content": sys },
                { "role": "user", "content": text }
            ])
        }
        "hy-mt3" => {
            let mut prompt = format!(
                "Translate the following text into {}. Note that you should only output the translated result without any additional explanation:\n\n{}",
                lang_name(to),
                text
            );
            if let Some(c) = &ctx {
                prompt = format!(
                    "Previous subtitle line (context only, do not translate or repeat it): {c}\n{prompt}"
                );
            }
            if let Some(extra) = cfg.llm_instruction.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                prompt.push_str(&format!("\nAdditional instruction: {extra}"));
            }
            json!([{ "role": "user", "content": prompt }])
        }
        _ => {
            let mut sys = llm_system_prompt(from, to, cfg.llm_instruction.as_deref());
            if let Some(c) = &ctx {
                sys.push_str(&format!(
                    " For context only, the previous subtitle line was: {c}. Translate only the user's current text; never translate or repeat the previous line."
                ));
            }
            json!([
                { "role": "system", "content": sys },
                { "role": "user", "content": text }
            ])
        }
    };
    let mut body = json!({
        "model": model,
        "stream": false,
        "temperature": 0,
        "messages": messages
    });
    if family == "plamo" {
        body["stop"] = json!(["<|plamo:tag|>", "<|plamo:bos|>"]);
    }
    if family == "generic" {
        if let Some(effort) = &cfg.local_reasoning_effort {
            body["reasoning_effort"] = json!(effort);
        }
    }
    body
}

async fn fetch_translation_local(http: &reqwest::Client, cfg: &TranslatorCfg, text: &str, from: &str, to: &str, context: Option<&str>) -> Result<String, String> {
    let base = cfg.local_url.trim_end_matches('/');
    let url = if base.ends_with("/chat/completions") {
        base.to_string()
    } else {
        format!("{base}/chat/completions")
    };
    let body = local_chat_payload(cfg, text, from, to, context);
    let mut req = http.post(&url).timeout(Duration::from_secs(30)).json(&body);
    if let Some(k) = &cfg.local_key {
        req = req.bearer_auth(k);
    }
    let r = req.send().await.map_err(|e| format!("local LLM: {e}"))?;
    if !r.status().is_success() {
        return Err(format!("local LLM HTTP {}", r.status().as_u16()));
    }
    let v: Value = r.json().await.map_err(|e| format!("local LLM: {e}"))?;
    let raw = v
        .pointer("/choices/0/message/content")
        .and_then(|x| x.as_str())
        .unwrap_or("");
    let out = clean_llm_output(raw);
    if out.is_empty() {
        return Err("empty local LLM translation".to_string());
    }
    Ok(out)
}

/// Local NLLB-200 NMT service (nmt/nmt_server.py): POST {text, from, to, model?} -> {text}.
async fn fetch_translation_nmt(http: &reqwest::Client, cfg: &TranslatorCfg, text: &str, from: &str, to: &str) -> Result<String, String> {
    let url = cfg.nmt_url.trim();
    let mut body = json!({ "text": text, "from": from, "to": to });
    if !cfg.nmt_model.trim().is_empty() {
        body["model"] = json!(cfg.nmt_model.trim());
    }
    let r = http
        .post(url)
        // Longer than a normal request: switching the NMT model loads it on first use.
        .timeout(Duration::from_secs(60))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("nmt: {e}"))?;
    if !r.status().is_success() {
        return Err(format!("nmt HTTP {}", r.status().as_u16()));
    }
    let v: Value = r.json().await.map_err(|e| format!("nmt: {e}"))?;
    let out = v.get("text").and_then(|x| x.as_str()).unwrap_or("").trim().to_string();
    if out.is_empty() {
        return Err("empty nmt translation".to_string());
    }
    Ok(out)
}

async fn fetch_translation_gemini(http: &reqwest::Client, cfg: &TranslatorCfg, text: &str, from: &str, to: &str) -> Result<String, String> {
    if cfg.gemini_key.trim().is_empty() {
        return Err("gemini API key missing (set GEMINI_API_KEY)".to_string());
    }
    let model = cfg.gemini_model.trim();
    let url = format!("https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent");
    let prompt = format!("{}\n\n{}", llm_system_prompt(from, to, cfg.llm_instruction.as_deref()), text);
    let body = json!({
        "contents": [{ "parts": [{ "text": prompt }] }],
        "generationConfig": { "temperature": 0 }
    });
    let r = http
        .post(&url)
        .query(&[("key", cfg.gemini_key.trim())])
        .timeout(Duration::from_secs(12))
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("gemini: {e}"))?;
    if !r.status().is_success() {
        return Err(format!("gemini HTTP {}", r.status().as_u16()));
    }
    let v: Value = r.json().await.map_err(|e| format!("gemini: {e}"))?;
    let raw = v
        .pointer("/candidates/0/content/parts/0/text")
        .and_then(|x| x.as_str())
        .unwrap_or("");
    let out = clean_llm_output(raw);
    if out.is_empty() {
        return Err("empty gemini translation".to_string());
    }
    Ok(out)
}

async fn fetch_translation_primary(http: &reqwest::Client, text: &str, from: &str, to: &str) -> Result<String, String> {
    let r = http
        .get("https://translate.googleapis.com/translate_a/single")
        .query(&[("client", "gtx"), ("sl", from), ("tl", to), ("dt", "t"), ("q", text)])
        .timeout(Duration::from_secs(6))
        .header(
            reqwest::header::USER_AGENT,
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
        )
        .header(reqwest::header::ACCEPT, "application/json,text/plain,*/*")
        .header(reqwest::header::ACCEPT_LANGUAGE, "en-US,en;q=0.9")
        .send()
        .await
        .map_err(|e| format!("translate primary: {e}"))?;
    if !r.status().is_success() {
        return Err(format!("translate primary HTTP {}", r.status().as_u16()));
    }
    let v: Value = r.json().await.map_err(|e| format!("translate primary: {e}"))?;
    let mut out = String::new();
    if let Some(segs) = v.get(0).and_then(|x| x.as_array()) {
        for seg in segs {
            if let Some(s) = seg.get(0).and_then(|x| x.as_str()) {
                out.push_str(s);
            }
        }
    }
    let out = out.trim().to_string();
    if out.is_empty() {
        return Err("empty primary translation".to_string());
    }
    Ok(out)
}

fn collect_translation_strings(v: &Value, out: &mut String) {
    match v {
        Value::String(s) => out.push_str(s),
        Value::Array(a) => {
            for x in a {
                collect_translation_strings(x, out);
            }
        }
        _ => {}
    }
}

async fn fetch_translation_fallback(http: &reqwest::Client, text: &str, from: &str, to: &str) -> Result<String, String> {
    let r = http
        .get("https://clients5.google.com/translate_a/t")
        .query(&[("client", "dict-chrome-ex"), ("sl", from), ("tl", to), ("q", text)])
        .timeout(Duration::from_secs(5))
        .header(
            reqwest::header::USER_AGENT,
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
        )
        .header(reqwest::header::ACCEPT, "application/json,text/plain,*/*")
        .send()
        .await
        .map_err(|e| format!("translate fallback: {e}"))?;
    if !r.status().is_success() {
        return Err(format!("translate fallback HTTP {}", r.status().as_u16()));
    }
    let v: Value = r.json().await.map_err(|e| format!("translate fallback: {e}"))?;
    let mut out = String::new();
    collect_translation_strings(&v, &mut out);
    let out = out.trim().to_string();
    if out.is_empty() {
        return Err("empty fallback translation".to_string());
    }
    Ok(out)
}

fn force_fallback() -> bool {
    static F: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *F.get_or_init(|| matches!(std::env::var("TINYASR_FORCE_FALLBACK").as_deref(), Ok("1") | Ok("true")))
}

/// Primary endpoint first; on any failure (429, 5xx, timeout, empty) retry it once, then try the secondary
/// Google web endpoint (also retried once), so one throttled call does not drop a subtitle line. The whole
/// attempt is bounded so a dead network cannot hold the request handler open indefinitely.
/// (TINYASR_FORCE_FALLBACK=1 skips the primary, for testing the fallback path.)
async fn fetch_translation(http: &reqwest::Client, tcfg: &TranslatorCfg, text: &str, from: &str, to: &str) -> Result<String, String> {
    fetch_translation_with_context(http, tcfg, text, from, to, None).await
}

async fn fetch_translation_with_context(http: &reqwest::Client, tcfg: &TranslatorCfg, text: &str, from: &str, to: &str, context: Option<&str>) -> Result<String, String> {
    match tcfg.kind.as_str() {
        "local" => return fetch_translation_local(http, tcfg, text, from, to, context).await,
        "nmt" => return fetch_translation_nmt(http, tcfg, text, from, to).await,
        "gemini" => return fetch_translation_gemini(http, tcfg, text, from, to).await,
        _ => {}
    }
    let force_fb = force_fallback();
    let work = async {
        let mut primary_err = String::new();
        if !force_fb {
            for attempt in 0..2 {
                match fetch_translation_primary(http, text, from, to).await {
                    Ok(out) => return Ok(out),
                    Err(e) => {
                        primary_err = e;
                        if attempt == 0 {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                    }
                }
            }
        }
        let mut fb_err = String::new();
        for attempt in 0..2 {
            match fetch_translation_fallback(http, text, from, to).await {
                Ok(out) => return Ok(out),
                Err(e) => {
                    fb_err = e;
                    if attempt == 0 {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
            }
        }
        if force_fb {
            Err(fb_err)
        } else {
            Err(format!("{primary_err}; fallback: {fb_err}"))
        }
    };
    match tokio::time::timeout(Duration::from_secs(12), work).await {
        Ok(r) => r,
        Err(_) => Err("translate timeout after retries".to_string()),
    }
}

// ---------------------------------------------------------------------------
// HTTP / WebSocket state + handlers
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct AppState {
    asr_tx: mpsc::UnboundedSender<AsrCmd>,
    bus: broadcast::Sender<String>,
    http: reqwest::Client,
    translator: Arc<RwLock<TranslatorCfg>>,
    settings: Arc<RwLock<Settings>>,
    settings_path: PathBuf,
    cache: Arc<Mutex<TrCache>>,
    threads: usize,
    port: u16,
    load_ms: u64,
    default_lang: String,
    models: ModelRegistry,
    models_dir: PathBuf,
    vad_path: PathBuf,
    /// Silero VAD shared by the VOD transcriber to split a chunk into speech-anchored windows.
    vad: Option<Arc<tinyasr::Vad>>,
    lid_model: Option<Arc<lid::Model>>,
    /// 16 kHz samples currently waiting in the ASR queue (bounded by MAX_PENDING_SAMPLES).
    audio_pending: Arc<AtomicUsize>,
    /// Audio chunks dropped because the queue was full.
    dropped_chunks: Arc<AtomicU64>,
}

fn json_error(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

async fn security_headers(req: Request, next: Next) -> Response {
    let mut res = next.run(req).await;
    let h = res.headers_mut();
    h.insert(HeaderName::from_static("x-content-type-options"), HeaderValue::from_static("nosniff"));
    h.insert(header::REFERRER_POLICY, HeaderValue::from_static("strict-origin-when-cross-origin"));
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(CSP));
    res
}

fn build_ready_json(st: &AppState) -> String {
    let entries = registry_snapshot(&st.models);
    let langs = primary_lang_codes(&entries, &st.default_lang);
    let chunk_ms = entries.first().map(|m| m.models.chunk_ms()).unwrap_or(0);
    json!({
        "type": "ready",
        "ms": st.load_ms,
        "langs": langs,
        "auto": st.lid_model.is_some(),
        "threads": st.threads,
        "backend": "rust",
        "chunk_ms": chunk_ms,
    })
    .to_string()
}

const UPSTREAM_REF: &str = "c2e03f26442ab2e4b9e14c3919a85eede2f86d84";
const MODEL_CATALOG: &[&str] = &[
    "am", "ar", "be", "bg-sr-hr-bs-sl-mk", "bn", "el", "en-es-it-pt", "en-fa", "en-km", "en-ru-uk",
    "fa", "fr-de", "gu-bn-pa-si-or-as", "he", "hi-mr-ur", "hu-fi-et", "id-ms", "ja", "ka-hy",
    "kk-ky", "ko", "ku", "lt-lv", "mn", "my", "nl-sv-no-da-is-af", "pl-cs-sk", "ro-sq",
    "ta-te-kn-ml", "tg", "th-lo", "tk", "tr-az", "tt-ba", "uz", "vi", "yue",
];

fn model_catalog_json() -> Vec<Value> {
    MODEL_CATALOG
        .iter()
        .map(|stem| {
            let codes: Vec<&str> = stem.split('-').collect();
            json!({ "file": format!("{stem}.tzf"), "stem": stem, "codes": codes })
        })
        .collect()
}

async fn config_handler(State(st): State<AppState>) -> Json<Value> {
    let entries = registry_snapshot(&st.models);
    let langs = primary_lang_codes(&entries, &st.default_lang);
    let tcfg = st.translator.read().unwrap().clone();
    Json(json!({
        "backend": "rust",
        "asr": "tinyasr-native",
        "threads": st.threads,
        "lang": st.default_lang,
        "langs": langs,
        "auto": st.lid_model.is_some(),
        "translator": tcfg.kind,
        "translator_label": tcfg.label(),
        "catalog": model_catalog_json(),
    }))
}

async fn health_handler(State(st): State<AppState>) -> Json<Value> {
    Json(json!({ "ok": true, "port": st.port, "backend": "rust" }))
}

#[derive(Deserialize)]
struct TrReq {
    text: Option<String>,
    from: Option<String>,
    to: Option<String>,
    /// Previous subtitle line (source language) for local LLM context; never translated or shown.
    context: Option<String>,
}

async fn translate_handler(State(st): State<AppState>, Json(req): Json<TrReq>) -> Response {
    let text = req.text.unwrap_or_default().trim().to_string();
    if text.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "text is required");
    }
    if text.chars().count() > 3000 {
        return json_error(StatusCode::PAYLOAD_TOO_LARGE, "text too long");
    }
    fn valid_lang(v: &str) -> bool {
        let n = v.len();
        n >= 2 && n <= 12
            && v.as_bytes()[0].is_ascii_alphabetic()
            && v.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
    }
    // Target language: Thai default, or any Google Translate target code (en, ja, zh-CN, ko, es, ...).
    let to = match req.to {
        None => "th".to_string(),
        Some(v) => {
            let lower = v.trim().to_ascii_lowercase();
            match lower.as_str() {
                "" | "th" | "thai" => "th".to_string(),
                "en" | "eng" | "english" => "en".to_string(),
                _ if valid_lang(&lower) => lower,
                _ => return json_error(StatusCode::BAD_REQUEST, "invalid target language"),
            }
        }
    };
    // Source language is the selected ASR language; default to Japanese for older clients. "auto" lets Google detect.
    let from = match req.from {
        None => "ja".to_string(),
        Some(v) => {
            let f = v.trim().to_ascii_lowercase();
            if f == "auto" || valid_lang(&f) { f }
            else { return json_error(StatusCode::BAD_REQUEST, "invalid source language"); }
        }
    };
    if from != "auto" && from == to {
        return Json(json!({ "text": text, "from": from, "to": to, "same": true })).into_response();
    }
    let context = req.context.map(|c| c.trim().chars().take(400).collect::<String>()).filter(|c| !c.is_empty());
    let cache_key = match &context {
        Some(c) => format!("{from}\u{1}{to}\u{1}{text}\u{1}ctx\u{1}{c}"),
        None => format!("{from}\u{1}{to}\u{1}{text}"),
    };
    {
        let mut c = st.cache.lock().await;
        if let Some(hit) = cache_get(&mut c, &cache_key) {
            return Json(json!({ "text": hit, "from": from, "to": to, "cached": true })).into_response();
        }
    }
    let tcfg = st.translator.read().unwrap().clone();
    match fetch_translation_with_context(&st.http, &tcfg, &text, &from, &to, context.as_deref()).await {
        Ok(out) => {
            let mut c = st.cache.lock().await;
            cache_put(&mut c, cache_key, out.clone());
            Json(json!({ "text": out, "from": from, "to": to })).into_response()
        }
        Err(e) => json_error(StatusCode::BAD_GATEWAY, &e),
    }
}

// ---------------------------------------------------------------------------
// Custom settings (UI panel): runtime overrides persisted to a JSON file
// ---------------------------------------------------------------------------

fn apply_runtime_settings(st: &AppState, settings: Settings, resolved: TranslatorCfg) {
    *st.settings.write().unwrap() = settings;
    if let Some(g) = SETTINGS.get() {
        if !Arc::ptr_eq(g, &st.settings) {
            *g.write().unwrap() = st.settings.read().unwrap().clone();
        }
    }
    *st.translator.write().unwrap() = resolved;
}

async fn nmt_model_list(http: &reqwest::Client, nmt_url: &str) -> Vec<String> {
    let u = nmt_url.trim().trim_end_matches('/');
    let base = u.strip_suffix("/translate").unwrap_or(u).trim_end_matches('/');
    let url = format!("{base}/models");
    let Ok(r) = http.get(&url).timeout(Duration::from_secs(2)).send().await else {
        return Vec::new();
    };
    if !r.status().is_success() {
        return Vec::new();
    }
    let Ok(v) = r.json::<Value>().await else { return Vec::new(); };
    v.get("models")
        .and_then(|m| m.as_array())
        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default()
}

async fn settings_json(st: &AppState) -> Value {
    let cfg = st.translator.read().unwrap().clone();
    let overrides = st.settings.read().unwrap().to_json();
    let nmt_models = nmt_model_list(&st.http, &cfg.nmt_url).await;
    json!({
        "translator": cfg.kind,
        "nmt_url": cfg.nmt_url,
        "nmt_model": cfg.nmt_model,
        "nmt_models": nmt_models,
        "local_url": cfg.local_url,
        "local_model": cfg.local_model,
        "local_key": cfg.local_key.clone().unwrap_or_default(),
        "local_reasoning_effort": cfg.local_reasoning_effort.clone().unwrap_or_default(),
        "gemini_model": cfg.gemini_model,
        "gemini_key": cfg.gemini_key.clone(),
        "llm_instruction": cfg.llm_instruction.clone().unwrap_or_default(),
        "live_max_open": live_max_open(),
        "vod_audio_filter": vod_audio_filter_raw(),
        "label": cfg.label(),
        "overrides": overrides,
    })
}

async fn warmup_translator(http: &reqwest::Client, cfg: &TranslatorCfg) -> Result<u64, String> {
    if !matches!(cfg.kind.as_str(), "nmt" | "local") {
        return Ok(0);
    }
    let t = Instant::now();
    fetch_translation(http, cfg, "こんにちは", "ja", "th").await?;
    Ok(t.elapsed().as_millis() as u64)
}

async fn settings_get_handler(State(st): State<AppState>) -> Json<Value> {
    Json(settings_json(&st).await)
}

async fn settings_apply_and_respond(st: &AppState, settings: Settings) -> Response {
    if let Err(e) = persist_settings(&st.settings_path, &settings) {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to save settings: {e}"));
    }
    let resolved = TranslatorCfg::resolved(&settings);
    apply_runtime_settings(st, settings, resolved.clone());
    {
        let mut c = st.cache.lock().await;
        c.map.clear();
        c.order.clear();
    }
    let warmup = match warmup_translator(&st.http, &resolved).await {
        Ok(ms) => json!({ "ok": true, "ms": ms }),
        Err(e) => json!({ "ok": false, "error": e }),
    };
    let mut out = settings_json(st).await;
    out["warmup"] = warmup;
    Json(out).into_response()
}

async fn settings_save_handler(State(st): State<AppState>, Json(body): Json<Settings>) -> Response {
    let settings = match body.normalized() {
        Ok(s) => s,
        Err(e) => return json_error(StatusCode::BAD_REQUEST, &e),
    };
    settings_apply_and_respond(&st, settings).await
}

// ---------------------------------------------------------------------------
// Ready translation models on this machine (simple one-click model picker)
// ---------------------------------------------------------------------------

#[derive(Clone, Serialize)]
struct ReadyModel {
    id: String,
    provider: String,
    model: String,
    label: String,
    note: String,
    /// 1..=5 tiers used to rank models: measured benchmark tiers when the model has been tested,
    /// otherwise estimates from model type and size.
    quality: u8,
    speed: u8,
    resource: u8,
    mode: String,
    /// Measured ja→th benchmark for this exact model, when it has been tested.
    #[serde(skip_serializing_if = "Option::is_none")]
    benchmark: Option<BenchmarkInfo>,
    #[serde(skip_serializing)]
    url: String,
    #[serde(skip_serializing)]
    reasoning_effort: Option<String>,
    #[serde(skip_serializing)]
    is_default: bool,
}

#[derive(Clone, Copy, Serialize)]
struct BenchmarkInfo {
    pair: &'static str,
    chrf: f32,
    median_ms: u32,
    p95_ms: u32,
    total_sec: f32,
    lines: u16,
}

struct BenchmarkRow {
    provider: &'static str,
    needle: &'static str,
    info: BenchmarkInfo,
}

// ja→th benchmark: 99 ASR lines from 10 random one-minute chunks of a Japanese VTuber stream,
// Google Translate used as a weak reference for chrF-6; latency measured on an Apple M2 Pro (16 GB).
// Only models that were actually run get a score; everything else keeps the estimate meters.
const TRANSLATION_BENCHMARKS: &[BenchmarkRow] = &[
    BenchmarkRow {
        provider: "local",
        needle: "plamo-3-translate-0.8b",
        info: BenchmarkInfo { pair: "ja→th", chrf: 36.98, median_ms: 100, p95_ms: 220, total_sec: 11.4, lines: 99 },
    },
    BenchmarkRow {
        provider: "local",
        needle: "plamo-3-translate-2b",
        info: BenchmarkInfo { pair: "ja→th", chrf: 35.89, median_ms: 260, p95_ms: 540, total_sec: 29.9, lines: 99 },
    },
    BenchmarkRow {
        provider: "local",
        needle: "qwen3.5:4b",
        info: BenchmarkInfo { pair: "ja→th", chrf: 33.08, median_ms: 350, p95_ms: 640, total_sec: 38.0, lines: 99 },
    },
    BenchmarkRow {
        provider: "local",
        needle: "hy-mt3",
        info: BenchmarkInfo { pair: "ja→th", chrf: 32.89, median_ms: 170, p95_ms: 430, total_sec: 20.0, lines: 99 },
    },
    BenchmarkRow {
        provider: "nmt",
        needle: "nllb-200-distilled-1.3b",
        info: BenchmarkInfo { pair: "ja→th", chrf: 29.90, median_ms: 320, p95_ms: 1310, total_sec: 49.0, lines: 99 },
    },
    BenchmarkRow {
        provider: "nmt",
        needle: "nllb-200-distilled-600m",
        info: BenchmarkInfo { pair: "ja→th", chrf: 28.89, median_ms: 200, p95_ms: 510, total_sec: 24.7, lines: 99 },
    },
];

fn benchmark_for(provider: &str, model: &str) -> Option<BenchmarkInfo> {
    let m = model.to_ascii_lowercase();
    TRANSLATION_BENCHMARKS
        .iter()
        .find(|b| b.provider == provider && m.contains(b.needle))
        .map(|b| b.info)
}

/// Map a measured benchmark onto the picker's 1..=5 ranking tiers so tested models rank by real
/// results instead of parameter-size guesses.
fn effective_tiers(quality: u8, speed: u8, benchmark: Option<&BenchmarkInfo>) -> (u8, u8) {
    match benchmark {
        Some(b) => benchmark_tiers(b),
        None => (quality, speed),
    }
}

fn benchmark_tiers(b: &BenchmarkInfo) -> (u8, u8) {
    let quality = if b.chrf >= 35.0 {
        5
    } else if b.chrf >= 32.5 {
        4
    } else if b.chrf >= 29.5 {
        3
    } else if b.chrf >= 27.5 {
        2
    } else {
        1
    };
    let speed = if b.median_ms <= 150 {
        5
    } else if b.median_ms <= 250 {
        4
    } else if b.median_ms <= 350 {
        3
    } else if b.median_ms <= 600 {
        2
    } else {
        1
    };
    (quality, speed)
}

fn nmt_friendly_label(name: &str) -> String {
    if let Some(rest) = name.strip_prefix("nllb-200-distilled-") {
        let size = rest.split("-ct2").next().unwrap_or(rest);
        return format!("NLLB-200 {size}");
    }
    name.to_string()
}

/// (quality, speed, resource, mode) for an NLLB-200 NMT model, based on its size variant.
fn nmt_metrics(name: &str) -> (u8, u8, u8, &'static str) {
    let low = name.to_ascii_lowercase();
    if low.contains("1.3b") || low.contains("1_3b") {
        (4, 3, 2, "Higher accuracy")
    } else if low.contains("600m") {
        (3, 5, 1, "Fast & light")
    } else {
        (3, 4, 2, "Balanced")
    }
}

fn replace_ci(hay: &str, needle: &str, rep: &str) -> String {
    let nl = needle.to_ascii_lowercase();
    if nl.is_empty() {
        return hay.to_string();
    }
    let low = hay.to_ascii_lowercase();
    let mut out = String::new();
    let mut start = 0;
    while let Some(pos) = low[start..].find(&nl) {
        let i = start + pos;
        out.push_str(&hay[start..i]);
        out.push_str(rep);
        start = i + nl.len();
    }
    out.push_str(&hay[start..]);
    out
}

/// Short display label for an Ollama model: strip the registry path and repeated owner token
/// (e.g. `hf.co/HauhauCS/Qwen3.5-9B-Uncensored-HauhauCS-Aggressive:Q8_0` -> `Qwen3.5-9B-Uncensored-Aggressive:Q8_0`).
fn ollama_friendly_label(name: &str) -> String {
    let base = name.rsplit('/').next().unwrap_or(name).trim();
    let mut label = base.to_string();
    let parts: Vec<&str> = name.split('/').collect();
    if parts.len() >= 2 {
        let owner = parts[parts.len() - 2];
        if !owner.is_empty() && base.len() > owner.len() + 2 {
            let stripped = replace_ci(base, &format!("-{owner}-"), "-");
            if !stripped.is_empty() {
                label = stripped;
            }
        }
    }
    while label.contains("--") {
        label = label.replace("--", "-");
    }
    let label = label.trim_matches('-').to_string();
    if label.chars().count() > 44 {
        let mut short: String = label.chars().take(42).collect();
        short.push('…');
        short
    } else {
        label
    }
}

/// Parameter count in billions parsed from an Ollama model name (e.g. `qwen3.5:4b` -> 4.0).
fn ollama_param_billions(name: &str) -> Option<f64> {
    let low = name.to_ascii_lowercase();
    let bytes = low.as_bytes();
    let mut i = 0;
    let mut best = None;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'b' {
                if let Ok(v) = low[start..i].parse::<f64>() {
                    if (0.1..=500.0).contains(&v) {
                        best = Some(v);
                    }
                }
            }
        } else {
            i += 1;
        }
    }
    best
}

/// (quality, speed, resource, mode) for an Ollama chat model, estimated from parameter count and file size.
fn ollama_metrics(name: &str, size_bytes: u64) -> (u8, u8, u8, &'static str) {
    let gb = size_bytes as f64 / 1_073_741_824.0;
    let params = ollama_param_billions(name).unwrap_or_else(|| {
        if gb > 0.0 { gb / 0.65 } else { 7.0 }
    });
    let quality: u8 = if params >= 8.0 {
        5
    } else if params >= 3.0 {
        4
    } else if params >= 1.0 {
        3
    } else {
        2
    };
    let speed: u8 = if params <= 2.0 {
        5
    } else if params <= 4.5 {
        3
    } else if params <= 9.0 {
        2
    } else {
        1
    };
    let resource: u8 = if gb <= 0.0 {
        2
    } else if gb <= 2.0 {
        1
    } else if gb <= 4.0 {
        3
    } else if gb <= 7.0 {
        4
    } else {
        5
    };
    let mode = if quality >= 5 && resource >= 4 {
        "Best quality · heavy"
    } else if speed >= 4 {
        "Balanced · natural"
    } else if quality >= 4 {
        "Higher accuracy"
    } else {
        "Lightweight"
    };
    (quality, speed, resource, mode)
}

fn ollama_bases() -> Vec<String> {
    let mut v: Vec<String> = Vec::new();
    if let Ok(u) = std::env::var("VS_OLLAMA_URL") {
        let u = u.trim().trim_end_matches('/').to_string();
        if !u.is_empty() {
            v.push(u);
        }
    }
    for u in ["http://host.docker.internal:11434", "http://127.0.0.1:11434"] {
        if !v.iter().any(|x| x == u) {
            v.push(u.to_string());
        }
    }
    v
}

/// Installed Ollama chat models at the first reachable Ollama endpoint: (base_url, [(name, size_bytes)]).
async fn ollama_chat_models(http: &reqwest::Client) -> Option<(String, Vec<(String, u64)>)> {
    for base in ollama_bases() {
        let url = format!("{base}/api/tags");
        let Ok(r) = http.get(&url).timeout(Duration::from_millis(1500)).send().await else { continue; };
        if !r.status().is_success() {
            continue;
        }
        let Ok(v) = r.json::<Value>().await else { continue; };
        let mut out = Vec::new();
        if let Some(arr) = v.get("models").and_then(|m| m.as_array()) {
            for m in arr {
                let name = m.get("name").and_then(|x| x.as_str()).unwrap_or("").trim().to_string();
                if name.is_empty() {
                    continue;
                }
                let low = name.to_ascii_lowercase();
                let family = m.pointer("/details/family").and_then(|x| x.as_str()).unwrap_or("").to_ascii_lowercase();
                let families = m
                    .pointer("/details/families")
                    .and_then(|x| x.as_array())
                    .map(|a| a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(",").to_ascii_lowercase())
                    .unwrap_or_default();
                // Embedding models cannot translate chat text — leave them out of the picker.
                if family.contains("bert") || families.contains("bert") || low.contains("embed") || low.contains("bge") {
                    continue;
                }
                let size = m.get("size").and_then(|x| x.as_u64()).unwrap_or(0);
                out.push((name, size));
            }
        }
        return Some((base, out));
    }
    None
}

async fn ready_translation_models(http: &reqwest::Client, nmt_url: &str) -> Vec<ReadyModel> {
    let mut out: Vec<ReadyModel> = Vec::new();
    // 1) Local NMT service models (installed under nmt-models/).
    let nmt_url_clean = nmt_url.trim().to_string();
    let u = nmt_url_clean.trim_end_matches('/');
    let base = u.strip_suffix("/translate").unwrap_or(u).trim_end_matches('/');
    let list_url = format!("{base}/models");
    if let Ok(r) = http.get(&list_url).timeout(Duration::from_secs(2)).send().await {
        if r.status().is_success() {
            if let Ok(v) = r.json::<Value>().await {
                let default_model = v.get("default").and_then(|x| x.as_str()).unwrap_or("").to_string();
                let mut items: Vec<(String, u64)> = Vec::new();
                if let Some(info) = v.get("info").and_then(|x| x.as_array()) {
                    for it in info {
                        let n = it.get("name").and_then(|x| x.as_str()).unwrap_or("").trim().to_string();
                        let sz = it.get("size_mb").and_then(|x| x.as_u64()).unwrap_or(0);
                        if !n.is_empty() {
                            items.push((n, sz));
                        }
                    }
                }
                if items.is_empty() {
                    if let Some(arr) = v.get("models").and_then(|x| x.as_array()) {
                        for x in arr {
                            if let Some(n) = x.as_str() {
                                items.push((n.to_string(), 0));
                            }
                        }
                    }
                }
                // Default model first, the rest alphabetical.
                items.sort_by(|a, b| {
                    let da = a.0 == default_model;
                    let db = b.0 == default_model;
                    db.cmp(&da).then_with(|| a.0.cmp(&b.0))
                });
                for (name, size_mb) in items {
                    let is_default = name == default_model;
                    let mut note = String::from("Local NMT");
                    if size_mb > 0 {
                        note.push_str(&format!(" · {} MB", size_mb));
                    }
                    if is_default {
                        note.push_str(" · default");
                    }
                    let (quality, speed, resource, mode) = nmt_metrics(&name);
                    let benchmark = benchmark_for("nmt", &name);
                    let (quality, speed) = effective_tiers(quality, speed, benchmark.as_ref());
                    out.push(ReadyModel {
                        id: format!("nmt:{name}"),
                        provider: "nmt".to_string(),
                        label: nmt_friendly_label(&name),
                        note,
                        quality,
                        speed,
                        resource,
                        mode: mode.to_string(),
                        benchmark,
                        model: name,
                        url: nmt_url_clean.clone(),
                        reasoning_effort: None,
                        is_default,
                    });
                }
            }
        }
    }
    // 2) Ollama chat models installed on the host (usable via the local LLM provider).
    if let Some((base, mut models)) = ollama_chat_models(http).await {
        models.sort_by(|a, b| a.0.cmp(&b.0));
        for (name, size) in models {
            let low = name.to_ascii_lowercase();
            let gb = if size > 0 {
                format!(" · {:.1} GB", size as f64 / 1_073_741_824.0)
            } else {
                String::new()
            };
            // Thinking models (Qwen3.x on Ollama) need reasoning_effort=none for fast subtitle translation.
            let effort = if low.contains("qwen3") { Some("none".to_string()) } else { None };
            let (quality, speed, resource, mode) = ollama_metrics(&name, size);
            let benchmark = benchmark_for("local", &name);
            let (quality, speed) = effective_tiers(quality, speed, benchmark.as_ref());
            out.push(ReadyModel {
                id: format!("ollama:{name}"),
                provider: "local".to_string(),
                label: ollama_friendly_label(&name),
                note: format!("Local LLM (Ollama){gb}"),
                quality,
                speed,
                resource,
                mode: mode.to_string(),
                benchmark,
                model: name,
                url: format!("{base}/v1"),
                reasoning_effort: effort,
                is_default: false,
            });
        }
    }
    // Best quality first, then fastest, then least local resource use — the list reads as ranked modes.
    // Tested models already carry benchmark-derived quality/speed tiers from effective_tiers().
    out.sort_by(|a, b| {
        b.quality
            .cmp(&a.quality)
            .then(b.speed.cmp(&a.speed))
            .then(a.resource.cmp(&b.resource))
            .then(a.label.cmp(&b.label))
    });
    out
}

async fn translation_models_handler(State(st): State<AppState>) -> Json<Value> {
    let cfg = st.translator.read().unwrap().clone();
    let models = ready_translation_models(&st.http, &cfg.nmt_url).await;
    let active = match cfg.kind.as_str() {
        "nmt" => models
            .iter()
            .find(|m| {
                m.provider == "nmt"
                    && if cfg.nmt_model.trim().is_empty() { m.is_default } else { m.model == cfg.nmt_model }
            })
            .map(|m| m.id.clone()),
        "local" => models
            .iter()
            .find(|m| m.provider == "local" && m.model == cfg.local_model)
            .map(|m| m.id.clone()),
        _ => None,
    };
    let active_label = active
        .as_ref()
        .and_then(|a| models.iter().find(|m| &m.id == a))
        .map(|m| m.label.clone())
        .unwrap_or_else(|| cfg.label());
    Json(json!({ "active": active, "active_label": active_label, "models": models }))
}

#[derive(Deserialize)]
struct SelectModelReq {
    #[serde(default)]
    id: Option<String>,
}

async fn translation_model_select_handler(State(st): State<AppState>, Json(req): Json<SelectModelReq>) -> Response {
    let id = req.id.unwrap_or_default().trim().to_string();
    if id.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "id is required");
    }
    let cfg_now = st.translator.read().unwrap().clone();
    let models = ready_translation_models(&st.http, &cfg_now.nmt_url).await;
    let Some(entry) = models.into_iter().find(|m| m.id == id) else {
        return json_error(StatusCode::NOT_FOUND, &format!("model is not available on this machine: {id}"));
    };
    let mut settings = st.settings.read().unwrap().clone();
    if entry.provider == "nmt" {
        settings.translator = Some("nmt".to_string());
        settings.nmt_url = Some(entry.url.clone());
        settings.nmt_model = Some(entry.model.clone());
    } else {
        settings.translator = Some("local".to_string());
        settings.local_url = Some(entry.url.clone());
        settings.local_model = Some(entry.model.clone());
        settings.local_reasoning_effort = entry.reasoning_effort.clone();
    }
    let settings = match settings.normalized() {
        Ok(s) => s,
        Err(e) => return json_error(StatusCode::BAD_REQUEST, &e),
    };
    settings_apply_and_respond(&st, settings).await
}

async fn settings_reset_handler(State(st): State<AppState>) -> Response {
    if let Err(e) = std::fs::remove_file(&st.settings_path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to reset settings: {e}"));
        }
    }
    let settings = Settings::default();
    let resolved = TranslatorCfg::resolved(&settings);
    apply_runtime_settings(&st, settings, resolved.clone());
    {
        let mut c = st.cache.lock().await;
        c.map.clear();
        c.order.clear();
    }
    let warmup = match warmup_translator(&st.http, &resolved).await {
        Ok(ms) => json!({ "ok": true, "ms": ms }),
        Err(e) => json!({ "ok": false, "error": e }),
    };
    let mut out = settings_json(&st).await;
    out["warmup"] = warmup;
    Json(out).into_response()
}

#[derive(Deserialize)]
struct SettingsTestReq {
    #[serde(default)]
    settings: Option<Settings>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    from: Option<String>,
    #[serde(default)]
    to: Option<String>,
}

fn valid_lang_code(v: &str) -> bool {
    let n = v.len();
    n >= 2 && n <= 12
        && v.as_bytes()[0].is_ascii_alphabetic()
        && v.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

async fn settings_test_handler(State(st): State<AppState>, Json(req): Json<SettingsTestReq>) -> Response {
    let text = req.text.unwrap_or_default().trim().to_string();
    if text.is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "text is required");
    }
    if text.chars().count() > 500 {
        return json_error(StatusCode::BAD_REQUEST, "text too long");
    }
    let cfg = match req.settings {
        Some(s) => match s.normalized() {
            Ok(s) => TranslatorCfg::resolved(&s),
            Err(e) => return json_error(StatusCode::BAD_REQUEST, &e),
        },
        None => st.translator.read().unwrap().clone(),
    };
    let from = req.from.unwrap_or_else(|| "ja".to_string()).trim().to_ascii_lowercase();
    let to = req.to.unwrap_or_else(|| "th".to_string()).trim().to_ascii_lowercase();
    if !valid_lang_code(&from) || !valid_lang_code(&to) {
        return json_error(StatusCode::BAD_REQUEST, "invalid language code");
    }
    let t0 = Instant::now();
    match fetch_translation(&st.http, &cfg, &text, &from, &to).await {
        Ok(out) => Json(json!({
            "text": out,
            "ms": t0.elapsed().as_millis() as u64,
            "label": cfg.label(),
        }))
        .into_response(),
        Err(e) => json_error(StatusCode::BAD_GATEWAY, &e),
    }
}

// ---------------------------------------------------------------------------
// VOD (uploaded local file): rolling look-ahead transcription chunks
// ---------------------------------------------------------------------------

static VOD_SEQ: AtomicU64 = AtomicU64::new(1);

fn vod_dir() -> PathBuf {
    std::env::temp_dir().join("vs-echo-caption-vod")
}

fn valid_vod_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 80 && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

async fn vod_upload_handler(req: Request) -> Response {
    let dir = vod_dir();
    if let Err(e) = tokio::fs::create_dir_all(&dir).await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to create temp folder: {e}"));
    }
    let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
    let id = format!("{ms}-{}", VOD_SEQ.fetch_add(1, Ordering::Relaxed));
    let path = dir.join(&id);
    let mut file = match tokio::fs::File::create(&path).await {
        Ok(f) => f,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to create upload file: {e}")),
    };
    let mut body = req.into_body().into_data_stream();
    let mut size: u64 = 0;
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(bytes) => {
                if let Err(e) = file.write_all(&bytes).await {
                    let _ = tokio::fs::remove_file(&path).await;
                    return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to write file: {e}"));
                }
                size += bytes.len() as u64;
            }
            Err(e) => {
                let _ = tokio::fs::remove_file(&path).await;
                return json_error(StatusCode::BAD_REQUEST, &format!("Upload failed: {e}"));
            }
        }
    }
    if let Err(e) = file.flush().await {
        let _ = tokio::fs::remove_file(&path).await;
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to save file: {e}"));
    }
    drop(file);
    if size == 0 {
        let _ = tokio::fs::remove_file(&path).await;
        return json_error(StatusCode::BAD_REQUEST, "File is empty");
    }
    Json(json!({ "id": id, "size": size })).into_response()
}

#[derive(Deserialize)]
struct VodTrReq {
    id: String,
    start: Option<f64>,
    end: Option<f64>,
    lang: Option<String>,
    beam: Option<usize>,
}

const VOD_MAX_CAPTION_CHARS: usize = 44;
const VOD_MAX_CAPTION_SECS: f64 = 6.5;
const VOD_MIN_CAPTION_SECS: f64 = 0.6;

fn caption_visible_len(s: &str) -> usize {
    s.chars().filter(|c| !c.is_whitespace()).count()
}

fn is_sentence_terminator(c: char) -> bool {
    matches!(c, '。' | '！' | '？' | '!' | '?' | '…' | '‼' | '⁉')
}

fn split_sentence_parts(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut out: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        cur.push(c);
        let is_dot_end = c == '.' && (i + 1 == chars.len() || chars[i + 1].is_whitespace());
        if is_sentence_terminator(c) || is_dot_end {
            while i + 1 < chars.len() {
                let n = chars[i + 1];
                if is_sentence_terminator(n) || n == '.' || matches!(n, '」' | '』' | '）' | ')' | '”' | '’' | '"' | '\'' | ']') {
                    i += 1;
                    cur.push(n);
                } else {
                    break;
                }
            }
            let t = cur.trim();
            if !t.is_empty() { out.push(t.to_string()); }
            cur.clear();
        }
        i += 1;
    }
    let t = cur.trim();
    if !t.is_empty() { out.push(t.to_string()); }
    out
}

fn is_hiragana(c: char) -> bool { ('\u{3040}'..='\u{309F}').contains(&c) }
fn is_katakana(c: char) -> bool { ('\u{30A0}'..='\u{30FF}').contains(&c) }
fn is_kanjiish(c: char) -> bool { ('\u{4E00}'..='\u{9FFF}').contains(&c) || ('\u{3400}'..='\u{4DBF}').contains(&c) }

// Cost of breaking a caption between chars[i] and chars[i+1]: lower is a more natural word boundary.
fn break_cost(chars: &[char], i: usize) -> f64 {
    if i + 1 >= chars.len() { return 0.0; }
    let (a, b) = (chars[i], chars[i + 1]);
    if matches!(a, '、' | '，' | ',' | '；' | ';' | '：' | ':' | '。' | '！' | '？' | '!' | '?' | '…') { return 0.0; }
    if a.is_whitespace() || b.is_whitespace() { return 0.0; }
    if a == 'ー' || b == 'ー' { return 40.0; }
    if is_hiragana(a) && (is_katakana(b) || is_kanjiish(b) || b.is_ascii_alphanumeric()) { return 1.0; }
    if is_kanjiish(a) && (is_kanjiish(b) || is_katakana(b) || b.is_ascii_alphanumeric()) { return 2.0; }
    if is_hiragana(a) && is_hiragana(b) { return 12.0; }
    if is_kanjiish(a) && is_hiragana(b) { return 20.0; }
    if is_katakana(a) && is_katakana(b) { return 25.0; }
    if is_hiragana(a) || is_katakana(a) { return 8.0; }
    10.0
}

fn split_long_caption(part: &str) -> Vec<String> {
    if caption_visible_len(part) <= VOD_MAX_CAPTION_CHARS { return vec![part.to_string()]; }
    // 1) break at commas / semicolons / colons
    let mut pieces: Vec<String> = Vec::new();
    let mut cur = String::new();
    for ch in part.chars() {
        cur.push(ch);
        if matches!(ch, '、' | '，' | ',' | '；' | ';' | '：' | ':' | '。') {
            let t = cur.trim();
            if !t.is_empty() { pieces.push(t.to_string()); }
            cur.clear();
        }
    }
    let t = cur.trim();
    if !t.is_empty() { pieces.push(t.to_string()); }
    // 2) hard-split any piece still longer than the cap (prefer spaces)
    let mut atoms: Vec<String> = Vec::new();
    for p in pieces {
        if caption_visible_len(&p) <= VOD_MAX_CAPTION_CHARS { atoms.push(p); continue; }
        let chars: Vec<char> = p.chars().collect();
        let mut start = 0;
        while start < chars.len() {
            let limit = (start + VOD_MAX_CAPTION_CHARS).min(chars.len());
            let mut end = limit;
            if end < chars.len() {
                // Prefer a word boundary close to the cap instead of cutting at an arbitrary character.
                let lo = start + (VOD_MAX_CAPTION_CHARS * 2) / 3;
                let mut best: Option<usize> = None;
                let mut best_score = f64::INFINITY;
                for i in lo..limit {
                    let score = break_cost(&chars, i) * 1.5 + (limit - (i + 1)) as f64 * 0.2;
                    if score < best_score {
                        best_score = score;
                        best = Some(i + 1);
                    }
                }
                if let Some(b) = best { end = b; }
            }
            let seg: String = chars[start..end].iter().collect();
            let s = seg.trim();
            if !s.is_empty() { atoms.push(s.to_string()); }
            start = end;
        }
    }
    // 3) greedily merge back up to the cap
    let mut out: Vec<String> = Vec::new();
    let mut buf = String::new();
    for a in atoms {
        if buf.is_empty() {
            buf = a;
        } else if caption_visible_len(&buf) + caption_visible_len(&a) <= VOD_MAX_CAPTION_CHARS {
            buf.push(' ');
            buf.push_str(&a);
        } else {
            out.push(buf);
            buf = a;
        }
    }
    if !buf.is_empty() { out.push(buf); }
    out
}

fn split_caption_parts(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    for s in split_sentence_parts(text) {
        for p in split_long_caption(&s) {
            if !p.trim().is_empty() { parts.push(p); }
        }
    }
    if parts.is_empty() && !text.trim().is_empty() { parts.push(text.trim().to_string()); }
    parts
}

// Split one caption in two at the best natural break near the middle (comma / space / sentence mark),
// falling back to the character midpoint.
fn split_text_in_two(part: &str) -> (String, String) {
    let chars: Vec<char> = part.chars().collect();
    let n = chars.len();
    if n < 4 { return (part.to_string(), String::new()); }
    let mid = n / 2;
    let lo = (n / 4).max(1);
    let hi = ((3 * n) / 4).min(n - 1);
    // Pick the most natural break near the middle: punctuation/space first, then a word boundary
    // (e.g. kana -> katakana/kanji), penalising splits inside okurigana or katakana words.
    let mut cut = mid;
    let mut best_score = f64::INFINITY;
    for i in lo..hi {
        let cand = i + 1;
        let score = break_cost(&chars, i) * 2.0 + (cand as isize - mid as isize).abs() as f64;
        if score < best_score {
            best_score = score;
            cut = cand;
        }
    }
    let a: String = chars[..cut].iter().collect();
    let b: String = chars[cut..].iter().collect();
    let (a, b) = (a.trim().to_string(), b.trim().to_string());
    if a.is_empty() || b.is_empty() { (part.to_string(), String::new()) } else { (a, b) }
}

fn join_caption_text(a: &str, b: &str) -> String {
    let need_space = a.chars().last().map_or(false, |c| c.is_ascii_alphanumeric())
        && b.chars().next().map_or(false, |c| c.is_ascii_alphanumeric());
    if need_space {
        format!("{} {}", a.trim_end(), b.trim_start())
    } else {
        format!("{}{}", a.trim_end(), b.trim_start())
    }
}

// 20 ms RMS envelope (dBFS) of the decoded chunk, used to snap sentence boundaries onto real pauses.
fn energy_envelope(pcm: &[f32]) -> Vec<f32> {
    const FRAME: usize = 320; // 20 ms at 16 kHz
    pcm.chunks(FRAME)
        .map(|f| {
            let sum: f32 = f.iter().map(|x| x * x).sum();
            let rms = (sum / (f.len().max(1) as f32)).sqrt();
            20.0 * (rms + 1e-9).log10()
        })
        .collect()
}

fn snap_to_pause(env: &[f32], t_est: f64, lo_t: f64, hi_t: f64, extract_start: f64) -> f64 {
    let frame_d = 0.02_f64;
    let idx = |t: f64| -> isize { ((t - extract_start) / frame_d).round() as isize };
    if env.is_empty() { return t_est; }
    let lo = idx((t_est - 1.2).max(lo_t)).max(0) as usize;
    let hi_cap = env.len() as isize - 1;
    let hi = idx((t_est + 1.2).min(hi_t)).min(hi_cap);
    if hi <= lo as isize + 2 { return t_est; }
    let hi = hi as usize;
    let mut sorted: Vec<f32> = env[lo..=hi].to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let median = sorted[sorted.len() / 2];
    let (mut min_i, mut min_v) = (lo, env[lo]);
    for (i, &v) in env.iter().enumerate().take(hi + 1).skip(lo) {
        if v < min_v { min_v = v; min_i = i; }
    }
    if min_v > median - 5.0 { return t_est; }
    let mut end_i = min_i;
    while end_i + 1 <= hi && env[end_i + 1] < median - 4.0 { end_i += 1; }
    let t = extract_start + (end_i as f64 + 0.5) * frame_d;
    t.clamp(lo_t, hi_t)
}

const DEFAULT_VOD_AUDIO_FILTER: &str = "highpass=f=120,lowpass=f=5500";
const VOD_VAD_PAUSE_MERGE: f64 = 0.30; // speech spans closer than this are one utterance
const VOD_VAD_WINDOW_GAP: f64 = 0.80;  // pack utterances into a window across pauses up to this
const VOD_VAD_WINDOW_MAX: f64 = 10.0;  // target max window length (seconds)
const VOD_VAD_WINDOW_PAD: f64 = 0.08;  // extra audio before/after a window
const VOD_VAD_ALT_PREROLL: f64 = 0.8; // second decode of a weak window uses a shorter pre-roll (different boundary)

fn silero_speech_spans(vad: &tinyasr::Vad, pcm: &[f32], base_t: f64, start: f64, end: f64) -> Vec<(f64, f64)> {
    const CH: usize = 512; // silero_vad.onnx takes 512 samples (32 ms) at a time
    let mut state = tinyasr::VadState::new();
    let mut spans: Vec<(f64, f64)> = Vec::new();
    let mut cur: Option<f64> = None;
    let mut in_speech = false;
    for (i, ch) in pcm.chunks_exact(CH).enumerate() {
        let p = vad.chunk(&mut state, ch);
        let on = p > 0.5 || (in_speech && p > 0.35);
        let t0 = base_t + (i * CH) as f64 / 16_000.0;
        let t1 = t0 + CH as f64 / 16_000.0;
        if on && !in_speech {
            cur = Some(t0);
        } else if !on && in_speech {
            if let Some(a) = cur.take() {
                let (a, b) = (a.max(start), t1.min(end));
                if b - a >= 0.05 { spans.push((a, b)); }
            }
        }
        in_speech = on;
    }
    if let Some(a) = cur {
        let end_t = base_t + (pcm.len() / CH * CH) as f64 / 16_000.0;
        let (a, b) = (a.max(start), end_t.min(end));
        if b - a >= 0.05 { spans.push((a, b)); }
    }
    spans
}

// Group VAD speech intervals into transcription windows: nearby spans form one utterance, utterances are packed
// into windows separated by real pauses so every window's text is anchored to the audio it was decoded from.
fn vad_speech_windows(spans: &[(f64, f64)], pause_merge: f64, gap_max: f64, max_len: f64) -> Vec<(f64, f64)> {
    let mut sorted: Vec<(f64, f64)> = spans.iter().copied().filter(|(a, b)| *b > *a + 0.02).collect();
    if sorted.is_empty() { return Vec::new(); }
    sorted.sort_by(|x, y| x.0.total_cmp(&y.0));
    let mut utts: Vec<(f64, f64)> = Vec::new();
    for (a, b) in sorted {
        if let Some(last) = utts.last_mut() {
            if a - last.1 < pause_merge {
                last.1 = last.1.max(b);
                continue;
            }
        }
        utts.push((a, b));
    }
    let mut windows: Vec<(f64, f64)> = Vec::new();
    for (a, b) in utts {
        if let Some(w) = windows.last_mut() {
            if a - w.1 <= gap_max && b - w.0 <= max_len {
                w.1 = b;
                continue;
            }
        }
        windows.push((a, b));
    }
    windows
}

// A window whose captions cover too little of its speech duration is decoded a second time with a
// different pre-roll boundary; the alternate decode often recovers phrases the first one missed.
fn window_needs_second_pass(captions: &[(f64, f64, String)], a: f64, b: f64) -> bool {
    let dur = (b - a).max(0.1);
    let cap_time = interval_union_len(captions.iter().map(|(s, e, _)| ((*s).max(a), (*e).min(b))).filter(|(s, e)| e > s).collect());
    let chars: usize = captions.iter().map(|(_, _, t)| caption_visible_len(t)).sum();
    cap_time < 0.40 * dur || (chars as f64) < 2.0 * dur
}

// Final caption list over a whole chunk: resolve overlaps introduced by window edges, cap each caption's
// duration, and merge/extend very short captions so none flashes by.
fn finalize_vod_captions(mut captions: Vec<(f64, f64, String)>) -> Vec<(f64, f64, String)> {
    captions.retain(|(s, e, t)| *e > *s + 0.01 && !t.trim().is_empty());
    captions.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut fixed: Vec<(f64, f64, String)> = Vec::new();
    for (s, e, t) in captions {
        if let Some(prev) = fixed.last() {
            if s < prev.1 - 0.02 {
                let s2 = prev.1;
                if e <= s2 + 0.05 { continue; }
                fixed.push((s2, e, t));
                continue;
            }
        }
        fixed.push((s, e, t));
    }
    for _ in 0..6 {
        let mut changed = false;
        let mut next: Vec<(f64, f64, String)> = Vec::new();
        for (s, e, p) in fixed.into_iter() {
            if e - s > VOD_MAX_CAPTION_SECS && caption_visible_len(&p) > 8 {
                let (a, b) = split_text_in_two(&p);
                if !b.is_empty() {
                    let wa = caption_visible_len(&a).max(1) as f64;
                    let wb = caption_visible_len(&b).max(1) as f64;
                    let mid = s + (e - s) * (wa / (wa + wb));
                    next.push((s, mid, a));
                    next.push((mid, e, b));
                    changed = true;
                    continue;
                }
            }
            next.push((s, e, p));
        }
        fixed = next;
        if !changed { break; }
    }
    let merge_gap = 0.12_f64;
    let mut i = 0usize;
    while i < fixed.len() {
        if fixed[i].1 - fixed[i].0 < VOD_MIN_CAPTION_SECS {
            let cur_len = caption_visible_len(&fixed[i].2);
            if i > 0 {
                let gap = fixed[i].0 - fixed[i - 1].1;
                let combined_dur = fixed[i].1 - fixed[i - 1].0;
                if gap.abs() <= merge_gap && caption_visible_len(&fixed[i - 1].2) + cur_len <= VOD_MAX_CAPTION_CHARS
                    && combined_dur <= VOD_MAX_CAPTION_SECS {
                    let (s0, _, t0) = fixed.remove(i - 1);
                    let (_, e1, t1) = fixed.remove(i - 1);
                    fixed.insert(i - 1, (s0, e1, join_caption_text(&t0, &t1)));
                    i = i.saturating_sub(1);
                    continue;
                }
            }
            if i + 1 < fixed.len() {
                let gap = fixed[i + 1].0 - fixed[i].1;
                let combined_dur = fixed[i + 1].1 - fixed[i].0;
                if gap.abs() <= merge_gap && cur_len + caption_visible_len(&fixed[i + 1].2) <= VOD_MAX_CAPTION_CHARS
                    && combined_dur <= VOD_MAX_CAPTION_SECS {
                    let (s0, _, t0) = fixed.remove(i);
                    let (_, e1, t1) = fixed.remove(i);
                    fixed.insert(i, (s0, e1, join_caption_text(&t0, &t1)));
                    continue;
                }
            }
            let mut new_end = fixed[i].0 + VOD_MIN_CAPTION_SECS;
            if i + 1 < fixed.len() {
                new_end = new_end.min(fixed[i + 1].0 - 0.02).max(fixed[i].0 + 0.02);
            }
            fixed[i].1 = new_end;
        }
        i += 1;
    }
    let mut out: Vec<(f64, f64, String)> = Vec::new();
    for (s, e, t) in fixed {
        if let Some(prev) = out.last() {
            if s < prev.1 - 0.02 { continue; }
        }
        if e > s + 0.01 { out.push((s, e, t)); }
    }
    out
}

const VOD_MERGE_MAX_GAP: f64 = 0.6;
const VOD_MERGE_SHORT_SECS: f64 = 1.0;
const VOD_MERGE_SHORT_CHARS: usize = 8;

// Consecutive very short captions ("えっ" + "そうなんだ。") flash by faster than anyone can read.
// Join them into one caption when they are close in time and still fit the overlay limits.
fn merge_short_adjacent_captions(captions: Vec<(f64, f64, String)>) -> Vec<(f64, f64, String)> {
    let mut out: Vec<(f64, f64, String)> = Vec::new();
    for (s, e, t) in captions {
        if let Some(last) = out.last_mut() {
            let gap = s - last.1;
            let dur_a = last.1 - last.0;
            let dur_b = e - s;
            let len_a = caption_visible_len(&last.2);
            let len_b = caption_visible_len(&t);
            let combined_dur = e - last.0;
            let short = dur_a < VOD_MERGE_SHORT_SECS || len_a < VOD_MERGE_SHORT_CHARS
                || dur_b < VOD_MERGE_SHORT_SECS || len_b < VOD_MERGE_SHORT_CHARS;
            if gap >= -0.05
                && gap <= VOD_MERGE_MAX_GAP
                && short
                && len_a + len_b <= VOD_MAX_CAPTION_CHARS
                && combined_dur <= VOD_MAX_CAPTION_SECS
            {
                let merged = join_caption_text(&last.2, &t);
                last.1 = e;
                last.2 = merged;
                continue;
            }
        }
        out.push((s, e, t));
    }
    out
}

fn parse_vod_audio_filter(raw: &str) -> Option<String> {
    let f = raw.trim();
    if f.is_empty() || f.eq_ignore_ascii_case("none") || f.eq_ignore_ascii_case("off") {
        None
    } else {
        Some(f.to_string())
    }
}

/// Raw VOD audio filter string: UI Custom override if set, else env VS_VOD_AUDIO_FILTER, else the default.
fn vod_audio_filter_raw() -> String {
    if let Some(s) = SETTINGS.get() {
        if let Some(raw) = &s.read().unwrap().vod_audio_filter {
            return raw.clone();
        }
    }
    std::env::var("VS_VOD_AUDIO_FILTER").unwrap_or_else(|_| DEFAULT_VOD_AUDIO_FILTER.to_string())
}

fn vod_audio_filter() -> Option<String> {
    parse_vod_audio_filter(&vod_audio_filter_raw())
}

fn is_match_char(c: char) -> bool {
    !c.is_whitespace()
        && !matches!(c, '、' | '。' | '，' | ',' | '．' | '.' | '！' | '？' | '!' | '?' | '…' | '「' | '」' | '『' | '』' | '（' | '）' | '(' | ')' | '・' | 'ー' | '〜' | '~')
}

fn norm_match_chars(s: &str) -> Vec<char> {
    s.chars().filter(|c| is_match_char(*c)).flat_map(|c| c.to_lowercase()).collect()
}

fn lcs_len(a: &[char], b: &[char]) -> usize {
    let mut prev = vec![0usize; b.len() + 1];
    let mut cur = vec![0usize; b.len() + 1];
    for &ca in a {
        cur[0] = 0;
        for (j, &cb) in b.iter().enumerate() {
            cur[j + 1] = if ca == cb { prev[j] + 1 } else { cur[j].max(prev[j + 1]) };
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[b.len()]
}

fn caption_sim(a: &[char], b: &[char]) -> f64 {
    2.0 * lcs_len(a, b) as f64 / (a.len() + b.len()).max(1) as f64
}

fn interval_union_len(mut iv: Vec<(f64, f64)>) -> f64 {
    iv.retain(|(a, b)| *b > *a);
    iv.sort_by(|x, y| x.0.total_cmp(&y.0));
    let mut total = 0.0;
    let mut cur: Option<(f64, f64)> = None;
    for (a, b) in iv {
        match cur {
            Some((ca, cb)) if a <= cb + 1e-6 => cur = Some((ca, cb.max(b))),
            Some((ca, cb)) => {
                total += cb - ca;
                cur = Some((a, b));
            }
            None => cur = Some((a, b)),
        }
    }
    if let Some((ca, cb)) = cur {
        total += cb - ca;
    }
    total
}

// Merge the windowed pass (primary: accurate timing) with the whole-chunk pass (secondary: phrases the
// short windows missed). A secondary caption is dropped when the primary pass already covers its text
// nearby or primary captions already occupy its time.
fn merge_caption_passes(primary: Vec<(f64, f64, String)>, secondary: Vec<(f64, f64, String)>) -> Vec<(f64, f64, String)> {
    let p_norm: Vec<Vec<char>> = primary.iter().map(|c| norm_match_chars(&c.2)).collect();
    let mut kept = primary.clone();
    for (a, b, t) in secondary {
        let an = norm_match_chars(&t);
        if an.is_empty() {
            continue;
        }
        let mut near: Vec<&(f64, f64, String)> = primary.iter().filter(|(ps, pe, _)| *pe > a - 5.0 && *ps < b + 5.0).collect();
        near.sort_by(|x, y| x.0.total_cmp(&y.0));
        let comb: Vec<char> = near.iter().flat_map(|c| norm_match_chars(&c.2)).collect();
        let cov = lcs_len(&an, &comb) as f64 / an.len() as f64;
        let best = p_norm.iter().map(|pn| caption_sim(&an, pn)).fold(0.0, f64::max);
        if cov >= 0.55 || best >= 0.60 {
            continue;
        }
        let overlaps: Vec<&(f64, f64, String)> = primary.iter().filter(|(ps, pe, _)| b.min(*pe) - a.max(*ps) > 0.15).collect();
        if !overlaps.is_empty() {
            let mut similar = false;
            let mut occ: Vec<(f64, f64)> = Vec::new();
            for (os, oe, ot) in overlaps {
                let on = norm_match_chars(ot);
                if caption_sim(&an, &on) >= 0.45 {
                    similar = true;
                    break;
                }
                occ.push((a.max(*os), b.min(*oe)));
            }
            if similar || interval_union_len(occ) > 0.5 * (b - a) {
                continue;
            }
        }
        kept.push((a, b, t));
    }
    kept.sort_by(|x, y| x.0.total_cmp(&y.0));
    let mut out: Vec<(f64, f64, String)> = Vec::new();
    for (a, b, t) in kept {
        if let Some(prev) = out.last() {
            if a < prev.1 - 0.02 {
                let a2 = prev.1;
                if b <= a2 + 0.05 {
                    continue;
                }
                out.push((a2, b, t));
                continue;
            }
        }
        out.push((a, b, t));
    }
    out
}

// Remove text a window repeated from the end of the previous caption (its pre-roll context).
fn trim_dup_prefix(prev: &str, cur: &str) -> String {
    let p = norm_match_chars(prev);
    let mut pairs: Vec<(usize, char)> = Vec::new();
    for (idx, c) in cur.char_indices() {
        if is_match_char(c) {
            if let Some(lc) = c.to_lowercase().next() {
                pairs.push((idx, lc));
            }
        }
    }
    let cnorm: Vec<char> = pairs.iter().map(|x| x.1).collect();
    let max_l = p.len().min(cnorm.len()).min(12);
    for l in (2..=max_l).rev() {
        if p[p.len() - l..] == cnorm[..l] {
            let (idx, _) = pairs[l - 1];
            let cut = idx + cur[idx..].chars().next().map(|c| c.len_utf8()).unwrap_or(0);
            let rest = cur[cut..].trim_start_matches(|c: char| c.is_whitespace() || matches!(c, '、' | ',' | '，'));
            if !rest.is_empty() {
                return rest.to_string();
            }
        }
    }
    cur.to_string()
}

fn boundary_is_mid_word(prev: &str, next: &str) -> bool {
    let a = prev.trim_end().chars().last();
    let b = next.trim_start().chars().next();
    match (a, b) {
        (Some(a), Some(b)) => {
            if matches!(a, '、' | '。' | '，' | ',' | '!' | '?' | '！' | '？' | '…' | '」' | '』' | '）' | ')') { return false; }
            if a.is_whitespace() || b.is_whitespace() { return false; }
            (is_hiragana(a) && is_hiragana(b))
                || (is_kanjiish(a) && is_hiragana(b))
                || (is_katakana(a) && is_katakana(b))
                || (a.is_ascii_alphanumeric() && b.is_ascii_alphanumeric())
        }
        _ => false,
    }
}

// Adjacent captions from different windows can split inside a word ("相も変わら" + "ずシークレット...").
// Merge them when they fit the caption limits, otherwise move the boundary to a natural word break.
fn repair_word_splits(caps: &mut Vec<(f64, f64, String)>) {
    let mut i = 0usize;
    while i + 1 < caps.len() {
        if (caps[i + 1].0 - caps[i].1).abs() > 0.15 {
            i += 1;
            continue;
        }
        let prev_t = caps[i].2.clone();
        let next_t = caps[i + 1].2.clone();
        let mid_word = boundary_is_mid_word(&prev_t, &next_t);
        if !mid_word {
            i += 1;
            continue;
        }
        let combined = join_caption_text(&prev_t, &next_t);
        let combined_len = caption_visible_len(&combined);
        let total_dur = caps[i + 1].1 - caps[i].0;
        if combined_len <= VOD_MAX_CAPTION_CHARS && total_dur <= VOD_MAX_CAPTION_SECS {
            caps[i].2 = combined;
            caps[i].1 = caps[i + 1].1;
            caps.remove(i + 1);
            continue;
        }
        let (a, b) = split_text_in_two(&combined);
        if !b.is_empty() && (a != prev_t || b != next_t) {
            let wa = caption_visible_len(&a).max(1) as f64;
            let wb = caption_visible_len(&b).max(1) as f64;
            let cut_t = caps[i].0 + total_dur * (wa / (wa + wb));
            let s = caps[i].0;
            let e = caps[i + 1].1;
            caps[i] = (s, cut_t, a);
            caps[i + 1] = (cut_t, e, b);
            i += 1;
            continue;
        }
        i += 1;
    }
}

// A Japanese model occasionally hallucinates a short Latin-only phrase on noisy audio ("Who talked about?").
fn is_latin_only_hallucination(text: &str) -> bool {
    let has_ja = text.chars().any(|c| ('\u{3040}'..='\u{30FF}').contains(&c) || ('\u{4E00}'..='\u{9FFF}').contains(&c));
    if has_ja {
        return false;
    }
    text.split_whitespace().count() >= 2 && text.chars().any(|c| c.is_ascii_alphabetic())
}

fn vod_transcribe_blocking(
    path: &PathBuf,
    start: f64,
    end: f64,
    lang_req: &str,
    beam: usize,
    models: &[&'static ModelEntry],
    lid_model: Option<&lid::Model>,
    vad: Option<&tinyasr::Vad>,
    default_lang: &str,
) -> Result<Value, (StatusCode, String)> {
    let t_all = Instant::now();
    // Always decode a short pre-roll before the requested chunk so the first sentence has context.
    let pre = 2.0_f64.min(start.max(0.0));
    let extract_start = start - pre;
    let dur = (end - extract_start).max(0.5).min(185.0);
    let ss_s = format!("{extract_start:.3}");
    let dur_s = format!("{dur:.3}");
    let path_s = path.to_string_lossy().into_owned();
    let mut ff_args: Vec<String> = vec![
        "-nostdin".into(), "-hide_banner".into(), "-loglevel".into(), "error".into(),
        "-ss".into(), ss_s, "-t".into(), dur_s, "-i".into(), path_s,
    ];
    // VOD audio pre-filter: softens background music / hiss before ASR. Override with VS_VOD_AUDIO_FILTER
    // (any ffmpeg -af expression; "none" or "off" disables it).
    if let Some(f) = vod_audio_filter() {
        ff_args.push("-af".into());
        ff_args.push(f);
    }
    ff_args.extend(["-vn", "-ac", "1", "-ar", "16000", "-f", "f32le", "pipe:1"].iter().map(|s| s.to_string()));
    let ff = std::process::Command::new("ffmpeg")
        .args(&ff_args)
        .output()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to run ffmpeg (ffmpeg must be installed in the container): {e}")))?;
    if !ff.status.success() {
        let err = String::from_utf8_lossy(&ff.stderr);
        return Err((StatusCode::UNPROCESSABLE_ENTITY, format!("ffmpeg could not read the file: {}", err.trim().chars().take(300).collect::<String>())));
    }
    let pcm: Vec<f32> = ff.stdout.chunks_exact(4).map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]])).collect();
    if pcm.is_empty() {
        return Err((StatusCode::UNPROCESSABLE_ENTITY, "No audio in the requested time range".to_string()));
    }
    let requested = if lang_req.trim().is_empty() { default_lang.to_string() } else { lang_req.trim().to_ascii_lowercase() };
    let (lang, detected, prob) = if requested == "auto" {
        let lid = lid_model.ok_or((StatusCode::BAD_REQUEST, "Language detection model (tinylid.bin) is missing".to_string()))?;
        let mut cands: Vec<String> = Vec::new();
        for entry in models.iter().copied() {
            for l in &entry.langs {
                let base = l.split('-').next().unwrap_or(l).to_ascii_lowercase();
                if !base.is_empty() && !cands.iter().any(|x| x == &base) {
                    cands.push(base);
                }
            }
        }
        let cand_refs: Vec<&str> = cands.iter().map(|s| s.as_str()).collect();
        let (det, p) = lid.detect(&pcm, &cand_refs).ok_or((StatusCode::UNPROCESSABLE_ENTITY, "Could not detect language from audio (no speech?)".to_string()))?;
        (det.to_ascii_lowercase(), true, Some(p))
    } else {
        (requested, false, None)
    };
    let entry = models.iter().copied().find(|m| m.has_lang(&lang))
        .ok_or((StatusCode::BAD_REQUEST, format!("No model available for language {lang}")))?;
    // Recorded audio: full-context Transcription, run on short speech-anchored windows found by Silero VAD
    // instead of one 60 s pass. Long passes drift when the recognizer skips a phrase inside a piece (the
    // remaining text is then spread over speech it does not cover); separate windows keep each caption tied
    // to the audio it was decoded from and recover phrases long passes miss.
    let env = energy_envelope(&pcm);
    let mut raw_caps: Vec<(f64, f64, String)> = Vec::new();
    let finalized;
    {
        let push_piece = |ws: Vec<Word>, base_t: f64, win_start: f64, win_end: f64, out: &mut Vec<(f64, f64, String)>| {
            let text = join_words(&ws);
            if text.trim().is_empty() { return; }
            let st0 = ws.first().map(|w| w.start as f64).unwrap_or(0.0) + base_t;
            let en0 = ws.last().map(|w| w.end as f64).unwrap_or(0.0) + base_t;
            if en0 <= win_start - 0.05 || st0 >= win_end { return; }
            let st = st0.max(win_start);
            let en = en0.min(win_end);
            if en - st < 0.05 { return; }
            // Split long pieces into caption-sized parts (sentence punctuation first, then commas / 44-char cap);
            // time is divided by visible character count and snapped onto the nearest pause in the audio.
            let parts = split_caption_parts(&text);
            let total_w: f64 = parts.iter().map(|p| caption_visible_len(p).max(1) as f64).sum::<f64>().max(1.0);
            let mut acc = 0.0_f64;
            let mut prev_t = st;
            for (i, part) in parts.iter().enumerate() {
                let w = caption_visible_len(part).max(1) as f64;
                acc += w;
                let last = i + 1 == parts.len();
                let mut t_end = if last { en } else { st + (en - st) * (acc / total_w) };
                if !last {
                    let lo_t = prev_t + 0.3;
                    let hi_t = (en - 0.3).max(lo_t);
                    t_end = snap_to_pause(&env, t_end, lo_t, hi_t, extract_start);
                    if t_end < lo_t { t_end = lo_t; }
                    if t_end > hi_t { t_end = hi_t; }
                    t_end = t_end.max(prev_t + 0.05).min(en - 0.05);
                }
                if t_end > prev_t {
                    out.push((prev_t, t_end, part.clone()));
                }
                prev_t = t_end;
            }
        };
        let run_window = |a: f64, b: f64, pre_roll: f64, out: &mut Vec<(f64, f64, String)>| -> Result<(), (StatusCode, String)> {
            let (sub_start_t, win_start) = if a <= start + 0.05 {
                (extract_start, start)
            } else {
                ((a - pre_roll).max(extract_start), a)
            };
            let sub_end_t = (b + VOD_VAD_WINDOW_PAD).min(end);
            let s0 = ((sub_start_t - extract_start) * 16_000.0).round().max(0.0) as usize;
            let s1 = (((sub_end_t - extract_start) * 16_000.0).round().max(0.0) as usize).min(pcm.len());
            if s1 <= s0 + 160 { return Ok(()); }
            let slice = &pcm[s0..s1];
            let base_t = extract_start + s0 as f64 / 16_000.0;
            let win_end = b.min(end);
            let mut tr = tinyasr::Transcription::new(&entry.models, &lang, beam.clamp(1, 16))
                .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
            for ch in slice.chunks(16_000) {
                tr.push(ch);
                while let Some(ws) = tr.next() {
                    push_piece(ws, base_t, win_start, win_end, out);
                }
            }
            tr.finish();
            while let Some(ws) = tr.next() {
                push_piece(ws, base_t, win_start, win_end, out);
            }
            Ok(())
        };
        let spans = match vad {
            Some(v) if !pcm.is_empty() => silero_speech_spans(v, &pcm, extract_start, start, end),
            _ => Vec::new(),
        };
        let windows = vad_speech_windows(&spans, VOD_VAD_PAUSE_MERGE, VOD_VAD_WINDOW_GAP, VOD_VAD_WINDOW_MAX);
        for (a, b) in &windows {
            let mut one: Vec<(f64, f64, String)> = Vec::new();
            run_window(*a, *b, 2.0, &mut one)?;
            if window_needs_second_pass(&one, *a, *b) {
                let mut alt: Vec<(f64, f64, String)> = Vec::new();
                run_window(*a, *b, VOD_VAD_ALT_PREROLL, &mut alt)?;
                // Alternate decode only fills time the first decode left empty (no duplicate captions).
                for (s, e, t) in alt {
                    let overlaps = one.iter().any(|(ps, pe, _)| e.min(*pe) - s.max(*ps) > 0.12);
                    if !overlaps {
                        one.push((s, e, t));
                    }
                }
            }
            raw_caps.extend(one);
        }
        // The whole-chunk pass fills phrases the short windows missed; windows keep their better timing.
        let mut base_caps: Vec<(f64, f64, String)> = Vec::new();
        run_window(start, end, 2.0, &mut base_caps)?;
        finalized = if windows.is_empty() {
            finalize_vod_captions(base_caps)
        } else {
            let win_caps = finalize_vod_captions(std::mem::take(&mut raw_caps));
            let base_final = finalize_vod_captions(base_caps);
            finalize_vod_captions(merge_caption_passes(win_caps, base_final))
        };
    }
    let mut finalized = finalized;
    if lang == "ja" || lang.starts_with("ja-") {
        finalized.retain(|(_, _, t)| !is_latin_only_hallucination(t));
    }
    for i in 1..finalized.len() {
        let prev = finalized[i - 1].2.clone();
        let cur = finalized[i].2.clone();
        finalized[i].2 = trim_dup_prefix(&prev, &cur);
    }
    repair_word_splits(&mut finalized);
    finalized = merge_short_adjacent_captions(finalized);
    let mut segments: Vec<Value> = Vec::with_capacity(finalized.len());
    for (s, e, part) in finalized {
        segments.push(json!({
            "start": (s.max(0.0) * 1000.0).round() / 1000.0,
            "end": (e.max(0.0001) * 1000.0).round() / 1000.0,
            "text": part
        }));
    }
    segments.sort_by(|a, b| a["start"].as_f64().unwrap_or(0.0).total_cmp(&b["start"].as_f64().unwrap_or(0.0)));
    Ok(json!({
        "segments": segments,
        "lang": lang,
        "detected": detected,
        "prob": prob,
        "ms": t_all.elapsed().as_millis() as u64,
    }))
}

async fn vod_transcribe_handler(State(st): State<AppState>, Json(req): Json<VodTrReq>) -> Response {
    let id = req.id.trim().to_string();
    if !valid_vod_id(&id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid upload id");
    }
    let path = vod_dir().join(&id);
    if !tokio::fs::metadata(&path).await.map(|m| m.is_file()).unwrap_or(false) {
        return json_error(StatusCode::NOT_FOUND, "Uploaded file not found (it may have been deleted or the server restarted)");
    }
    let start = req.start.unwrap_or(0.0);
    let end = req.end.unwrap_or(start + 60.0);
    if !start.is_finite() || !end.is_finite() || start < 0.0 || end <= start {
        return json_error(StatusCode::BAD_REQUEST, "invalid time range");
    }
    let end = end.min(start + 180.0);
    let lang_req = req.lang.unwrap_or_else(|| st.default_lang.clone());
    let beam = req.beam.unwrap_or(6);
    let models = registry_snapshot(&st.models);
    let lid = st.lid_model.clone();
    let vad = st.vad.clone();
    let default_lang = st.default_lang.clone();
    let r = tokio::task::spawn_blocking(move || {
        vod_transcribe_blocking(&path, start, end, &lang_req, beam, &models, lid.as_deref(), vad.as_deref(), &default_lang)
    }).await;
    match r {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err((status, msg))) => json_error(status, &msg),
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("VOD worker error: {e}")),
    }
}

fn set_model_notify(st: &AppState) {
    let entries = registry_snapshot(&st.models);
    let langs = primary_lang_codes(&entries, &st.default_lang);
    let _ = st.bus.send(json!({ "type": "models", "langs": langs, "auto": st.lid_model.is_some() }).to_string());
}

// ---------------------------------------------------------------------------
// Model management API (list / upload / toggle / delete) — managed from the web UI
// ---------------------------------------------------------------------------

static MODEL_SEQ: AtomicU64 = AtomicU64::new(1);

fn valid_model_filename(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && !name.starts_with('.')
        && name.ends_with(".tzf")
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_')
}

fn models_payload(st: &AppState) -> Value {
    let entries = registry_snapshot(&st.models);
    let mstate = read_models_state(&st.models_dir);
    let mut files: Vec<PathBuf> = std::fs::read_dir(&st.models_dir)
        .map(|rd| rd.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default();
    files.retain(|p| p.extension().and_then(|x| x.to_str()).map(|x| x.eq_ignore_ascii_case("tzf")).unwrap_or(false));
    files.sort();
    let mut models: Vec<Value> = Vec::new();
    for p in files {
        let file = p.file_name().and_then(|x| x.to_str()).unwrap_or("").to_string();
        let active = entries.iter().find(|e| e.file == file).copied();
        let langs: Vec<String> = match active {
            Some(e) => e.langs.clone(),
            None => mstate.meta.get(&file).cloned().unwrap_or_default(),
        };
        let primary: Vec<String> = {
            let mut out: Vec<String> = Vec::new();
            for l in &langs {
                let base = l.split('-').next().unwrap_or(l).to_ascii_lowercase();
                if !base.is_empty() && !out.contains(&base) { out.push(base); }
            }
            out
        };
        let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
        models.push(json!({
            "file": file,
            "enabled": active.is_some(),
            "langs": langs,
            "primary_langs": primary,
            "size": size,
        }));
    }
    json!({
        "models": models,
        "langs": primary_lang_codes(&entries, &st.default_lang),
        "auto": st.lid_model.is_some(),
        "catalog": model_catalog_json(),
    })
}

async fn models_list_handler(State(st): State<AppState>) -> Json<Value> {
    Json(models_payload(&st))
}

#[derive(Deserialize)]
struct ModelToggleReq {
    file: String,
    enabled: bool,
}

async fn models_toggle_handler(State(st): State<AppState>, Json(req): Json<ModelToggleReq>) -> Response {
    let file = req.file.trim().to_string();
    if !valid_model_filename(&file) {
        return json_error(StatusCode::BAD_REQUEST, "invalid model filename");
    }
    let path = st.models_dir.join(&file);
    if !path.is_file() {
        return json_error(StatusCode::NOT_FOUND, "Model file not found");
    }
    let mut mstate = read_models_state(&st.models_dir);
    if req.enabled {
        let already = registry_snapshot(&st.models).iter().any(|e| e.file == file);
        if !already {
            let p = path.clone();
            let label = file.clone();
            let vad = st.vad_path.clone();
            let threads = st.threads;
            let loaded = tokio::task::spawn_blocking(move || load_model_entry(&p, &label, &vad, threads)).await;
            match loaded {
                Ok(Ok(entry)) => {
                    let langs = entry.langs.clone();
                    if let Ok(mut reg) = st.models.write() {
                        reg.retain(|e| e.file != file);
                        reg.push(entry);
                    }
                    mstate.disabled.retain(|x| x != &file);
                    mstate.meta.insert(file.clone(), langs);
                    if let Err(e) = write_models_state(&st.models_dir, &mstate) {
                        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e);
                    }
                }
                Ok(Err(e)) => return json_error(StatusCode::UNPROCESSABLE_ENTITY, &e),
                Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("model worker error: {e}")),
            }
        }
    } else {
        let active_count = registry_snapshot(&st.models).len();
        if active_count <= 1 {
            return json_error(StatusCode::BAD_REQUEST, "At least one model must stay enabled");
        }
        if let Ok(mut reg) = st.models.write() {
            reg.retain(|e| e.file != file);
        }
        if !mstate.disabled.iter().any(|x| x == &file) {
            mstate.disabled.push(file.clone());
        }
        if let Err(e) = write_models_state(&st.models_dir, &mstate) {
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e);
        }
    }
    set_model_notify(&st);
    Json(models_payload(&st)).into_response()
}

#[derive(Deserialize)]
struct ModelFileReq {
    file: String,
}

async fn models_delete_handler(State(st): State<AppState>, Json(req): Json<ModelFileReq>) -> Response {
    let file = req.file.trim().to_string();
    if !valid_model_filename(&file) {
        return json_error(StatusCode::BAD_REQUEST, "invalid model filename");
    }
    let path = st.models_dir.join(&file);
    if !path.is_file() {
        return json_error(StatusCode::NOT_FOUND, "Model file not found");
    }
    let total_files = std::fs::read_dir(&st.models_dir).map(|rd| rd.filter_map(|e| e.ok()).filter(|e| e.path().extension().and_then(|x| x.to_str()).map(|x| x.eq_ignore_ascii_case("tzf")).unwrap_or(false)).count()).unwrap_or(0);
    if total_files <= 1 {
        return json_error(StatusCode::BAD_REQUEST, "Cannot delete — at least one model file must remain");
    }
    if let Ok(mut reg) = st.models.write() {
        reg.retain(|e| e.file != file);
    }
    if let Err(e) = tokio::fs::remove_file(&path).await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to delete file: {e}"));
    }
    let mut mstate = read_models_state(&st.models_dir);
    mstate.disabled.retain(|x| x != &file);
    mstate.meta.remove(&file);
    if let Err(e) = write_models_state(&st.models_dir, &mstate) {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e);
    }
    set_model_notify(&st);
    Json(models_payload(&st)).into_response()
}

#[derive(Deserialize)]
struct ModelUploadQuery {
    name: Option<String>,
}

async fn models_upload_handler(State(st): State<AppState>, Query(q): Query<ModelUploadQuery>, req: Request) -> Response {
    let raw = q.name.unwrap_or_default();
    let raw = raw.trim().to_string();
    if raw.is_empty() || raw.contains('/') || raw.contains('\\') || raw.contains("..") {
        return json_error(StatusCode::BAD_REQUEST, "invalid filename");
    }
    let (final_name, gz) = if raw.to_ascii_lowercase().ends_with(".tzf.gz") {
        (raw[..raw.len() - 3].to_string(), true)
    } else if raw.to_ascii_lowercase().ends_with(".tzf") {
        (raw.clone(), false)
    } else {
        return json_error(StatusCode::BAD_REQUEST, "Only .tzf or .tzf.gz files are supported");
    };
    if !valid_model_filename(&final_name) {
        return json_error(StatusCode::BAD_REQUEST, "Invalid filename (use letters, digits, . - _ and end with .tzf)");
    }
    let seq = MODEL_SEQ.fetch_add(1, Ordering::Relaxed);
    let temp_path = st.models_dir.join(format!(".upload-{seq}.part"));
    let tzf_path = st.models_dir.join(format!(".upload-{seq}.tzf"));
    let mut file = match tokio::fs::File::create(&temp_path).await {
        Ok(f) => f,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to create temp file: {e}")),
    };
    let mut body = req.into_body().into_data_stream();
    let mut size: u64 = 0;
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(bytes) => {
                if let Err(e) = file.write_all(&bytes).await {
                    drop(file); let _ = tokio::fs::remove_file(&temp_path).await;
                    return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to write file: {e}"));
                }
                size += bytes.len() as u64;
            }
            Err(e) => {
                drop(file); let _ = tokio::fs::remove_file(&temp_path).await;
                return json_error(StatusCode::BAD_REQUEST, &format!("Upload failed: {e}"));
            }
        }
    }
    let _ = file.flush().await;
    drop(file);
    if size == 0 {
        let _ = tokio::fs::remove_file(&temp_path).await;
        return json_error(StatusCode::BAD_REQUEST, "File is empty");
    }
    if gz {
        let tp = temp_path.clone();
        let dest = tzf_path.clone();
        let dec = tokio::task::spawn_blocking(move || -> Result<(), String> {
            let out = std::fs::File::create(&dest).map_err(|e| e.to_string())?;
            let status = std::process::Command::new("gzip").arg("-dc").arg(&tp).stdout(std::process::Stdio::from(out)).status().map_err(|e| format!("Failed to run gzip: {e}"))?;
            if !status.success() { return Err("Failed to decompress .gz (file may be corrupted)".to_string()); }
            Ok(())
        }).await;
        let _ = tokio::fs::remove_file(&temp_path).await;
        match dec {
            Ok(Ok(())) => {}
            Ok(Err(e)) => { let _ = tokio::fs::remove_file(&tzf_path).await; return json_error(StatusCode::UNPROCESSABLE_ENTITY, &e); }
            Err(e) => { let _ = tokio::fs::remove_file(&tzf_path).await; return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("gzip worker error: {e}")); }
        }
    } else if let Err(e) = tokio::fs::rename(&temp_path, &tzf_path).await {
        let _ = tokio::fs::remove_file(&temp_path).await;
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to prepare file: {e}"));
    }
    // Validate by actually loading the model before replacing any existing file.
    let vp = tzf_path.clone();
    let label = final_name.clone();
    let vad = st.vad_path.clone();
    let threads = st.threads;
    let loaded = tokio::task::spawn_blocking(move || load_model_entry(&vp, &label, &vad, threads)).await;
    let entry = match loaded {
        Ok(Ok(e)) => e,
        Ok(Err(e)) => {
            let _ = tokio::fs::remove_file(&tzf_path).await;
            return json_error(StatusCode::UNPROCESSABLE_ENTITY, &format!("Invalid model file: {e}"));
        }
        Err(e) => {
            let _ = tokio::fs::remove_file(&tzf_path).await;
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("model loader error: {e}"));
        }
    };
    let dest_path = st.models_dir.join(&final_name);
    if let Err(e) = tokio::fs::rename(&tzf_path, &dest_path).await {
        let _ = tokio::fs::remove_file(&tzf_path).await;
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to save model: {e}"));
    }
    let langs = entry.langs.clone();
    if let Ok(mut reg) = st.models.write() {
        reg.retain(|e| e.file != final_name);
        reg.push(entry);
    }
    let mut mstate = read_models_state(&st.models_dir);
    mstate.disabled.retain(|x| x != &final_name);
    mstate.meta.insert(final_name.clone(), langs.clone());
    if let Err(e) = write_models_state(&st.models_dir, &mstate) {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e);
    }
    set_model_notify(&st);
    let mut payload = models_payload(&st);
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("ok".into(), json!(true));
        obj.insert("file".into(), json!(final_name));
        obj.insert("loaded_langs".into(), json!(langs));
    }
    Json(payload).into_response()
}

#[derive(Deserialize)]
struct ModelDownloadReq {
    file: String,
}

async fn models_download_handler(State(st): State<AppState>, Json(req): Json<ModelDownloadReq>) -> Response {
    let file = req.file.trim().to_string();
    if !valid_model_filename(&file) {
        return json_error(StatusCode::BAD_REQUEST, "invalid model filename");
    }
    let stem = file.strip_suffix(".tzf").unwrap_or("");
    if !MODEL_CATALOG.contains(&stem) {
        return json_error(StatusCode::BAD_REQUEST, "Unknown model in the upstream catalog");
    }
    if registry_snapshot(&st.models).iter().any(|e| e.file == file) {
        return Json(models_payload(&st)).into_response();
    }
    let dest_path = st.models_dir.join(&file);
    let mut mstate = read_models_state(&st.models_dir);
    if dest_path.is_file() {
        // Already on disk but disabled: enable it without downloading again.
        let p = dest_path.clone();
        let label = file.clone();
        let vad = st.vad_path.clone();
        let threads = st.threads;
        let loaded = tokio::task::spawn_blocking(move || load_model_entry(&p, &label, &vad, threads)).await;
        let entry = match loaded {
            Ok(Ok(e)) => e,
            Ok(Err(e)) => return json_error(StatusCode::UNPROCESSABLE_ENTITY, &e),
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("model worker error: {e}")),
        };
        let langs = entry.langs.clone();
        if let Ok(mut reg) = st.models.write() {
            reg.retain(|e| e.file != file);
            reg.push(entry);
        }
        mstate.disabled.retain(|x| x != &file);
        mstate.meta.insert(file.clone(), langs);
        if let Err(e) = write_models_state(&st.models_dir, &mstate) {
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e);
        }
        set_model_notify(&st);
        let mut payload = models_payload(&st);
        if let Some(obj) = payload.as_object_mut() { obj.insert("ok".into(), json!(true)); obj.insert("file".into(), json!(file)); }
        return Json(payload).into_response();
    }
    let url = format!("https://raw.githubusercontent.com/dkaraush/tinyasr/{UPSTREAM_REF}/models/{stem}.tzf.gz");
    let client = match reqwest::Client::builder().timeout(Duration::from_secs(240)).connect_timeout(Duration::from_secs(10)).build() {
        Ok(c) => c,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to create HTTP client: {e}")),
    };
    let resp = match client.get(&url).send().await {
        Ok(r) => r,
        Err(e) => return json_error(StatusCode::BAD_GATEWAY, &format!("Model download failed: {e}")),
    };
    if !resp.status().is_success() {
        return json_error(StatusCode::BAD_GATEWAY, &format!("Model download failed: upstream HTTP {}", resp.status().as_u16()));
    }
    let gz_bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(e) => return json_error(StatusCode::BAD_GATEWAY, &format!("Model download failed: {e}")),
    };
    if gz_bytes.is_empty() {
        return json_error(StatusCode::BAD_GATEWAY, "Downloaded file is empty");
    }
    let seq = MODEL_SEQ.fetch_add(1, Ordering::Relaxed);
    let gz_path = st.models_dir.join(format!(".download-{seq}.tzf.gz"));
    let tzf_path = st.models_dir.join(format!(".download-{seq}.tzf"));
    if let Err(e) = tokio::fs::write(&gz_path, &gz_bytes).await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to save temp file: {e}"));
    }
    let gp = gz_path.clone();
    let dp = tzf_path.clone();
    let dec = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let out = std::fs::File::create(&dp).map_err(|e| e.to_string())?;
        let status = std::process::Command::new("gzip").arg("-dc").arg(&gp).stdout(std::process::Stdio::from(out)).status().map_err(|e| format!("Failed to run gzip: {e}"))?;
        if !status.success() { return Err("Failed to decompress .gz".to_string()); }
        Ok(())
    }).await;
    let _ = tokio::fs::remove_file(&gz_path).await;
    match dec {
        Ok(Ok(())) => {}
        Ok(Err(e)) => { let _ = tokio::fs::remove_file(&tzf_path).await; return json_error(StatusCode::BAD_GATEWAY, &e); }
        Err(e) => { let _ = tokio::fs::remove_file(&tzf_path).await; return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("gzip worker error: {e}")); }
    }
    let vp = tzf_path.clone();
    let label = file.clone();
    let vad = st.vad_path.clone();
    let threads = st.threads;
    let loaded = tokio::task::spawn_blocking(move || load_model_entry(&vp, &label, &vad, threads)).await;
    let entry = match loaded {
        Ok(Ok(e)) => e,
        Ok(Err(e)) => { let _ = tokio::fs::remove_file(&tzf_path).await; return json_error(StatusCode::UNPROCESSABLE_ENTITY, &format!("Downloaded model file is invalid: {e}")); }
        Err(e) => { let _ = tokio::fs::remove_file(&tzf_path).await; return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("model loader error: {e}")); }
    };
    if let Err(e) = tokio::fs::rename(&tzf_path, &dest_path).await {
        let _ = tokio::fs::remove_file(&tzf_path).await;
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("Failed to save model: {e}"));
    }
    let langs = entry.langs.clone();
    if let Ok(mut reg) = st.models.write() {
        reg.retain(|e| e.file != file);
        reg.push(entry);
    }
    mstate.disabled.retain(|x| x != &file);
    mstate.meta.insert(file.clone(), langs.clone());
    if let Err(e) = write_models_state(&st.models_dir, &mstate) {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &e);
    }
    set_model_notify(&st);
    let mut payload = models_payload(&st);
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("ok".into(), json!(true));
        obj.insert("file".into(), json!(file));
        obj.insert("loaded_langs".into(), json!(langs));
    }
    Json(payload).into_response()
}

async fn ws_handler(ws: WebSocketUpgrade, State(st): State<AppState>) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, st))
}

async fn handle_socket(socket: WebSocket, st: AppState) {
    let (mut sink, mut stream) = socket.split();
    let ready = build_ready_json(&st);
    if sink.send(Message::Text(ready.into())).await.is_err() {
        return;
    }
    let mut rx = st.bus.subscribe();
    loop {
        tokio::select! {
            ev = rx.recv() => {
                match ev {
                    Ok(txt) => {
                        if sink.send(Message::Text(txt.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            inc = stream.next() => {
                match inc {
                    Some(Ok(Message::Text(t))) => {
                        if let Ok(v) = serde_json::from_str::<Value>(t.as_str()) {
                            match v.get("type").and_then(|x| x.as_str()) {
                                Some("start") => {
                                    let lang = v.get("lang").and_then(|x| x.as_str()).unwrap_or(st.default_lang.as_str()).to_string();
                                    let beam = v.get("beam").and_then(|x| x.as_u64()).map(|b| b as usize);
                                    let _ = st.asr_tx.send(AsrCmd::Start { lang, beam });
                                }
                                Some("stop") => {
                                    let _ = st.asr_tx.send(AsrCmd::Stop);
                                }
                                _ => {}
                            }
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        let pcm: Vec<f32> = bytes
                            .chunks_exact(4)
                            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                            .collect();
                        if !pcm.is_empty() {
                            let n = pcm.len();
                            let prev = st.audio_pending.fetch_add(n, Ordering::Relaxed);
                            if prev + n > MAX_PENDING_SAMPLES {
                                // Backpressure: keep latency bounded by dropping the newest audio once >10 s is queued.
                                st.audio_pending.fetch_sub(n, Ordering::Relaxed);
                                st.dropped_chunks.fetch_add(1, Ordering::Relaxed);
                            } else {
                                let _ = st.asr_tx.send(AsrCmd::Audio(pcm, Instant::now()));
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
    let _ = st.asr_tx.send(AsrCmd::Stop);
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    let cfg = parse_args();
    if let Err(e) = run(cfg).await {
        eprintln!("\n  Failed to start server: {e}");
        std::process::exit(1);
    }
}

async fn run(cfg: Config) -> Result<(), String> {
    let public = PathBuf::from(&cfg.public);
    let vad_path = public.join("models/silero_vad.onnx");
    if !public.is_dir() {
        return Err(format!("Folder not found: {}", public.display()));
    }
    if !vad_path.is_file() {
        return Err(format!(
            "No models found in {} — run ./scripts/setup-assets.sh first",
            public.display()
        ));
    }

    let t0 = Instant::now();
    let threads = cfg.threads.max(1);
    let models_dir = public.join("models");
    let mut model_paths: Vec<PathBuf> = std::fs::read_dir(&models_dir)
        .map_err(|e| format!("Failed to read models folder: {e}"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()).map(|x| x.eq_ignore_ascii_case("tzf")).unwrap_or(false))
        .collect();
    model_paths.sort();
    if model_paths.is_empty() {
        return Err(format!(
            "No .tzf model files found in {} — run ./scripts/setup-assets.sh first",
            models_dir.display()
        ));
    }
    let mut mstate = read_models_state(&models_dir);
    // Clean stale disabled entries for files that no longer exist.
    let existing_files: Vec<String> = model_paths.iter().filter_map(|p| p.file_name().and_then(|x| x.to_str()).map(|x| x.to_string())).collect();
    mstate.disabled.retain(|f| existing_files.contains(f));
    let mut entries: Vec<&'static ModelEntry> = Vec::new();
    for p in &model_paths {
        let file = p.file_name().and_then(|x| x.to_str()).unwrap_or("model.tzf").to_string();
        if mstate.disabled.iter().any(|x| x == &file) {
            eprintln!("  Skipping disabled model: {file}");
            continue;
        }
        let entry = load_model_entry(p, &file, &vad_path, threads)
            .map_err(|e| format!("Failed to load model {}: {e}", p.display()))?;
        mstate.meta.insert(file.clone(), entry.langs.clone());
        eprintln!("  Loaded model {file}: {}", entry.langs.join(", "));
        entries.push(entry);
    }
    if entries.is_empty() {
        return Err(format!("No enabled models in {} — enable at least one file or run ./scripts/setup-assets.sh", models_dir.display()));
    }
    if let Err(e) = write_models_state(&models_dir, &mstate) {
        eprintln!("  Could not save model state (folder may be read-only): {e}");
    }
    let default_lang = {
        let requested = cfg.lang.trim().to_ascii_lowercase();
        if entries.iter().any(|m| m.has_lang(&requested)) {
            requested
        } else if entries.iter().any(|m| m.has_lang("ja")) {
            "ja".to_string()
        } else {
            entries[0].langs.first().map(|s| s.split('-').next().unwrap_or(s).to_ascii_lowercase()).unwrap_or_else(|| "ja".to_string())
        }
    };
    let langs = primary_lang_codes(&entries, &default_lang);
    // Optional spoken-language ID model for the "auto" source mode.
    let vad_bytes = std::fs::read(&vad_path).map_err(|e| format!("Failed to read silero_vad.onnx: {e}"))?;
    let vod_vad: Option<Arc<tinyasr::Vad>> = match tinyasr::Vad::from_onnx(&vad_bytes) {
        Ok(v) => Some(Arc::new(v)),
        Err(e) => { eprintln!("  VOD VAD unavailable: {e} (falling back to whole-chunk transcription)"); None }
    };
    let lid_model = match std::fs::read(models_dir.join("tinylid.bin")) {
        Ok(bytes) => match lid::Model::from_bytes(&bytes) {
            Ok(mut m) => {
                if let Err(e) = m.set_vad(&vad_bytes) { eprintln!("  tinylid VAD unavailable: {e} (will detect from raw audio)"); }
                Some(m)
            }
            Err(e) => { eprintln!("  Failed to load tinylid.bin: {e}"); None }
        },
        Err(_) => { eprintln!("  tinylid.bin not found — auto mode is disabled (run ./scripts/setup-assets.sh)"); None }
    };
    let lid_model = lid_model.map(Arc::new);
    let load_ms = t0.elapsed().as_millis() as u64;
    let registry: ModelRegistry = Arc::new(RwLock::new(entries));
    let _ = &langs;
    // Boot-time self-test: log only (a broken model must not cause a restart loop); per-capture checks exit on failure.
    selftest_guard(&registry_snapshot(&registry), cfg.beam, false);

    let (asr_tx, asr_rx) = mpsc::unbounded_channel::<AsrCmd>();
    let (bus, _) = broadcast::channel::<String>(1024);
    let bus_thread = bus.clone();
    let beam = cfg.beam;
    let default_lang = cfg.lang.clone();
    let pending = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    let pending_asr = pending.clone();
    let dropped_asr = dropped.clone();
    let default_lang_for_loop = default_lang.clone();
    let registry_for_loop = registry.clone();
    let lid_for_loop = lid_model.clone();
    std::thread::Builder::new()
        .name("tinyasr-asr".to_string())
        .spawn(move || asr_loop(registry_for_loop, lid_for_loop, asr_rx, bus_thread, beam, default_lang_for_loop, pending_asr, dropped_asr))
        .map_err(|e| format!("Failed to create ASR thread: {e}"))?;

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(9))
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_keepalive(Duration::from_secs(60))
        .build()
        .map_err(|e| format!("Failed to create HTTP client: {e}"))?;

    let settings_path = settings_file_path();
    let settings_path_display = settings_path.display().to_string();
    let settings_loaded = load_settings(&settings_path);
    let settings_arc = Arc::new(RwLock::new(settings_loaded.clone()));
    let _ = SETTINGS.set(settings_arc.clone());
    let translator_cfg = TranslatorCfg::resolved(&settings_loaded);
    let translator_label = translator_cfg.label();
    let translator = Arc::new(RwLock::new(translator_cfg.clone()));

    // Warm up provider + HTTP pool so the first real subtitle translation is not slower than the rest.
    // Google gets a few calls; local NMT / LLM load their model on this first request; Gemini warms on first use.
    if translator_cfg.kind == "google" {
        let http_warm = http.clone();
        let tcfg_warm = translator_cfg.clone();
        tokio::spawn(async move {
            let _ = fetch_translation(&http_warm, &tcfg_warm, "こんにちは", "ja", "th").await;
            let _ = fetch_translation(&http_warm, &tcfg_warm, "こんにちは", "ja", "en").await;
            let _ = fetch_translation(&http_warm, &tcfg_warm, "hello", "en", "th").await;
        });
    } else if matches!(translator_cfg.kind.as_str(), "nmt" | "local") {
        let http_warm = http.clone();
        let tcfg_warm = translator_cfg.clone();
        tokio::spawn(async move {
            let _ = fetch_translation_with_context(&http_warm, &tcfg_warm, "こんにちは", "ja", "th", None).await;
        });
    }

    let state = AppState {
        asr_tx,
        bus,
        http,
        translator,
        settings: settings_arc,
        settings_path,
        cache: Arc::new(Mutex::new(TrCache::default())),
        threads,
        port: cfg.port,
        load_ms,
        default_lang,
        models: registry,
        models_dir,
        vad_path,
        vad: vod_vad,
        lid_model,
        audio_pending: pending,
        dropped_chunks: dropped,
    };

    let app = Router::new()
        .route("/api/config", get(config_handler))
        .route("/api/health", get(health_handler))
        .route("/api/translate", post(translate_handler))
        .route("/api/settings", get(settings_get_handler).post(settings_save_handler))
        .route("/api/settings/reset", post(settings_reset_handler))
        .route("/api/settings/test", post(settings_test_handler))
        .route("/api/translation-models", get(translation_models_handler))
        .route("/api/translation-models/select", post(translation_model_select_handler))
        .route("/api/models", get(models_list_handler))
        .route("/api/models/upload", post(models_upload_handler).layer(DefaultBodyLimit::disable()))
        .route("/api/models/download", post(models_download_handler))
        .route("/api/models/toggle", post(models_toggle_handler))
        .route("/api/models/delete", post(models_delete_handler))
        .route("/api/vod/upload", post(vod_upload_handler).layer(DefaultBodyLimit::disable()))
        .route("/api/vod/transcribe", post(vod_transcribe_handler))
        .route("/ws", get(ws_handler))
        .fallback_service(ServeDir::new(&public))
        .layer(middleware::from_fn(security_headers))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind((cfg.host.as_str(), cfg.port)).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::AddrInUse {
            format!("Port {} is already in use — stop the old server or run with another --port", cfg.port)
        } else {
            format!("bind {}:{} — {e}", cfg.host, cfg.port)
        }
    })?;
    let local_port = listener.local_addr().map(|a| a.port()).unwrap_or(cfg.port);
    let url = format!("http://localhost:{local_port}");

    println!();
    println!("  VS Echo Caption — live captions for YouTube / Twitch  (native Rust backend)");
    println!("  ▶ Open: {url}");
    println!("  tinyasr: Rust {threads} threads · beam {beam} · models loaded in {load_ms} ms · language {}", cfg.lang);
    println!("  translator: {translator_label} (override in the UI Custom panel; saved to {settings_path_display})");
    println!("  Requires Chrome or Edge (tab audio sharing) · Press Ctrl+C to stop the server");
    println!();

    if cfg.open {
        open_browser(&url);
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|e| format!("server: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_normalize_validates_and_cleans() {
        let s = Settings {
            translator: Some(" NLLB ".into()),
            nmt_url: Some(" http://nmt:8765/translate ".into()),
            nmt_model: Some("nllb-200-distilled-1.3B-ct2-int8".into()),
            local_reasoning_effort: Some("NONE".into()),
            live_max_open: Some(6.0),
            vod_audio_filter: Some("".into()),
            ..Settings::default()
        }
        .normalized()
        .unwrap();
        assert_eq!(s.translator.as_deref(), Some("nmt"));
        assert_eq!(s.nmt_url.as_deref(), Some("http://nmt:8765/translate"));
        assert_eq!(s.local_reasoning_effort.as_deref(), Some("none"));
        assert_eq!(s.vod_audio_filter.as_deref(), Some(""));

        assert!(Settings { translator: Some("yahoo".into()), ..Settings::default() }.normalized().is_err());
        assert!(Settings { nmt_url: Some("ftp://x".into()), ..Settings::default() }.normalized().is_err());
        assert!(Settings { live_max_open: Some(99.0), ..Settings::default() }.normalized().is_err());
        assert!(Settings { nmt_model: Some("../evil".into()), ..Settings::default() }.normalized().is_err());
    }

    #[test]
    fn settings_apply_overrides_translator_cfg() {
        let mut cfg = TranslatorCfg {
            kind: "nmt".into(),
            local_url: "http://127.0.0.1:11434/v1".into(),
            local_model: "qwen".into(),
            local_key: None,
            local_reasoning_effort: None,
            nmt_url: "http://nmt:8765/translate".into(),
            nmt_model: String::new(),
            gemini_key: String::new(),
            gemini_model: "gemini-2.5-flash".into(),
            llm_instruction: None,
        };
        let s = Settings {
            translator: Some("local".into()),
            local_model: Some("qwen3.5:4b".into()),
            local_reasoning_effort: Some("none".into()),
            llm_instruction: Some("Keep it casual.".into()),
            ..Settings::default()
        };
        cfg.apply(&s);
        assert_eq!(cfg.kind, "local");
        assert_eq!(cfg.local_model, "qwen3.5:4b");
        assert_eq!(cfg.local_reasoning_effort.as_deref(), Some("none"));
        assert_eq!(cfg.llm_instruction.as_deref(), Some("Keep it casual."));
        assert_eq!(cfg.nmt_url, "http://nmt:8765/translate");
    }

    #[test]
    fn model_metrics_rank_nmt_and_ollama_models() {
        let (q, s, r, mode) = nmt_metrics("nllb-200-distilled-600M-ct2-int8");
        assert_eq!((q, s, r, mode), (3, 5, 1, "Fast & light"));
        let (q, s, r, mode) = nmt_metrics("nllb-200-distilled-1.3B-ct2-int8");
        assert_eq!((q, s, r, mode), (4, 3, 2, "Higher accuracy"));

        assert_eq!(ollama_param_billions("qwen3.5:4b"), Some(4.0));
        assert_eq!(ollama_param_billions("qwen3.5:9b"), Some(9.0));
        assert_eq!(
            ollama_param_billions("hf.co/HauhauCS/Qwen3.5-9B-Uncensored-HauhauCS-Aggressive:Q8_0"),
            Some(9.0)
        );
        assert_eq!(ollama_param_billions("llama3:latest"), None);

        assert_eq!(ollama_friendly_label("qwen3.5:4b"), "qwen3.5:4b");
        assert_eq!(
            ollama_friendly_label("hf.co/HauhauCS/Qwen3.5-9B-Uncensored-HauhauCS-Aggressive:Q8_0"),
            "Qwen3.5-9B-Uncensored-Aggressive:Q8_0"
        );
        assert!(ollama_friendly_label("registry.example/very-long-organization/very-long-model-name-that-keeps-going:latest").chars().count() <= 44);

        let (q, s, r, _) = ollama_metrics("qwen3.5:4b", 3_400_000_000);
        assert_eq!((q, s, r), (4, 3, 3));
        let (q, s, r, mode) = ollama_metrics("qwen3.5:9b", 6_500_000_000);
        assert_eq!((q, s, r, mode), (5, 2, 4, "Best quality · heavy"));
        let (_, s, r, mode) = ollama_metrics("hf.co/HauhauCS/Qwen3.5-9B-Uncensored-HauhauCS-Aggressive:Q8_0", 10_400_000_000);
        assert_eq!((s, r, mode), (2, 5, "Best quality · heavy"));
    }

    #[test]
    fn cache_evicts_oldest_entry() {
        let mut c = TrCache::default();
        for i in 0..CACHE_MAX + 5 {
            cache_put(&mut c, format!("k{i}"), format!("v{i}"));
        }
        assert_eq!(c.map.len(), CACHE_MAX);
        assert!(cache_get(&mut c, "k0").is_none());
        assert!(cache_get(&mut c, "k4").is_none());
        assert_eq!(cache_get(&mut c, "k5").as_deref(), Some("v5"));
    }

    #[test]
    fn cache_get_refreshes_recency() {
        let mut c = TrCache::default();
        cache_put(&mut c, "a".into(), "1".into());
        cache_put(&mut c, "b".into(), "2".into());
        for i in 0..CACHE_MAX - 2 {
            cache_put(&mut c, format!("f{i}"), "f".into());
        }
        assert_eq!(c.map.len(), CACHE_MAX);
        assert_eq!(cache_get(&mut c, "a").as_deref(), Some("1")); // moves "a" to most recent
        cache_put(&mut c, "z".into(), "9".into()); // evicts the least recent: "b"
        assert!(cache_get(&mut c, "b").is_none());
        assert_eq!(cache_get(&mut c, "a").as_deref(), Some("1"));
    }

    #[test]
    fn translation_json_strings_are_flattened() {
        let v: Value = serde_json::from_str(r#"["Today is nice weather"]"#).unwrap();
        let mut s = String::new();
        collect_translation_strings(&v, &mut s);
        assert_eq!(s, "Today is nice weather");
        let nested: Value = serde_json::from_str(r#"[["a","b"],"c"]"#).unwrap();
        let mut t = String::new();
        collect_translation_strings(&nested, &mut t);
        assert_eq!(t, "abc");
    }

    #[test]
    fn caption_splits_at_sentence_punctuation() {
        let s = "やめろと言われてもなんか法的に駄目にせよって言われても永遠にあれどういうことはすごいね。すごいのは褒めてないよ。";
        let parts = split_caption_parts(s);
        assert_eq!(parts.len(), 2);
        assert!(parts[0].ends_with("すごいね。"));
        assert_eq!(parts[1], "すごいのは褒めてないよ。");
    }

    #[test]
    fn long_caption_splits_at_comma_or_char_cap() {
        let s = "これはとても長い文章でカンマがないので文字数の上限で分割されるべきですそして二つ目の字幕になります。";
        let parts = split_caption_parts(s);
        assert!(parts.len() >= 2);
        assert!(parts.iter().all(|p| caption_visible_len(p) <= VOD_MAX_CAPTION_CHARS));
        let with_comma = "前半の文がここまでかなり長く続いていてこのままでは長すぎるので、後半の文がここから始まるよ。";
        let p2 = split_caption_parts(with_comma);
        assert_eq!(p2.len(), 2);
        assert!(p2[0].ends_with('、'));
    }

    #[test]
    fn short_caption_stays_single() {
        let parts = split_caption_parts("こんにちは。");
        assert_eq!(parts, vec!["こんにちは。".to_string()]);
    }

    #[test]
    fn time_split_prefers_kana_boundary_and_joins() {
        let (a, b) = split_text_in_two("壊滅だとしてもクラハラモチな可能性もあるから、それ今岐阜県。");
        assert!(b.starts_with("可能性"), "b starts with {b}");
        assert!(!a.contains('可'), "a should not cut inside the kanji word: {a}");
        assert_eq!(join_caption_text("はい。", "そう。"), "はい。そう。");
        assert_eq!(join_caption_text("hello", "world"), "hello world");
    }

    #[test]
    fn speech_windows_merge_near_spans_and_pack() {
        let spans = [(1.0, 1.4), (1.5, 1.9), (3.0, 3.6), (4.1, 4.5), (8.0, 8.4)];
        // 1.0-1.9 is one utterance (gap 0.1 < 0.3); 3.0-3.6 and 4.1-4.5 pack together (gap 0.5 <= 0.8);
        // gap 1.1 > 0.8 starts a new window at 8.0.
        let w = vad_speech_windows(&spans, 0.30, 0.80, 10.0);
        assert_eq!(w, vec![(1.0, 1.9), (3.0, 4.5), (8.0, 8.4)]);
        let packed = vad_speech_windows(&[(1.0, 1.9), (2.5, 2.9)], 0.30, 0.80, 10.0);
        assert_eq!(packed, vec![(1.0, 2.9)]);
        assert!(vad_speech_windows(&[], 0.30, 0.80, 10.0).is_empty());
    }

    #[test]
    fn audio_filter_default_and_disable_values() {
        assert_eq!(parse_vod_audio_filter("lowpass=f=5500"), Some("lowpass=f=5500".to_string()));
        assert_eq!(parse_vod_audio_filter("none"), None);
        assert_eq!(parse_vod_audio_filter(" OFF "), None);
        assert_eq!(parse_vod_audio_filter("  "), None);
        assert_eq!(parse_vod_audio_filter(DEFAULT_VOD_AUDIO_FILTER), Some(DEFAULT_VOD_AUDIO_FILTER.to_string()));
    }

    #[test]
    fn weak_windows_request_a_second_pass() {
        // 5 s window with one short caption -> weak
        assert!(window_needs_second_pass(&[(1.0, 1.6, "それだけ待機!".to_string())], 0.0, 5.3));
        // well covered window -> no second pass
        let good = vec![
            (0.1, 2.4, "小さいスロットの方全然回せないから、".to_string()),
            (2.4, 4.8, "こっちの方がこっちかこっちか。".to_string()),
        ];
        assert!(!window_needs_second_pass(&good, 0.0, 4.8));
        assert!(window_needs_second_pass(&[], 0.0, 3.0));
    }

    #[test]
    fn finalize_captions_caps_duration_and_removes_flashes() {
        // 8 s caption gets split; a 0.1 s caption is extended without overlapping the next one.
        let caps = vec![
            (1.0, 9.0, "長い文章がここにあります。".to_string()),
            (9.05, 9.15, "えっ?".to_string()),
            (9.3, 10.2, "次です。".to_string()),
        ];
        let out = finalize_vod_captions(caps);
        assert!(out.iter().all(|(s, e, _)| *e - *s <= VOD_MAX_CAPTION_SECS + 0.001));
        assert!(out.iter().all(|(s, e, _)| *e - *s >= VOD_MIN_CAPTION_SECS - 0.001 || (*s - *e).abs() < 1e-6));
        for w in out.windows(2) {
            assert!(w[1].0 >= w[0].1 - 1e-6, "overlap: {:?}", w);
        }
        // Two small adjacent captions merge when their combined text fits the char cap.
        let merged = finalize_vod_captions(vec![
            (1.0, 1.1, "はい。".to_string()),
            (1.12, 1.3, "そう。".to_string()),
        ]);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].2, "はい。そう。");
    }

    #[test]
    fn merge_passes_drops_duplicate_and_keeps_missing_phrase() {
        let win = vec![(10.0, 12.0, "今日は先にピノコに変身のPVと。".to_string())];
        let base = vec![
            (10.0, 12.0, "今日は先にピノコに変身のPVと。".to_string()), // covered -> dropped
            (20.0, 22.0, "全然まだまだ取ってないやつがあるかも。".to_string()), // missing from windows -> kept
        ];
        let m = merge_caption_passes(win, base);
        assert_eq!(m.len(), 2);
        assert!(m.iter().any(|(_, _, t)| t.contains("全然まだまだ")));
        assert_eq!(m.iter().filter(|(_, _, t)| t.contains("ピノコ")).count(), 1);
    }

    #[test]
    fn duplicate_prefix_and_latin_hallucination_are_cleaned() {
        assert_eq!(trim_dup_prefix("ちょっと待ってね、こうして。", "こうしてこれで進める"), "これで進める");
        assert_eq!(trim_dup_prefix("これは関係ない", "全く別の文"), "全く別の文");
        assert!(is_latin_only_hallucination("Who talked about?"));
        assert!(!is_latin_only_hallucination("YouTubeを見る"));
        assert!(!is_latin_only_hallucination("YouTube"));
    }

    #[test]
    fn selftest_accepts_good_decode_and_rejects_degraded_state() {
        let w = |t: &str, s: f32, e: f32| Word { text: t.to_string(), start: s, end: e, join: false };
        let good = vec![w("こんにちは、", 0.12, 0.8), w("ようこそ配信へ。", 0.8, 1.68)];
        assert!(check_selftest_words(&good).is_ok());
        // Doubled word timestamps (the degraded-process state seen until a container restart).
        let doubled = vec![w("こんにちは、", 0.24, 1.6), w("ようこそ配信へ。", 1.6, 3.36)];
        assert!(check_selftest_words(&doubled).is_err());
        // Garbled text with plausible timing.
        let garbled = vec![w("健康で根茶の", 0.1, 1.2), w("安心を。", 1.2, 1.8)];
        assert!(check_selftest_words(&garbled).is_err());
        assert!(check_selftest_words(&[]).is_err());
        assert_eq!(selftest_pcm().len(), 2 * 16000);
    }

    fn test_cfg(model: &str) -> TranslatorCfg {
        TranslatorCfg {
            kind: "local".to_string(),
            local_url: "http://127.0.0.1:11434/v1".to_string(),
            local_model: model.to_string(),
            local_key: None,
            local_reasoning_effort: Some("none".to_string()),
            nmt_url: String::new(),
            nmt_model: String::new(),
            gemini_key: String::new(),
            gemini_model: String::new(),
            llm_instruction: None,
        }
    }

    #[test]
    fn local_payload_uses_model_specific_prompt_formats() {
        // plamo-3-translate wants its bracketed control header and its own stop tokens.
        let plamo = local_chat_payload(&test_cfg("hf.co/pfnet/plamo-3-translate-2b-GGUF:Q4_K_M"), "こんにちは。", "ja", "th", Some("前の文。"));
        assert_eq!(plamo["messages"][0]["role"], "system");
        assert_eq!(plamo["messages"][0]["content"], "[plamo-translate]\ntarget_lang=th\nsource_lang=ja");
        assert_eq!(plamo["messages"][1]["content"], "こんにちは。");
        assert_eq!(plamo["stop"][0], "<|plamo:tag|>");
        assert!(plamo.get("reasoning_effort").is_none());
        let plamo_auto = local_chat_payload(&test_cfg("plamo-3-translate-0.8b"), "こんにちは。", "auto", "th", None);
        assert_eq!(plamo_auto["messages"][0]["content"], "[plamo-translate]\ntarget_lang=th");

        // Hy-MT3 gets a bare instruction in the user turn (no system message).
        let hy = local_chat_payload(&test_cfg("hy-mt3:1.8b-q4"), "お姉さんいいな。", "ja", "th", None);
        assert!(hy["messages"].as_array().unwrap().len() == 1);
        assert_eq!(hy["messages"][0]["role"], "user");
        assert!(hy["messages"][0]["content"].as_str().unwrap().contains("Translate the following text into Thai."));
        assert!(hy["messages"][0]["content"].as_str().unwrap().ends_with("お姉さんいいな。"));

        // Generic chat models keep the existing system prompt and get the previous line as context only.
        let generic = local_chat_payload(&test_cfg("qwen3.5:4b"), "軽減っていうのが。", "ja", "th", Some("ダメージ軽減っていうのが。"));
        assert_eq!(generic["messages"][0]["role"], "system");
        let sys = generic["messages"][0]["content"].as_str().unwrap();
        assert!(sys.contains("from Japanese to Thai"));
        assert!(sys.contains("previous subtitle line was: ダメージ軽減っていうのが。"));
        assert_eq!(generic["messages"][1]["content"], "軽減っていうのが。");
        assert_eq!(generic["reasoning_effort"], "none");
    }

    #[test]
    fn short_adjacent_captions_merge_within_limits() {
        let merged = merge_short_adjacent_captions(vec![
            (1.0, 1.4, "えっ?".to_string()),
            (1.6, 2.2, "そうなんだ。".to_string()),
            (3.2, 5.0, "次の長い文です。".to_string()),
            (6.0, 6.4, "あ、".to_string()),
            (7.5, 7.9, "遠い。".to_string()),
        ]);
        assert_eq!(merged.len(), 4);
        assert_eq!(merged[0], (1.0, 2.2, "えっ?そうなんだ。".to_string()));
        assert_eq!(merged[1], (3.2, 5.0, "次の長い文です。".to_string()));
        assert_eq!(merged[2], (6.0, 6.4, "あ、".to_string()));
        assert_eq!(merged[3], (7.5, 7.9, "遠い。".to_string()));
        // Long captions are not joined even when close together.
        let keep = merge_short_adjacent_captions(vec![
            (1.0, 2.5, "そこそこ長い文章の最初の部分です。".to_string()),
            (2.7, 4.0, "その後に続く二つ目の文章です。".to_string()),
        ]);
        assert_eq!(keep.len(), 2);
        // The char cap still applies: captions that would exceed 44 visible chars stay separate.
        let capped = merge_short_adjacent_captions(vec![
            (1.0, 1.2, "あいうえおかきくけこさしすせそたちつてと".to_string()),
            (1.3, 1.5, "なにぬねのはひふへほまみむめもやゆよらりるれろわをん".to_string()),
        ]);
        assert_eq!(capped.len(), 2);
        assert!(capped.iter().all(|(_, _, t)| caption_visible_len(t) <= VOD_MAX_CAPTION_CHARS));
    }

    #[test]
    fn benchmarks_match_only_tested_models_and_rank_by_score() {
        let plamo = benchmark_for("local", "hf.co/pfnet/plamo-3-translate-2b-GGUF:Q4_K_M").unwrap();
        assert_eq!(plamo.pair, "ja→th");
        assert!((plamo.chrf - 35.89).abs() < 0.01);
        assert_eq!(plamo.median_ms, 260);
        assert_eq!(benchmark_tiers(&plamo), (5, 3));
        let plamo_small = benchmark_for("local", "hf.co/pfnet/plamo-3-translate-0.8b-GGUF:Q4_K_M").unwrap();
        assert_eq!(benchmark_tiers(&plamo_small), (5, 5));
        assert!(benchmark_for("local", "qwen3.5:9b").is_none());
        assert!(benchmark_for("local", "hy-mt3:1.8b-q4").is_some());
        assert!(benchmark_for("nmt", "nllb-200-distilled-1.3B-ct2-int8").is_some());
        assert!(benchmark_for("local", "nllb-200-distilled-1.3B-ct2-int8").is_none());
        // JSON payload exposes the benchmark only for matched models.
        let v = serde_json::to_value(plamo).unwrap();
        assert_eq!(v["pair"], "ja→th");
        assert!((v["chrf"].as_f64().unwrap() - 35.89).abs() < 0.01);
        // Benchmarked models replace the size-based quality/speed tiers with measured ones.
        assert_eq!(effective_tiers(3, 5, Some(&plamo)), (5, 3));
        assert_eq!(effective_tiers(4, 2, None), (4, 2));
    }
}
