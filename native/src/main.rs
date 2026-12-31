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
                        ..Options::default()
                    };
                    let snapshot = registry_snapshot(&models);
                    match snapshot.iter().copied().find(|m| m.has_lang(&requested)) {
                        Some(entry) => match Session::new(&entry.models, &requested, opts) {
                            Ok(s) => {
                                let l = s.lang().to_string();
                                session = Some(s);
                                let _ = bus.send(json!({ "type": "started", "lang": l }).to_string());
                            }
                            Err(e) => {
                                let _ = bus.send(json!({ "type": "error", "text": e }).to_string());
                            }
                        },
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
                                        ..Options::default()
                                    };
                                    match snapshot.iter().copied().find(|m| m.has_lang(&det)) {
                                        Some(entry) => match Session::new(&entry.models, &det, opts) {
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
                                        },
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

/// Translation provider chosen at startup:
///   VS_TRANSLATOR=google (default) — free Google Translate web endpoints
///   VS_TRANSLATOR=local            — Ollama / LM Studio / any OpenAI-compatible chat server
///                                    (VS_LOCAL_URL, VS_LOCAL_MODEL, optional VS_LOCAL_API_KEY)
///   VS_TRANSLATOR=gemini           — Gemini API (GEMINI_API_KEY, VS_GEMINI_MODEL)
#[derive(Clone)]
struct TranslatorCfg {
    kind: String,
    local_url: String,
    local_model: String,
    local_key: Option<String>,
    gemini_key: String,
    gemini_model: String,
}

impl TranslatorCfg {
    fn from_env() -> Self {
        let raw = std::env::var("VS_TRANSLATOR").unwrap_or_else(|_| "google".to_string());
        let kind = match raw.trim().to_ascii_lowercase().as_str() {
            "local" | "ollama" | "lmstudio" | "openai" => "local",
            "gemini" => "gemini",
            _ => "google",
        }
        .to_string();
        let local_url = std::env::var("VS_LOCAL_URL")
            .or_else(|_| std::env::var("VS_OLLAMA_URL"))
            .unwrap_or_else(|_| "http://127.0.0.1:11434/v1".to_string());
        let local_model = std::env::var("VS_LOCAL_MODEL")
            .or_else(|_| std::env::var("VS_OLLAMA_MODEL"))
            .unwrap_or_else(|_| "qwen2.5:3b".to_string());
        let local_key = std::env::var("VS_LOCAL_API_KEY").ok().filter(|s| !s.trim().is_empty());
        let gemini_key = std::env::var("GEMINI_API_KEY")
            .or_else(|_| std::env::var("VS_GEMINI_API_KEY"))
            .unwrap_or_default();
        let gemini_model = std::env::var("VS_GEMINI_MODEL").unwrap_or_else(|_| "gemini-2.5-flash".to_string());
        Self { kind, local_url, local_model, local_key, gemini_key, gemini_model }
    }

    fn label(&self) -> String {
        match self.kind.as_str() {
            "local" => format!("local LLM ({}) at {}", self.local_model, self.local_url),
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

fn llm_system_prompt(from: &str, to: &str) -> String {
    if from == "auto" {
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
    }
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

async fn fetch_translation_local(http: &reqwest::Client, cfg: &TranslatorCfg, text: &str, from: &str, to: &str) -> Result<String, String> {
    let base = cfg.local_url.trim_end_matches('/');
    let url = if base.ends_with("/chat/completions") {
        base.to_string()
    } else {
        format!("{base}/chat/completions")
    };
    let body = json!({
        "model": cfg.local_model,
        "stream": false,
        "temperature": 0,
        "messages": [
            { "role": "system", "content": llm_system_prompt(from, to) },
            { "role": "user", "content": text }
        ]
    });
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

async fn fetch_translation_gemini(http: &reqwest::Client, cfg: &TranslatorCfg, text: &str, from: &str, to: &str) -> Result<String, String> {
    if cfg.gemini_key.trim().is_empty() {
        return Err("gemini API key missing (set GEMINI_API_KEY)".to_string());
    }
    let model = cfg.gemini_model.trim();
    let url = format!("https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent");
    let prompt = format!("{}\n\n{}", llm_system_prompt(from, to), text);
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

/// Primary endpoint first; on any failure (429, 5xx, timeout, empty) pause briefly and try the secondary
/// Google web endpoint once, so one throttled primary call does not drop a subtitle line.
/// (TINYASR_FORCE_FALLBACK=1 skips the primary, for testing the fallback path.)
async fn fetch_translation(http: &reqwest::Client, tcfg: &TranslatorCfg, text: &str, from: &str, to: &str) -> Result<String, String> {
    match tcfg.kind.as_str() {
        "local" => return fetch_translation_local(http, tcfg, text, from, to).await,
        "gemini" => return fetch_translation_gemini(http, tcfg, text, from, to).await,
        _ => {}
    }
    if force_fallback() {
        return fetch_translation_fallback(http, text, from, to).await;
    }
    match fetch_translation_primary(http, text, from, to).await {
        Ok(out) => Ok(out),
        Err(primary_err) => {
            tokio::time::sleep(Duration::from_millis(120)).await;
            match fetch_translation_fallback(http, text, from, to).await {
                Ok(out) => Ok(out),
                Err(fb_err) => Err(format!("{primary_err}; fallback: {fb_err}")),
            }
        }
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
    translator: TranslatorCfg,
    cache: Arc<Mutex<TrCache>>,
    threads: usize,
    port: u16,
    load_ms: u64,
    default_lang: String,
    models: ModelRegistry,
    models_dir: PathBuf,
    vad_path: PathBuf,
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
    Json(json!({
        "backend": "rust",
        "asr": "tinyasr-native",
        "threads": st.threads,
        "lang": st.default_lang,
        "langs": langs,
        "auto": st.lid_model.is_some(),
        "translator": st.translator.kind,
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
    let cache_key = format!("{from}\u{1}{to}\u{1}{text}");
    {
        let mut c = st.cache.lock().await;
        if let Some(hit) = cache_get(&mut c, &cache_key) {
            return Json(json!({ "text": hit, "from": from, "to": to, "cached": true })).into_response();
        }
    }
    match fetch_translation(&st.http, &st.translator, &text, &from, &to).await {
        Ok(out) => {
            let mut c = st.cache.lock().await;
            cache_put(&mut c, cache_key, out.clone());
            Json(json!({ "text": out, "from": from, "to": to })).into_response()
        }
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
            let mut end = (start + VOD_MAX_CAPTION_CHARS).min(chars.len());
            if end < chars.len() {
                let half = start + VOD_MAX_CAPTION_CHARS / 2;
                if let Some(pos) = (half..end).rev().find(|&k| chars[k].is_whitespace()) {
                    end = pos + 1;
                }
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
    let mut cut = mid;
    let mut found = false;
    for i in (lo..hi).rev() {
        if matches!(chars[i], '、' | '，' | ',' | ' ' | '；' | ';' | '：' | ':' | '。' | '！' | '？' | '!' | '?') {
            cut = i + 1;
            found = true;
            break;
        }
    }
    if !found {
        // No punctuation near the middle: prefer a break after a hiragana character (Japanese particles /
        // okurigana endings) instead of cutting inside a kanji compound; fall back to the midpoint.
        let mut best: Option<usize> = None;
        for i in lo..hi {
            let c = chars[i];
            if ('\u{3040}'..='\u{309F}').contains(&c) {
                let cand = i + 1;
                if best.map_or(true, |b| (cand as isize - mid as isize).abs() < (b as isize - mid as isize).abs()) {
                    best = Some(cand);
                }
            }
        }
        if let Some(c) = best { cut = c; }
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

fn vod_transcribe_blocking(
    path: &PathBuf,
    start: f64,
    end: f64,
    lang_req: &str,
    beam: usize,
    models: &[&'static ModelEntry],
    lid_model: Option<&lid::Model>,
    default_lang: &str,
) -> Result<Value, (StatusCode, String)> {
    let t_all = Instant::now();
    // Always decode a short pre-roll before the requested chunk so the first sentence has context.
    let pre = 2.0_f64.min(start.max(0.0));
    let extract_start = start - pre;
    let dur = (end - extract_start).max(0.5).min(185.0);
    let ff = std::process::Command::new("ffmpeg")
        .args([
            "-nostdin", "-hide_banner", "-loglevel", "error",
            "-ss", &format!("{extract_start:.3}"),
            "-t", &format!("{dur:.3}"),
            "-i", &path.to_string_lossy(),
            "-vn", "-ac", "1", "-ar", "16000", "-f", "f32le", "pipe:1",
        ])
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
    // Recorded audio: use the full-context Transcription pass (sentence pieces cut at pauses, accurate
    // per-word timestamps, max 20 s per piece). The live streaming Session merges long stretches into a
    // single commit, which made VOD subtitles drift away from the spoken audio.
    let mut tr = tinyasr::Transcription::new(&entry.models, &lang, beam.clamp(1, 16))
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let mut segments: Vec<Value> = Vec::new();
    let env = energy_envelope(&pcm);
    let push_words = |ws: Vec<Word>, segments: &mut Vec<Value>| {
        let text = join_words(&ws);
        if text.trim().is_empty() { return; }
        let st = ws.first().map(|w| w.start as f64).unwrap_or(0.0) + extract_start;
        let en = ws.last().map(|w| w.end as f64).unwrap_or(0.0) + extract_start;
        if en <= start - 0.05 || st >= end { return; }
        // Long pieces (several sentences / a very long sentence) are split into caption-sized parts
        // (sentence punctuation first, then commas/spaces or a 44-char cap) so one subtitle never covers
        // 8-10 s or wraps into a wall of text. Time is divided by visible character count and snapped
        // onto the nearest real pause in the audio envelope.
        let parts = split_caption_parts(&text);
        let total_w: f64 = parts.iter().map(|p| caption_visible_len(p).max(1) as f64).sum::<f64>().max(1.0);
        let mut acc = 0.0_f64;
        let mut prev_t = st;
        let mut timed: Vec<(f64, f64, String)> = Vec::new();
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
                timed.push((prev_t, t_end, part.clone()));
            }
            prev_t = t_end;
        }

        // (1) duration cap: a caption still longer than VOD_MAX_CAPTION_SECS (slow speech / long pauses)
        // is split in half (at a natural break when possible) with time divided by visible character count.
        for _ in 0..6 {
            let mut changed = false;
            let mut next: Vec<(f64, f64, String)> = Vec::new();
            for (s, e, p) in timed.into_iter() {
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
            timed = next;
            if !changed { break; }
        }

        // (2) minimum display time: merge a very short caption (e.g. a 0.04 s "はい。") into a neighbour
        // when the combined text still fits the char cap, otherwise extend it to VOD_MIN_CAPTION_SECS.
        let mut idx = 0usize;
        while idx < timed.len() {
            if timed[idx].1 - timed[idx].0 < VOD_MIN_CAPTION_SECS {
                let cur_len = caption_visible_len(&timed[idx].2);
                if idx > 0 && caption_visible_len(&timed[idx - 1].2) + cur_len <= VOD_MAX_CAPTION_CHARS {
                    let (s0, _, t0) = timed.remove(idx - 1);
                    let (_, e1, t1) = timed.remove(idx - 1);
                    timed.insert(idx - 1, (s0, e1, join_caption_text(&t0, &t1)));
                    continue;
                }
                if idx + 1 < timed.len() && cur_len + caption_visible_len(&timed[idx + 1].2) <= VOD_MAX_CAPTION_CHARS {
                    let (s0, _, t0) = timed.remove(idx);
                    let (_, e1, t1) = timed.remove(idx);
                    timed.insert(idx, (s0, e1, join_caption_text(&t0, &t1)));
                    continue;
                }
                timed[idx].1 = timed[idx].0 + VOD_MIN_CAPTION_SECS;
            }
            idx += 1;
        }

        for (s, e, part) in timed {
            if e > s + 0.01 {
                segments.push(json!({
                    "start": (s.max(0.0) * 1000.0).round() / 1000.0,
                    "end": (e.max(0.0) * 1000.0).round() / 1000.0,
                    "text": part
                }));
            }
        }
    };
    for ch in pcm.chunks(16_000) {
        tr.push(ch);
        while let Some(ws) = tr.next() {
            push_words(ws, &mut segments);
        }
    }
    tr.finish();
    while let Some(ws) = tr.next() {
        push_words(ws, &mut segments);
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
    let default_lang = st.default_lang.clone();
    let r = tokio::task::spawn_blocking(move || {
        vod_transcribe_blocking(&path, start, end, &lang_req, beam, &models, lid.as_deref(), &default_lang)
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

    let translator = TranslatorCfg::from_env();
    let translator_label = translator.label();

    // Warm up DNS/TLS/HTTP pool so the first real subtitle translation is not slower than the rest.
    // Only for the Google web endpoint; local LLM / Gemini warm up on first use.
    if translator.kind == "google" {
        let http_warm = http.clone();
        let tcfg_warm = translator.clone();
        tokio::spawn(async move {
            let _ = fetch_translation(&http_warm, &tcfg_warm, "こんにちは", "ja", "th").await;
            let _ = fetch_translation(&http_warm, &tcfg_warm, "こんにちは", "ja", "en").await;
            let _ = fetch_translation(&http_warm, &tcfg_warm, "hello", "en", "th").await;
        });
    }

    let state = AppState {
        asr_tx,
        bus,
        http,
        translator,
        cache: Arc::new(Mutex::new(TrCache::default())),
        threads,
        port: cfg.port,
        load_ms,
        default_lang,
        models: registry,
        models_dir,
        vad_path,
        lid_model,
        audio_pending: pending,
        dropped_chunks: dropped,
    };

    let app = Router::new()
        .route("/api/config", get(config_handler))
        .route("/api/health", get(health_handler))
        .route("/api/translate", post(translate_handler))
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
    println!("  translator: {translator_label}");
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
}
