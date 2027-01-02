# VS Echo Caption

**Repo:** `vs-echo-caption`  
**Description:** Real-time multilingual captions for YouTube, Twitch, and local video/audio files — on-device ASR with a Rust backend, live translation, rolling VOD pre-translation, and UI-managed language models.

Default ASR: [tinyasr](https://github.com/dkaraush/tinyasr) (Apache-2.0). Model-agnostic by design — languages and models can be swapped from the UI.

## Screenshots

> Demo video: **Big Buck Bunny** — © Blender Foundation, licensed under Creative Commons Attribution 3.0 (CC-BY 3.0), used via its public YouTube URL `https://www.youtube.com/watch?v=aqz-KE-bpKQ`. Subtitles shown are generated from sample audio.

| Live YouTube example + subtitles | Transcript drawer | Local VOD · rolling look-ahead |
|:---:|:---:|:---:|
| ![Live YouTube example with subtitles](docs/screenshots/01-live-youtube.png) | ![Transcript drawer](docs/screenshots/02-transcript.png) | ![Local VOD rolling look-ahead](docs/screenshots/03-vod-rolling.png) |

| Model manager | Missing model warning + Download | Subtitles-only view |
|:---:|:---:|:---:|
| ![Model manager](docs/screenshots/04-model-manager.png) | ![Missing model warning](docs/screenshots/05-missing-model.png) | ![Subtitles-only view](docs/screenshots/06-subtitles-only.png) |

## Features

- **Multilingual source audio** — Japanese, English, Spanish, Italian, Portuguese are bundled; 37 upstream language models are listed in the UI and can be downloaded on demand.
- **15 target languages** — Thai (default), English, Japanese, Chinese (Simplified/Traditional), Korean, Spanish, French, German, Portuguese, Vietnamese, Indonesian, Russian, Arabic, Hindi.
- **Auto source detection** — optional `Auto` mode using `tinylid` to detect the spoken language and load the matching model.
- **Live tab capture** — captures paid/free YouTube or Twitch audio from a browser tab (Chrome/Edge `getDisplayMedia`), with live preview translation, finalized sentence translation, bounded audio queue (10 s backpressure), and WebSocket auto-reconnect.
- **Local VOD mode** — open a local video/audio file with translated captions, 3-minute rolling look-ahead pre-translation, and seek-aware queueing. Consecutive very short ASR captions are merged into one readable line, and the previous source line is passed as context to local LLM translators.
- **Automatic quality modes** — video content uses high-accuracy mode (`beam 6`, more retries) with a live preview translation so captions appear quickly and after seeks, while finalized sentences are re-translated accurately; live streams use low-latency realtime mode.
- **Subtitle tools** — single-line realtime subtitle overlay that follows the speech and disappears during silence, draggable position (saved), fullscreen, Picture-in-Picture floating subtitles, subtitle-only layout, adjustable size/opacity, transcript drawer with time ranges per line (click a VOD line to seek), cached translations so seeking back never re-translates, copy all. VOD captions are clipped to 44 visible characters at a Thai word boundary on the overlay (the transcript keeps the full translation) and extend into the following silence, up to 2 s extra and never past 6.5 s or the next caption, so translated lines stay readable at ~17 chars/sec.
- **Model manager (UI)** — enable/disable models without restarting, upload local `.tzf`/`.tzf.gz` files, download missing models with one click, or delete model files.
- **Models panel (UI)** — a single **Models** button opens one panel with both groups in the same view, styled alike: **Translation model** (every ready translation model on this machine — installed NLLB-200 NMT models 600M / 1.3B and installed Ollama chat models — ranked by test score when available, then speed and local resource use, with a mode badge such as *Fast & light* / *Higher accuracy* / *Best quality · heavy*; models that were benchmarked show their measured **Tested ja→th** strip (chrF-6 vs Google Translate reference + median seconds per line on 99 ASR lines) with Quality / Speed level bars set from that measured score and latency, while other models show Quality / Speed / RAM estimate meter bars (RAM is always a local resource estimate) — click one to use it immediately) and **TinyASR speech models** (cards with Enable/Disable and Delete, upload `.tzf`/`.tzf.gz`, delete). The translation model choice applies immediately, is saved on the server (`data/settings.json`) and survives restarts; no compose edit or rebuild.
- **Rust native backend** — Rust/axum server over WebSocket for real-time ASR (streaming partials with full-context second pass, beam 4) and a translation proxy. Pluggable translation provider: local NLLB-200 NMT service (compose default), a local LLM via Ollama / LM Studio, Google Translate, or the Gemini API.

## Deploy with Docker Compose

```bash
git clone git@github.com:phatt-am-fueled/vs-echo-caption.git
cd vs-echo-caption
./scripts/setup-assets.sh   # download runtime assets + base models (~80 MB; required)
./scripts/setup-nmt.sh      # download the local NLLB-200 translation model (~625 MB; required by the compose nmt service)
docker compose up -d --build
# open http://localhost:8787
```

The Docker image includes `ffmpeg` (needed for VOD). `./public` is mounted read-write so UI changes and model uploads/downloads take effect without rebuilding.

## How to use

1. Open a YouTube/Twitch link in the URL bar, **or** click **Video / Audio (VOD)…** to play a local file.
2. For live streams: click **Start tab captions**, pick the tab playing the stream, and tick **Share tab audio**. Playing the stream in a separate tab works fine.
3. Pick **Source** (or `Auto-detect`) and **Target**. If the source language has no local model yet, a red **! Model not ready** warning appears next to the menu — click **Download**.
4. Open **Transcript ▾** to see history; adjust subtitle size/opacity on the right.
5. Open **Models** to pick the translation model and manage speech recognition models from the browser.
6. Open **Models** to pick a ready local translation model (NLLB-200 600M/1.3B or an installed Ollama model) and to manage speech recognition models, all in one panel — the selected translation model becomes active immediately.

### Content types and automatic modes

| Content | Badge | Mode |
|---|---|---|
| YouTube watch / youtu.be / shorts | YouTube Video | High accuracy · beam 6 · live preview + final translation |
| YouTube `/live/` link | YouTube Live Stream | Live realtime · preview + sentence translation |
| Twitch channel | Twitch Live Stream | Live realtime · preview + sentence translation |
| Twitch VOD | Twitch VOD | High accuracy · beam 6 · live preview + final translation |
| Local file | Local File | High accuracy · 3-minute rolling look-ahead VOD |

## Translation providers

The translator is selected with environment variables (code default: Google Translate; **the bundled `compose.yaml` defaults to the fully local NLLB-200 NMT service**). The **Translation model** section of the UI **Models** panel applies a ready local model on top of these defaults; the same values can be overridden through the `/api/settings` API, persisted in `data/settings.json` (Docker volume `vs-echo-data`; reset with `POST /api/settings/reset`).

| Provider | Variables | Notes |
|---|---|---|
| Local NLLB-200 NMT (compose default) | `VS_TRANSLATOR=nmt`, `VS_NMT_URL` (default `http://127.0.0.1:8765/translate`), optional `VS_NMT_MODEL`; nmt service: `VS_NMT_MODEL_DIR`, `VS_NMT_MODELS_DIR`, `VS_NMT_THREADS` | `nmt/` CTranslate2 + SentencePiece service, `./scripts/setup-nmt.sh [600M\|1.3B]` downloads models into `nmt-models/`. The service lists all installed models at `GET /models` and loads the one requested per call (custom panel: NMT model dropdown), so 600M and 1.3B can be switched live. Fully local, fast and deterministic; no LLM |
| Local LLM (Ollama / LM Studio) | `VS_TRANSLATOR=local`, `VS_LOCAL_URL`, `VS_LOCAL_MODEL`, optional `VS_LOCAL_API_KEY`, optional `VS_LOCAL_REASONING_EFFORT`, optional `VS_LLM_INSTRUCTION` | OpenAI-compatible `/chat/completions`; fully local, no quota. In Docker use `http://host.docker.internal:11434/v1` (Ollama) or `:1234/v1` (LM Studio). Set `VS_LOCAL_REASONING_EFFORT=none` for thinking models (e.g. Qwen3.5 on Ollama) so thinking is off and subtitle translation stays fast. `VS_LLM_INSTRUCTION` / Custom instruction is appended to the system prompt for tone/glossary control. Dedicated translation models get their own prompt format automatically: `plamo-3-translate` models receive the `[plamo-translate]\ntarget_lang=..\nsource_lang=..` system header with their stop tokens, and `hy-mt3` models receive a bare translation instruction (no system message) — e.g. `hf.co/pfnet/plamo-3-translate-2b-GGUF:Q4_K_M` or `hy-mt3:1.8b-q4` |
| Google Translate | — | Free web endpoints, no key; can rate-limit |
| Gemini API | `VS_TRANSLATOR=gemini`, `GEMINI_API_KEY`, optional `VS_GEMINI_MODEL` (default `gemini-2.5-flash`) | Fast cloud translation |

Runtime tuning (env or `/api/settings`): `VS_LIVE_MAX_OPEN` (seconds a live open sentence grows before cutting at a word pause, default `8`, `0` disables), `VS_VOD_AUDIO_FILTER` (ffmpeg `-af` pre-filter for VOD, default `highpass=f=120,lowpass=f=5500`; `none` disables).

```yaml
# compose.yaml — local NLLB-200 service (default in this repo)
environment:
  - VS_TRANSLATOR=nmt
  - VS_NMT_URL=http://nmt:8765/translate
```

Switch to the local LLM instead:

```yaml
environment:
  - VS_TRANSLATOR=local
  - VS_LOCAL_URL=http://host.docker.internal:11434/v1
  - VS_LOCAL_MODEL=qwen3.5:4b
  - VS_LOCAL_REASONING_EFFORT=none
```

Live preview translations are debounced (`PARTIAL_MIN_GAP = 500 ms`) and only the open sentence is sent, so caption updates follow the speech without waiting for the sentence to finish.

## Models and data

- Model files live in `public/models/` (`.tzf`, plus `silero_vad.onnx` and `tinylid.bin`); disabled state is saved in `public/models/.models-state.json`.
- The model picked in the UI is saved in `data/settings.json` (inside the `vs-echo-data` Docker volume; override the path with `VS_SETTINGS_FILE`). `VS_OLLAMA_URL` (compose default `http://host.docker.internal:11434`) is where the picker lists installed Ollama models.
- Upstream models are pinned to tinyasr commit `c2e03f26442ab2e4b9e14c3919a85eede2f86d84`.
- Running `./scripts/setup-assets.sh` downloads the base assets (Japanese + English/Spanish/Italian/Portuguese models, VAD, tinylid, WASM runtime).
- Uploaded VOD files are stored temporarily under the OS temp folder (`vs-echo-caption-vod/`).
- Audio stays local on your machine. Recognized text goes only to the selected translation provider (local NLLB-200 NMT by default; only if you configure a cloud provider via env/`/api/settings` does text leave the machine); disable **Auto-translate** to avoid any translation request.

## Known limitations

- Tab audio capture requires desktop Chrome/Edge.
- Embedded YouTube/Twitch streams still use the realtime capture pipeline; pre-translation from YouTube/Twitch VOD URLs would require `yt-dlp` integration (not bundled yet). Rolling pre-translation currently applies to local VOD files.
- Google Translate web endpoints are unofficial (no SLA, can rate-limit); a fallback endpoint is used and failed requests are retried with backoff.
- Model weights are loaded at startup; disabled models keep their memory until the server restarts.
- Single-user local app; no authentication or multi-user support.

## Credits

Speech recognition by **tinyasr** (Apache-2.0) — vendored under `native/vendor/tinyasr` / `public/vendor`, model assets from the upstream repository.
