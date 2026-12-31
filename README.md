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
- **Local VOD mode** — open a local video/audio file with translated captions, 3-minute rolling look-ahead pre-translation, and seek-aware queueing.
- **Automatic quality modes** — video/local files use high-accuracy mode (`beam 6`, finalized sentences only, more retries); live streams use low-latency realtime mode.
- **Subtitle tools** — draggable subtitle overlay (position saved), fullscreen, Picture-in-Picture floating subtitles, subtitle-only layout, adjustable size/opacity, transcript drawer, copy all.
- **Model manager (UI)** — enable/disable models without restarting, upload local `.tzf`/`.tzf.gz` files, download missing models with one click, or delete model files.
- **Rust native + WASM fallback** — Rust/axum backend over WebSocket for speed; Node + tinyasr WASM fallback for environments without Cargo.

## Run

### Docker (recommended)

```bash
git clone git@github.com:phatt-am-fueled/vs-echo-caption.git
cd vs-echo-caption
./scripts/setup-assets.sh   # download WASM runtime + base models (~80 MB; required)
docker compose up -d --build
# open http://localhost:8787
```

The Docker image includes `ffmpeg` (needed for VOD). `./public` is mounted read-write so UI changes and model uploads/downloads take effect without rebuilding.

### Local (Rust)

```bash
./scripts/setup-assets.sh   # download WASM runtime + base models (~80 MB; required)
npm start                   # or ./start.sh — builds Rust if needed, then serves on :8787
```

Requires Rust; VOD mode also requires `ffmpeg` on your machine.

### WASM fallback

```bash
npm run start:wasm   # also runs ./scripts/setup-assets.sh automatically
```

## How to use

1. Open a YouTube/Twitch link in the URL bar, **or** click **Video / Audio (VOD)…** to play a local file.
2. For live streams: click **Start tab captions**, pick the tab playing the stream, and tick **Share tab audio**. Playing the stream in a separate tab works fine.
3. Pick **Source** (or `Auto-detect`) and **Translate to**. If the source language has no local model yet, a red **! Model not ready** warning appears next to the menu — click **Download**.
4. Open **Transcript ▾** to see history; adjust subtitle size/opacity on the right.
5. Open **Models** to manage language models from the browser.

### Content types and automatic modes

| Content | Badge | Mode |
|---|---|---|
| YouTube watch / youtu.be / shorts | YouTube Video | High accuracy · beam 6 · sentence-only translation |
| YouTube `/live/` link | YouTube Live Stream | Live realtime · preview + sentence translation |
| Twitch channel | Twitch Live Stream | Live realtime · preview + sentence translation |
| Twitch VOD | Twitch VOD | High accuracy · beam 6 · sentence-only translation |
| Local file | Local File | High accuracy · 3-minute rolling look-ahead VOD |

## Architecture (short)

```
Browser (Chrome / Edge)
  Tab audio -> AudioWorklet (16 kHz mono) -> WebSocket /ws -> Rust + tinyasr
  Local VOD file -> POST /api/vod/upload -> ffmpeg chunks -> tinyasr + translations
  Captions -> /api/translate -> local proxy -> Google Translate (keep-alive + LRU cache)
  Model manager -> /api/models/* -> public/models/*.tzf + live registry
```

Main endpoints:

- `GET /api/config` — backend info, active source languages, model catalog, auto-detect availability
- `POST /api/translate` — `{ text, from, to }`; supports `from: "auto"` and any Google target code
- `GET /api/models` — model list/status/languages/catalog
- `POST /api/models/toggle` — `{ file, enabled }`
- `POST /api/models/upload?name=file.tzf` — upload `.tzf` or `.tzf.gz` (validated before install)
- `POST /api/models/download` — `{ file }`; download a catalog model from upstream and load it live
- `POST /api/models/delete` — `{ file }`
- `POST /api/vod/upload`, `POST /api/vod/transcribe` — local VOD upload and 60 s chunk transcription
- `GET /ws` — live ASR stream

## Models and data

- Model files live in `public/models/` (`.tzf`, plus `silero_vad.onnx` and `tinylid.bin`); disabled state is saved in `public/models/.models-state.json`.
- Upstream models are pinned to tinyasr commit `c2e03f26442ab2e4b9e14c3919a85eede2f86d84`.
- Running `./scripts/setup-assets.sh` downloads the base assets (Japanese + English/Spanish/Italian/Portuguese models, VAD, tinylid, WASM runtime).
- Uploaded VOD files are stored temporarily under the OS temp folder (`vs-echo-caption-vod/`).
- Audio stays local on your machine. Recognized text is sent to Google Translate through the local proxy; disable **Auto-translate** to avoid that.

## Known limitations

- Tab audio capture requires desktop Chrome/Edge.
- Embedded YouTube/Twitch streams still use the realtime capture pipeline; pre-translation from YouTube/Twitch VOD URLs would require `yt-dlp` integration (not bundled yet). Rolling pre-translation currently applies to local VOD files.
- Google Translate web endpoints are unofficial (no SLA, can rate-limit); a fallback endpoint is used and failed requests are retried with backoff.
- Model weights are loaded at startup; disabled models keep their memory until the server restarts.
- Single-user local app; no authentication or multi-user support.

## Credits

Speech recognition by **tinyasr** (Apache-2.0) — vendored under `native/vendor/tinyasr` / `public/vendor`, model assets from the upstream repository.
