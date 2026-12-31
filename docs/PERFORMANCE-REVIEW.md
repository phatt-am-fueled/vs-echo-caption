# VS Echo Caption — Performance & Quality Review

Measured on a MacBook Pro M2 Pro (12 cores) · macOS · Rust native + Docker (Colima Linux arm64, 13 vCPU / 8 GB)
Data from real benchmarks (`native/target/release/bench`), Playwright E2E with Chrome, and `docker stats` — not yet measured against long multi-hour live streams.

## Overall score: **7.6 / 10** (single-user, single-machine personal use) · **4.5 / 10** as production multi-user

| Area | Score | Summary |
|---|---:|---|
| ASR throughput | **8.5** | Rust native 2.7–3.8× realtime on M2 Pro · WASM ~1.15× |
| Response latency (live + final sentences) | **8.0** | Live captions ~1–1.5 s after speech starts · final sentence ~0.1–0.2 s after commit (including translation) |
| Resource usage (CPU / RAM / size) | **8.5** | Idle container 83 MB · during stream ~86 MB · CPU ~78% of 1 core · image 157 MB |
| Output quality (ASR + translation) | **7.0** | 43 MB ja model is good on clear speech · weak on music/overlapping audio · Google Translate is good but unofficial |
| Stability / load tolerance | **6.5** | No audio-queue backpressure, WS disconnect requires refresh, Google may return 429 |
| Scalability / multi-user | **4.0** | Designed for 1 session per server, no auth, bound to localhost |
| Security & privacy | **7.5** | Audio stays on-device, strict CSP, textContent prevents XSS, non-root container · text is sent to Google |
| Code quality / maintainability | **7.5** | Clear Rust, zero-dep Node side, clean transport separation · single ~950-line app.js |
| Deploy / Portability | **7.5** | Native + Docker multi-stage · requires desktop Chrome/Edge · Docker needs rebuild after editing public |
| UX / UI | **8.0** | New theme, audio meter, stepper, PiP, subtitles-only mode · still relies on Chrome's picker and embeds are restricted |
| Testing | **7.0** | E2E covers Thai/English, capture stub, Docker port-forward · no unit tests/CI/automated real-stream tests |

## Measured numbers

### ASR throughput (decode time vs audio length — higher is faster)
| Test file | WASM 1 thread | Rust 1 thread | Rust 4 threads | Rust 6 threads |
|---|---:|---:|---:|---:|
| 18.3 s continuous speech, no pauses (worst case, one long sentence) | ~1.15× (RTF 0.87) | 1.7× (RTF 0.59) | 2.3× | 2.5–2.7× (RTF 0.37) |
| 19.9 s with pauses, 5 sentences | ~1.0–1.2× | 2.2× | 3.5× | **3.8×** (RTF 0.26) |
| 4.5 s short sentence | — | — | 4.8× | 4.2× |

- 8 threads are slower than 6 threads (3.2×) → capping at 6 threads (P-cores) is the right choice
- WASM (Node V8 relaxed SIMD) took 15.9 s for 18.3 s of audio · in Chrome: final-sentence subtitle delay 0.9–1.6 s vs Rust **0.1–0.2 s**

### Latency
| Stage | Value |
|---|---|
| Worklet chunk | 40 ms (25 times/second, upstream 64 KB/s) |
| tinyasr streaming chunk / partial re-decode | 320 ms |
| Live translation (partial) | throttle ≥800 ms per request + translation time |
| Final sentence translation | fired immediately on commit + translation time |
| Translation time (Rust, warm connection) | 0.07–0.19 s (samples 0.09, 0.10, 0.11, 0.19) · cache hit 0.004 s |
| Translation time (legacy Node WASM) | 0.11–0.78 s |
| Model load | Rust 160–290 ms · Docker 291 ms · WASM worker ~140 ms + 43 MB load |
| Live caption on screen (test file) | ~1.0–1.3 s after audio starts |
| Final sentence to Thai subtitle (finish) | ~0.1–0.2 s |

### Resources
- **Docker container** (4 threads configured): idle CPU 0% / RAM 82.9 MiB · during realtime audio playback CPU 77.7% of 1 core / RAM 85.6 MiB
- **Native binary**: 2.5 MB · peak RSS during benchmark: 204 MB (1 thread) – 327–383 MB (6 threads, including load/decode)
- **Image**: 157 MB (mostly Debian + the 43 MB model) · first build 87 s, incremental ~35–40 s
- **Frontend**: index 10.5 KB + app.js 43 KB + style.css 23.5 KB — no framework or lock file on the Node side
- **Models**: ja.tzf 43.3 MB + silero_vad.onnx 2.2 MB

## Pros
1. **Rust native is 2–3× faster than WASM** and final-sentence delay is much shorter (0.1–0.2 s vs 0.9–1.6 s)
2. **Very low RAM** per stream (~86 MB in the container) — comfortable alongside games and other tabs
3. **Translation proxy in Rust** has a keep-alive pool + warm-up + 800-entry cache + per-language cache (Thai/English) → fast, stable translation times
4. **Few dependencies**: zero-dep Node, single Rust binary, no frontend framework, fast page load
5. **Clean transport design**: WS and the WASM worker share the same message shapes → easy fallback switching
6. **Solid baseline security**: strict CSP, bound to 127.0.0.1, DOM built with textContent everywhere, non-root container, vendored tinyasr pinned to a commit
7. **Docker is practical**: multi-stage, small image, port-forward latency practically the same as native

## Cons / performance risks
1. **No backpressure / drop-old-audio** — the browser sends audio every 40 ms into an `unbounded_channel`; if the machine is slow or CPU is contended the queue grows and captions lag silently (note: add a bounded queue + drop + show backlog)
2. **Long uninterrupted sentences get more expensive over time** — tinyasr re-decodes the open sentence every ~320 ms and we resend longer and longer text for translation every ≥800 ms; limit partial translation length or force a commit after N characters
3. **Google Translate is an unofficial endpoint** — latency varies 0.07–0.8 s, risk of 429 (seen with rustls), 9 s timeout, only 1 retry — on a slow/rate-limited network final captions will wait
4. **WASM fallback is slow** — ~1.15× realtime on this machine; on slower machines it cannot keep up with audio (no adaptive drop)
5. **1 session per server** — multiple tabs sending audio at once compete/reset each other's session; no multi-user/auth (intentionally a personal tool)
6. **WS disconnect requires a page refresh** — no auto-reconnect/backoff (error message tells the user to refresh)
7. **Docker: public/ is COPY'd into the image** — editing the UI requires rebuilding the image every time (unlike native which reads from disk) — should mount a volume for dev
8. **No built-in metrics** — no backlog, translation ms, or RTF shown to the user (only the audio meter)
9. **Platform limitations** — tab audio capture needs desktop Chrome/Edge; YouTube/Twitch embeds are restricted in some cases; live partial translation is unstable on short fragments (e.g. “凶器” before being corrected to “the weather is nice today”)
10. **Test results use TTS audio + files, not long real streams** — real throughput numbers may vary with accent/noise/sentence length

## Next steps (ordered by return on effort)
1. Bounded audio queue + drop-oldest + show a small “backlog ms” next to the audio meter
2. Limit the length of partial text sent for translation (e.g. the last 120 characters) + prefix-based cache
3. Auto-reconnect WebSocket (backoff) instead of asking the user to refresh
4. Add a fallback translation provider (e.g. backup endpoint/local model) and backoff on 429
5. Docker: mount `public/` as a volume in compose for dev, or separate image assets
6. Add Rust unit tests (translate cache/parse, WS decoding) + Playwright in CI + 30–60 minute real-stream tests
7. For multi-user use: per-connection sessions, concurrency limits, auth/token
