# VS Echo Caption — Performance & Quality Review

วัดบน MacBook Pro M2 Pro (12 cores) · macOS · Rust native + Docker (Colima Linux arm64, 13 vCPU / 8 GB)
ข้อมูลจาก benchmark จริง (`native/target/release/bench`), Playwright E2E กับ Chrome, และ `docker stats` — ยังไม่ได้วัดกับสตรีมจริงยาว ๆ หลายชั่วโมง

## คะแนนรวม: **7.6 / 10** (สำหรับใช้งานส่วนตัว 1 คนบนเครื่องเดียว) · **4.5 / 10** ถ้ามองเป็น production multi-user

| ด้าน | คะแนน | สรุปสั้น |
|---|---:|---|
| ความเร็วประมวลผล ASR (throughput) | **8.5** | Rust native 2.7–3.8× realtime บน M2 Pro · WASM ~1.15× |
| Latency ตอบสนอง (ซับสด + ประโยคจบ) | **8.0** | ซับสด ~1–1.5 วิหลังเริ่มพูด · ประโยคจบ ~0.1–0.2 วิหลัง commit (translate รวม) |
| การใช้ทรัพยากร (CPU / RAM / ขนาด) | **8.5** | container idle 83 MB · ระหว่างสตรีม ~86 MB · CPU ~78% ของ 1 คอร์ · image 157 MB |
| คุณภาพผลลัพธ์ (ASR + แปล) | **7.0** | โมเดล ja 43 MB ดีในเสียงชัด · แย่กับเพลง/เสียงทับซ้อน · Google Translate ดีแต่ไม่เป็นทางการ |
| เสถียรภาพ / ทนทานต่อโหลด | **6.5** | ไม่มี backpressure คิวเสียง, WS หลุดต้องรีเฟรช, Google 429 ได้ |
| Scalability / multi-user | **4.0** | ออกแบบ 1 เซสชันต่อ 1 เซิร์ฟเวอร์, ไม่มี auth, bind localhost |
| ความปลอดภัย & ความเป็นส่วนตัว | **7.5** | เสียงอยู่บนเครื่อง, CSP เข้ม, textContent กัน XSS, non-root container · ข้อความส่ง Google |
| คุณภาพโค้ด / บำรุงรักษา | **7.5** | Rust ชัดเจน zero-dep ฝั่ง Node, transport แยกดี · app.js ไฟล์เดียว ~950 บรรทัด |
| Deploy / Portability | **7.5** | native + Docker multi-stage · ต้อง Chrome/Edge เดสก์ท็อป · Docker ต้อง rebuild เมื่อแก้ public |
| UX / UI | **8.0** | ธีมใหม่, มิเตอร์เสียง, stepper, PiP, โหมดซับล้วน · ยังพึ่ง picker ของ Chrome และ embed ถูกจำกัด |
| Testing | **7.0** | E2E ครอบคลุม ไทย/อังกฤษ, capture stub, Docker port-forward · ไม่มี unit test/CI/สตรีมจริงอัตโนมัติ |

## ตัวเลขที่วัดได้

### ASR throughput (decode time vs ความยาวเสียง — ยิ่งมากยิ่งเร็ว)
| ไฟล์ทดสอบ | WASM 1 เธรด | Rust 1 เธรด | Rust 4 เธรด | Rust 6 เธรด |
|---|---:|---:|---:|---:|
| 18.3 วิ พูดต่อเนื่องไม่มีหยุด (worst case, ประโยคเดียวยาว) | ~1.15× (RTF 0.87) | 1.7× (RTF 0.59) | 2.3× | 2.5–2.7× (RTF 0.37) |
| 19.9 วิ มีเว้นจังหวะ 5 ประโยค | ~1.0–1.2× | 2.2× | 3.5× | **3.8×** (RTF 0.26) |
| 4.5 วิ ประโยคสั้น | — | — | 4.8× | 4.2× |

- 8 เธรดช้ากว่า 6 เธรด (3.2×) → การ cap ที่ 6 เธรด (P-cores) เหมาะแล้ว
- WASM (Node V8 relaxed SIMD) 18.3 วิ ใช้เวลา 15.9 วิ · ฝั่ง Chrome: ดีเลย์ซับประโยคจบ 0.9–1.6 วิ เทียบกับ Rust **0.1–0.2 วิ**

### Latency
| ขั้นตอน | ค่า |
|---|---|
| Worklet chunk | 40 ms (25 ครั้ง/วินาที, upstream 64 KB/s) |
| tinyasr streaming chunk / partial re-decode | 320 ms |
| แปลสด (partial) | throttle ≥800 ms/ครั้ง + เวลาแปล |
| แปลประโยคจบ | ยิงทันทีที่ commit + เวลาแปล |
| เวลาแปล (Rust, connection อุ่น) | 0.07–0.19 วิ (ตัวอย่าง 0.09, 0.10, 0.11, 0.19) · cache hit 0.004 วิ |
| เวลาแปล (Node WASM เดิม) | 0.11–0.78 วิ |
| โหลดโมเดล | Rust 160–290 ms · Docker 291 ms · WASM worker ~140 ms + โหลด 43 MB |
| ซับสดขึ้นจอ (ไฟล์ทดสอบ) | ~1.0–1.3 วิหลังเริ่มเสียง |
| ประโยคจบถึงซับไทย (finish) | ~0.1–0.2 วิ |

### ทรัพยากร
- **Docker container** (ตั้ง 4 เธรด): idle CPU 0% / RAM 82.9 MiB · ระหว่างไฟล์เสียงเรียลไทม์ CPU 77.7% ของ 1 คอร์ / RAM 85.6 MiB
- **Native binary**: 2.5 MB · peak RSS ตอน benchmark: 204 MB (1 เธรด) – 327–383 MB (6 เธรด รวมช่วงโหลด/ decode)
- **Image**: 157 MB (ส่วนใหญ่คือ Debian + โมเดล 43 MB) · build ครั้งแรก 87 วิ, incremental ~35–40 วิ
- **Frontend**: index 10.5 KB + app.js 43 KB + style.css 23.5 KB — ไม่มี framework/lock file ฝั่ง Node เลย
- **โมเดล**: ja.tzf 43.3 MB + silero_vad.onnx 2.2 MB

## ข้อดี (Pros)
1. **Rust native เร็วกว่า WASM 2–3 เท่า** และดีเลย์ซับจบสั้นกว่ามาก (0.1–0.2 วิ vs 0.9–1.6 วิ)
2. **แรมน้อยมาก** ต่อสตรีม (~86 MB ใน container) — เปิดคู่กับเกม/แท็บอื่นสบาย
3. **Translation proxy ใน Rust** มี keep-alive pool + warm-up + cache 800 รายการ + แยก cache ตามภาษา (ไทย/อังกฤษ) → เวลาแปลสั้นและนิ่ง
4. **ไม่ต้องใช้ dependency เยอะ**: Node zero-dep, Rust binary เดียว, frontend ไม่มี framework, โหลดหน้าเร็ว
5. **ออกแบบ transport สะอาด**: WS กับ WASM worker ใช้ message shape เดียวกัน → สลับ fallback ได้
6. **ความปลอดภัยพื้นฐานครบ**: CSP เข้ม, bind 127.0.0.1, DOM สร้างด้วย textContent ทุกจุด, container รัน non-root, vendored tinyasr ตรึง commit
7. **Docker ใช้งานได้จริง**: multi-stage, image เล็ก, port-forward latency ไม่ต่างจาก native ในทางปฏิบัติ

## ข้อเสีย / ความเสี่ยงด้าน performance
1. **ไม่มี backpressure / drop-old-audio** — เบราว์เซอร์ส่งเสียงทุก 40 ms เข้าคิว `unbounded_channel` ถ้าเครื่องช้าหรือ CPU โดนแย่ง คิวจะโตเรื่อย ๆ ซับจะหน่วงมากขึ้นโดยไม่แจ้ง (mention: ต้องเพิ่ม bounded queue + drop + แสดง backlog)
2. **ประโยคยาวไม่หยุด = แพงขึ้นเรื่อย ๆ** — tinyasr re-decode ประโยคเปิดทุก ~320 ms และเราส่งประโยคที่ยาวขึ้นไปแปลซ้ำทุก ≥800 ms; ควรจำกัดความยาวตอนแปล partial หรือบังคับ commit เมื่อเกิน N ตัวอักษร
3. **Google Translate เป็น unofficial endpoint** — latency แปรผัน 0.07–0.8 วิ, เสี่ยง 429 (เคยเจอตอนใช้ rustls), timeout 9 วิ, retry แค่ 1 ครั้ง — ถ้าเน็ตช้า/โดนจำกัด ซับจบจะรอ
4. **WASM fallback ช้า** — ~1.15× realtime บนเครื่องนี้ ถ้าเครื่องช้ากว่านี้จะตามเสียงไม่ทัน (ไม่มี adaptive drop)
5. **1 session ต่อ 1 เซิร์ฟเวอร์** — เปิดหลายแท็บที่ส่งเสียงพร้อมกันจะแย่ง/รีเซ็ต session กัน, ไม่มี multi-user/auth (ตั้งใจให้เป็นเครื่องมือส่วนตัว)
6. **WS หลุดแล้วต้องรีเฟรชหน้า** — ไม่มี auto-reconnect/backoff (ข้อความ error บอกให้รีเฟรช)
7. **Docker: public/ ถูก COPY เข้า image** — แก้ UI ต้อง rebuild image ทุกครั้ง (ต่างจาก native ที่อ่านจากดิสก์) — ควร mount volume สำหรับ dev
8. **ยังไม่มี metrics ในตัว** — ไม่มีตัวเลข backlog, translation ms, RTF โชว์ให้ผู้ใช้เห็น (มีแค่มิเตอร์เสียง)
9. **ข้อจำกัดแพลตฟอร์ม** — แชร์เสียงแท็บต้อง Chrome/Edge เดสก์ท็อป; embed YouTube/Twitch บางกรณีถูกจำกัด; live partial แปลไม่นิ่งในช่วงสั้น (เช่น “凶器” ก่อนแก้เป็น “วันนี้อากาศดี”)
10. **ผลทดสอบใช้เสียง TTS + ไฟล์ ไม่ใช่สตรีมจริงยาว ๆ** — ตัวเลข throughput ตัวจริงอาจต่างตามสำเนียง/เสียงรบกวน/ความยาวประโยค

## จุดที่ควรทำต่อ (เรียงตามผลตอบแทน)
1. Bounded audio queue + drop-oldest + แสดง “backlog ms” เล็ก ๆ ข้างมิเตอร์เสียง
2. จำกัดความยาว partial ที่ส่งแปล (เช่น 120 ตัวอักษรท้าย) + cache ตาม prefix
3. Auto-reconnect WebSocket (backoff) แทนการให้ผู้ใช้รีเฟรช
4. เพิ่ม fallback provider แปล (เช่น endpoint สำรอง/โมเดล local) และ backoff เมื่อเจอ 429
5. Docker: mount `public/` เป็น volume ใน compose สำหรับ dev หรือแยก image assets
6. เพิ่ม unit test ฝั่ง Rust (translate cache/parse, WS decoding) + Playwright เป็น CI + ทดสอบสตรีมจริง 30–60 นาที
7. ถ้าจะใช้หลายคน: แยก session ต่อ connection, จำกัดจำนวน concurrent, ใส่ auth/token
