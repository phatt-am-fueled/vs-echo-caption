#!/usr/bin/env python3
"""Local NLLB-200 translation service for VS Echo Caption.

POST /translate {"text", "from", "to", "model"?} -> {"text", "model"}
GET  /health                                     -> {"ok", "model", "loaded"}
GET  /models                                     -> {"models", "default", "loaded"}

Runs CTranslate2 NLLB-200 models on CPU with SentencePiece. Fully local: no network calls.
Every model directory under the models root (with a model.bin) can be selected per request via
"model"; the first request for a model loads it into memory (subsequent ones reuse it).
"""
import argparse
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# NLLB-200 (FLORES-200) codes for the UI's source and target languages.
LANG_CODES = {
    "af": "afr_Latn", "am": "amh_Ethi", "ar": "arb_Arab", "az": "azj_Latn", "be": "bel_Cyrl",
    "bg": "bul_Cyrl", "bn": "ben_Beng", "bs": "bos_Latn", "cs": "ces_Latn", "da": "dan_Latn",
    "de": "deu_Latn", "el": "ell_Grek", "en": "eng_Latn", "es": "spa_Latn", "et": "est_Latn",
    "fa": "pes_Arab", "fi": "fin_Latn", "fr": "fra_Latn", "gu": "guj_Gujr", "he": "heb_Hebr",
    "hi": "hin_Deva", "hr": "hrv_Latn", "hu": "hun_Latn", "hy": "hye_Armn", "id": "ind_Latn",
    "is": "isl_Latn", "it": "ita_Latn", "ja": "jpn_Jpan", "ka": "kat_Geor", "kk": "kaz_Cyrl",
    "km": "khm_Khmr", "kn": "kan_Knda", "ko": "kor_Hang", "ku": "ckb_Arab", "ky": "kir_Cyrl",
    "lo": "lao_Laoo", "lt": "lit_Latn", "lv": "lvs_Latn", "mk": "mkd_Cyrl", "ml": "mal_Mlym",
    "mn": "khk_Cyrl", "mr": "mar_Deva", "ms": "zsm_Latn", "my": "mya_Mymr", "nl": "nld_Latn",
    "no": "nob_Latn", "or": "ory_Orya", "pa": "pan_Guru", "pl": "pol_Latn", "pt": "por_Latn",
    "ro": "ron_Latn", "ru": "rus_Cyrl", "si": "sin_Sinh", "sk": "slk_Latn", "sl": "slv_Latn",
    "sq": "als_Latn", "sr": "srp_Cyrl", "sv": "swe_Latn", "ta": "tam_Taml", "te": "tel_Telu",
    "tg": "tgk_Cyrl", "th": "tha_Thai", "tk": "tuk_Latn", "tr": "tur_Latn", "uk": "ukr_Cyrl",
    "ur": "urd_Arab", "vi": "vie_Latn", "zh": "zho_Hans", "zh-cn": "zho_Hans",
    "zh-tw": "zho_Hant", "yue": "yue_Hant",
}


def nllb_code(lang):
    l = (lang or "").strip().lower().replace("_", "-")
    if l in LANG_CODES:
        return LANG_CODES[l]
    return LANG_CODES.get(l.split("-")[0])


def guess_source(text):
    """Best-effort source language for from=auto (the UI normally sends an explicit language)."""
    for ch in text:
        o = ord(ch)
        if 0x3040 <= o <= 0x30FF or 0x4E00 <= o <= 0x9FFF:
            return "ja"
        if 0xAC00 <= o <= 0xD7AF:
            return "ko"
        if 0x0E00 <= o <= 0x0E7F:
            return "th"
        if 0x0600 <= o <= 0x06FF:
            return "ar"
        if 0x0400 <= o <= 0x04FF:
            return "ru"
        if 0x0900 <= o <= 0x097F:
            return "hi"
    return "en"


class Nllb:
    def __init__(self, model_dir, threads):
        import ctranslate2
        import sentencepiece as spm

        self._lock = threading.Lock()
        self.translator = ctranslate2.Translator(
            model_dir, device="cpu", compute_type="int8", intra_threads=threads, inter_threads=1
        )
        self.sp = spm.SentencePieceProcessor(model_file=os.path.join(model_dir, "sentencepiece.bpe.model"))

    def translate(self, text, src, tgt):
        tokens = [src] + self.sp.encode(text, out_type=str) + ["</s>"]
        with self._lock:
            res = self.translator.translate_batch(
                [tokens],
                target_prefix=[[tgt]],
                beam_size=4,
                max_decoding_length=256,
                repetition_penalty=1.05,
            )
        out = list(res[0].hypotheses[0])
        if out and out[0] == tgt:
            out = out[1:]
        return self.sp.decode(out).strip()


class ModelManager:
    """Holds the available NLLB-200 model directories and lazily loads/switches between them."""

    def __init__(self, models_root, default_dir, threads):
        self.models_root = models_root
        self.threads = threads
        # _meta_lock guards the dicts only (fast, never held during a model load) so /health and
        # /models stay responsive while another request loads/switches a model.
        self._meta_lock = threading.Lock()
        self._load_lock = threading.Lock()
        self._models = {}
        self._current = None
        self._dirs = {}
        default_dir = os.path.normpath(default_dir)
        default_name = os.path.basename(default_dir)
        if os.path.isfile(os.path.join(default_dir, "model.bin")):
            self._dirs[default_name] = default_dir
        if os.path.isdir(models_root):
            try:
                for name in sorted(os.listdir(models_root)):
                    path = os.path.join(models_root, name)
                    if name not in self._dirs and os.path.isfile(os.path.join(path, "model.bin")):
                        self._dirs[name] = path
            except OSError:
                pass
        if not self._dirs:
            raise SystemExit(
                f"NMT model not found in {default_dir} (or {models_root}) — run ./scripts/setup-nmt.sh [600M|1.3B] first"
            )
        self.default = default_name if default_name in self._dirs else sorted(self._dirs.keys())[0]
        # Preload the default model so the service is ready only after it is usable.
        self.get(self.default)

    def names(self):
        with self._meta_lock:
            return sorted(self._dirs.keys())

    def loaded(self):
        with self._meta_lock:
            return sorted(self._models.keys())

    def current(self):
        with self._meta_lock:
            return self._current

    def info(self):
        with self._meta_lock:
            out = []
            for name in sorted(self._dirs.keys()):
                try:
                    sz = os.path.getsize(os.path.join(self._dirs[name], "model.bin"))
                except OSError:
                    sz = 0
                out.append({"name": name, "size_mb": int(sz / 1_048_576)})
            return out

    def get(self, name=None):
        name = name or self.default
        with self._meta_lock:
            if name not in self._dirs:
                raise KeyError(name)
            m = self._models.get(name)
            if m is not None:
                self._current = name
                return m
        with self._load_lock:
            with self._meta_lock:
                m = self._models.get(name)
                if m is not None:
                    self._current = name
                    return m
                path = self._dirs[name]
            print(f"Loading NLLB model: {path} (threads={self.threads})", flush=True)
            m = Nllb(path, self.threads)
            with self._meta_lock:
                self._models[name] = m
                self._current = name
            print(f"NLLB model ready: {name}", flush=True)
            return m


class Handler(BaseHTTPRequestHandler):
    server_version = "VS-Echo-NMT/1.1"

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass  # client disconnected (e.g. a health check that timed out during a slow model load)

    def log_message(self, fmt, *args):
        if self.server.verbose:
            super().log_message(fmt, *args)

    def do_GET(self):
        path = self.path.split("?", 1)[0].rstrip("/")
        mgr = self.server.models
        if path in ("", "/health"):
            return self._send(200, {"ok": True, "model": mgr.current() or mgr.default, "loaded": mgr.loaded()})
        if path == "/models":
            return self._send(200, {"models": mgr.names(), "default": mgr.default, "loaded": mgr.loaded(), "info": mgr.info()})
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path.split("?", 1)[0].rstrip("/") not in ("/translate", "/v1/translate"):
            return self._send(404, {"error": "not found"})
        try:
            n = int(self.headers.get("Content-Length", "0"))
            req = json.loads(self.rfile.read(n) or b"{}")
        except Exception as e:
            return self._send(400, {"error": f"bad request: {e}"})
        text = str(req.get("text") or "").strip()
        if not text:
            return self._send(400, {"error": "text is required"})
        if len(text) > 3000:
            return self._send(413, {"error": "text too long"})
        src_lang = str(req.get("from") or "auto").strip().lower()
        if src_lang == "auto":
            src_lang = guess_source(text)
        tgt_lang = str(req.get("to") or "th").strip().lower()
        src = nllb_code(src_lang)
        tgt = nllb_code(tgt_lang)
        if not src or not tgt:
            return self._send(400, {"error": f"unsupported language: {src_lang} -> {tgt_lang}"})
        mgr = self.server.models
        model = str(req.get("model") or "").strip() or None
        if model is not None and model not in mgr.names():
            return self._send(400, {"error": f"unknown model: {model} (available: {', '.join(mgr.names())})"})
        if src == tgt:
            return self._send(200, {"text": text, "from": src_lang, "to": tgt_lang, "model": model or mgr.default})
        try:
            nllb = mgr.get(model)
        except KeyError:
            return self._send(400, {"error": f"unknown model: {model}"})
        except Exception as e:
            return self._send(500, {"error": f"failed to load model: {e}"})
        try:
            out = nllb.translate(text, src, tgt)
        except Exception as e:
            return self._send(500, {"error": f"translate failed: {e}"})
        if not out:
            return self._send(500, {"error": "empty translation"})
        self._send(200, {"text": out, "model": model or mgr.default})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8765")))
    ap.add_argument(
        "--model-dir",
        default=os.environ.get("VS_NMT_MODEL_DIR", "/models/nllb-200-distilled-600M-ct2-int8"),
    )
    ap.add_argument("--models-dir", default=os.environ.get("VS_NMT_MODELS_DIR", "/models"))
    ap.add_argument("--threads", type=int, default=int(os.environ.get("VS_NMT_THREADS", "4")))
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    mgr = ModelManager(args.models_dir, args.model_dir, args.threads)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    srv.models = mgr
    srv.verbose = args.verbose
    print(
        f"NMT server ready on http://{args.host}:{args.port} "
        f"(default={mgr.default}, models={', '.join(mgr.names())})",
        flush=True,
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
