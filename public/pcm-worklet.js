// AudioWorklet: resample an arbitrary-rate, mono-downmixed input stream to 16 kHz mono float in
// 640-sample (40 ms) pieces and post them to the main thread.
// The 3-tap average before linear interpolation is the same resampler the tinyasr web demo uses.
class Pcm16k extends AudioWorkletProcessor {
  constructor() {
    super();
    this.r = sampleRate / 16000;
    this.t = 0; this.p = 0; this.q = 0; this.out = [];
  }
  process(inputs) {
    const ch = inputs[0] && inputs[0][0];
    if (!ch) return true;
    const r = this.r, n = ch.length, x = new Float32Array(n);
    for (let j = 0; j < n; j++) {
      const a = j > 0 ? ch[j - 1] : this.p, b = ch[j], d = j + 1 < n ? ch[j + 1] : ch[j];
      x[j] = r >= 2 ? (a + b + d) / 3 : b;
    }
    let t = this.t;
    while (t < n - 1) {
      const k = Math.floor(t), f = t - k, a = k < 0 ? this.q : x[k];
      this.out.push(a + (x[k + 1] - a) * f);
      t += r;
    }
    this.t = t - n; this.p = ch[n - 1]; this.q = x[n - 1];
    if (this.out.length >= 640) {
      const o = Float32Array.from(this.out);
      this.out = [];
      this.port.postMessage(o, [o.buffer]);
    }
    return true;
  }
}
registerProcessor('pcm16k', Pcm16k);
