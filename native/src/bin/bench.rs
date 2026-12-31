//! Native throughput benchmark for the tinyasr streaming session.
//! Usage: bench <audio.f32> [threads] [beam] [lang]
//!   audio.f32 = 16 kHz mono float32 little-endian (e.g. ffmpeg -i x.wav -ar 16000 -ac 1 -f f32le x.f32)
//! Runs from the project root (loads models from public/models).

use std::time::Instant;
use tinyasr::{Event, Models, Options, Session, Word};

fn join(ws: &[Word]) -> String {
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

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        eprintln!("usage: bench <audio.f32> [threads] [beam] [lang]");
        std::process::exit(2);
    }
    let file = &args[0];
    let threads: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(4).max(1);
    let beam: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(4).max(1);
    let lang = args.get(3).cloned().unwrap_or_else(|| "ja".to_string());

    let raw = std::fs::read(file).expect("read audio file");
    let pcm: Vec<f32> = raw.chunks_exact(4).map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]])).collect();
    let audio_s = pcm.len() as f64 / 16000.0;

    let tl = Instant::now();
    let mut models = Models::load_file("public/models/ja.tzf", "public/models/silero_vad.onnx").expect("load models");
    if threads > 1 {
        models.set_threads(threads);
    }
    let load_ms = tl.elapsed().as_secs_f64() * 1000.0;

    let clock0 = Instant::now();
    let opts = Options {
        clock: Some(Box::new(move || clock0.elapsed().as_secs_f64())),
        beam,
        ..Options::default()
    };
    let mut s = Session::new(&models, &lang, opts).expect("session");

    let t = Instant::now();
    let mut commits: Vec<String> = Vec::new();
    let mut partials = 0usize;
    let mut last_partial = String::new();
    for ch in pcm.chunks(640) {
        for e in s.push(ch) {
            match e {
                Event::Commit(w) => commits.push(join(&w)),
                Event::Partial { open, tail } => {
                    partials += 1;
                    let mut all = open;
                    all.extend(tail);
                    last_partial = join(&all);
                }
                _ => {}
            }
        }
    }
    for e in s.finish() {
        if let Event::Commit(w) = e {
            commits.push(join(&w));
        }
    }
    let elapsed = t.elapsed().as_secs_f64();

    println!("audio: {audio_s:.2}s | threads: {threads} | beam: {beam} | lang: {lang}");
    println!("model load: {load_ms:.0} ms");
    println!("decode: {elapsed:.3}s  =>  {:.1}x realtime  (RTF {:.4})", audio_s / elapsed, elapsed / audio_s);
    println!("partial updates: {partials} | commits: {}", commits.len());
    if !commits.is_empty() {
        println!("text: {}", commits.join(" "));
    } else if !last_partial.is_empty() {
        println!("text (partial): {last_partial}");
    }
}

