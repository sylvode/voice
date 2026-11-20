//! Scripted acceptance client for the realtime voice path.
//!
//! Creates a session through the REST API, connects to
//! `/api/v1/sessions/{id}/stream`, sends the PCM16 samples of a WAV file as
//! binary frames followed by `{"type":"audio_end"}`, then prints every text
//! message received and the byte count of every binary frame, until `tts_end`,
//! `no_speech` or `error` arrives (or the timeout expires).
//!
//! Usage:
//!   cargo run -p prx-voice-adapter --example ws_voice_client -- \
//!       <file.wav> [--base-url http://127.0.0.1:3000] [--timeout-secs 120]
//!
//! The WAV file must be PCM16, mono, 16 kHz (the server assumes 16 kHz).

use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;

const CHUNK_BYTES: usize = 6400; // 200 ms of 16 kHz PCM16

/// Extract the raw PCM16 mono 16 kHz payload of a WAV file.
fn parse_wav(bytes: &[u8]) -> Result<Vec<u8>, String> {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err("not a RIFF/WAVE file".into());
    }
    let mut pos = 12;
    let mut fmt_ok = false;
    while pos + 8 <= bytes.len() {
        let id = &bytes[pos..pos + 4];
        let size = u32::from_le_bytes([bytes[pos + 4], bytes[pos + 5], bytes[pos + 6], bytes[pos + 7]]) as usize;
        let body = pos + 8;
        let end = body.saturating_add(size).min(bytes.len());
        if id == b"fmt " {
            if end - body < 16 {
                return Err("fmt chunk too short".into());
            }
            let b = &bytes[body..end];
            let format = u16::from_le_bytes([b[0], b[1]]);
            let channels = u16::from_le_bytes([b[2], b[3]]);
            let rate = u32::from_le_bytes([b[4], b[5], b[6], b[7]]);
            let bits = u16::from_le_bytes([b[14], b[15]]);
            // 1 = PCM, 0xFFFE = extensible (accepted when 16-bit)
            if (format != 1 && format != 0xFFFE) || bits != 16 || channels != 1 || rate != 16000 {
                return Err(format!(
                    "unsupported WAV: format={format} channels={channels} rate={rate} bits={bits}; need PCM16 mono 16000 Hz"
                ));
            }
            fmt_ok = true;
        } else if id == b"data" {
            if !fmt_ok {
                return Err("data chunk before fmt chunk".into());
            }
            return Ok(bytes[body..end].to_vec());
        }
        pos = body.saturating_add(size).saturating_add(size % 2);
    }
    Err("no data chunk found".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut wav_path: Option<String> = None;
    let mut base_url = "http://127.0.0.1:3000".to_string();
    let mut timeout_secs: u64 = 120;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--base-url" => base_url = args.next().ok_or("--base-url needs a value")?,
            "--timeout-secs" => timeout_secs = args.next().ok_or("--timeout-secs needs a value")?.parse()?,
            _ if wav_path.is_none() => wav_path = Some(a),
            _ => return Err(format!("unexpected argument: {a}").into()),
        }
    }
    let wav_path = wav_path.ok_or("usage: ws_voice_client <file.wav> [--base-url URL] [--timeout-secs N]")?;
    let base_url = base_url.trim_end_matches('/').to_string();

    let pcm = parse_wav(&std::fs::read(&wav_path)?)?;
    println!("wav: {} bytes of PCM16 ({:.2} s)", pcm.len(), pcm.len() as f64 / 32000.0);

    // 1. Create a session.
    let resp = reqwest::Client::new()
        .post(format!("{base_url}/api/v1/sessions"))
        .json(&serde_json::json!({"language": "zh-CN"}))
        .send()
        .await?;
    let status = resp.status();
    let body: serde_json::Value = resp.json().await?;
    if !status.is_success() {
        return Err(format!("create session failed: {status} {body}").into());
    }
    let session_id = body["data"]["session_id"]
        .as_str()
        .ok_or("no data.session_id in create-session response")?
        .to_string();
    println!("session: {session_id}");

    // 2. Connect to the stream WebSocket.
    let ws_url = format!(
        "{}/api/v1/sessions/{session_id}/stream",
        base_url.replacen("http", "ws", 1)
    );
    let (ws, _) = tokio_tungstenite::connect_async(&ws_url).await?;
    let (mut tx, mut rx) = ws.split();
    println!("connected: {ws_url}");

    // 3. Send audio, then the end-of-audio message.
    tx.send(Message::Text(r#"{"type":"audio_start"}"#.into())).await?;
    for chunk in pcm.chunks(CHUNK_BYTES) {
        tx.send(Message::Binary(chunk.to_vec().into())).await?;
    }
    tx.send(Message::Text(r#"{"type":"audio_end"}"#.into())).await?;
    println!("sent: audio_end");

    // 4. Print everything received until the turn ends.
    let mut binary_frames = 0usize;
    let mut binary_bytes = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut outcome = "timeout";
    loop {
        let next = tokio::time::timeout_at(deadline, rx.next()).await;
        let msg = match next {
            Err(_) => break,
            Ok(None) => {
                outcome = "closed";
                break;
            }
            Ok(Some(Err(e))) => return Err(e.into()),
            Ok(Some(Ok(m))) => m,
        };
        match msg {
            Message::Text(t) => {
                println!("text: {t}");
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&t) {
                    match v["type"].as_str() {
                        Some("tts_end") => {
                            outcome = "tts_end";
                            break;
                        }
                        Some("no_speech") => {
                            outcome = "no_speech";
                            break;
                        }
                        Some("error") => {
                            outcome = "error";
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Message::Binary(b) => {
                binary_frames += 1;
                binary_bytes += b.len();
                println!("binary: {} bytes", b.len());
            }
            Message::Close(_) => {
                outcome = "closed";
                break;
            }
            _ => {}
        }
    }
    println!("summary: outcome={outcome} binary_frames={binary_frames} binary_bytes={binary_bytes}");

    let _ = tx.send(Message::Text(r#"{"type":"close"}"#.into())).await;
    if outcome == "tts_end" && binary_bytes > 0 {
        Ok(())
    } else {
        Err(format!("turn did not complete with audio (outcome={outcome}, binary_bytes={binary_bytes})").into())
    }
}

#[cfg(test)]
mod tests {
    use super::parse_wav;

    fn wav(channels: u16, rate: u32, data: &[u8], extra_chunk: bool) -> Vec<u8> {
        let mut v = b"RIFF".to_vec();
        v.extend_from_slice(&0u32.to_le_bytes());
        v.extend_from_slice(b"WAVE");
        if extra_chunk {
            v.extend_from_slice(b"LIST");
            v.extend_from_slice(&3u32.to_le_bytes());
            v.extend_from_slice(&[1, 2, 3, 0]); // odd size + pad byte
        }
        v.extend_from_slice(b"fmt ");
        v.extend_from_slice(&16u32.to_le_bytes());
        v.extend_from_slice(&1u16.to_le_bytes());
        v.extend_from_slice(&channels.to_le_bytes());
        v.extend_from_slice(&rate.to_le_bytes());
        v.extend_from_slice(&(rate * 2 * channels as u32).to_le_bytes());
        v.extend_from_slice(&(2 * channels).to_le_bytes());
        v.extend_from_slice(&16u16.to_le_bytes());
        v.extend_from_slice(b"data");
        v.extend_from_slice(&(data.len() as u32).to_le_bytes());
        v.extend_from_slice(data);
        v
    }

    #[test]
    fn parses_pcm16_mono_16k() {
        assert_eq!(parse_wav(&wav(1, 16000, &[1, 2, 3, 4], false)).unwrap(), vec![1, 2, 3, 4]);
    }

    #[test]
    fn skips_unknown_chunks() {
        assert_eq!(parse_wav(&wav(1, 16000, &[9, 9], true)).unwrap(), vec![9, 9]);
    }

    #[test]
    fn rejects_wrong_format() {
        assert!(parse_wav(&wav(2, 16000, &[0; 4], false)).is_err());
        assert!(parse_wav(&wav(1, 44100, &[0; 4], false)).is_err());
        assert!(parse_wav(b"not a wav file").is_err());
    }
}
