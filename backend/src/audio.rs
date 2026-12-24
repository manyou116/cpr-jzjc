//! Manual A1 probe. Audio bytes and upstream error bodies never enter job storage.
use crate::domain::{Attempt, Job, ProbeOutcome, Round};
use base64::{Engine, engine::general_purpose::STANDARD};
use gateway_plugin_sdk::{PluginFault, SendState};
use serde_json::{Value, json};
use std::sync::LazyLock;

pub const ID: &str = "audio-A1";
pub const MODEL: &str = "gpt-6.3-astra";
pub const UNSUPPORTED: &str = "audio_unsupported";

static WAV_URL: LazyLock<String> = LazyLock::new(|| {
    // 0.5 s of 440 Hz, 16 kHz mono PCM16, little endian.
    let mut wav = b"RIFF\0\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80\x3e\0\0\x00\x7d\0\0\x02\0\x10\0data\0\0\0\0".to_vec();
    wav[4..8].copy_from_slice(&16036u32.to_le_bytes());
    wav[40..44].copy_from_slice(&16000u32.to_le_bytes());
    for i in 0..8000 {
        let phase = f64::from(i) * std::f64::consts::TAU * 440.0 / 16000.0;
        wav.extend_from_slice(&((2200.0 * phase.sin()) as i16).to_le_bytes());
    }
    format!("data:audio/wav;base64,{}", STANDARD.encode(wav))
});

pub fn body() -> Value {
    json!({"model":MODEL, "instructions":"Follow the user instructions exactly.",
        "input":[{"role":"user","type":"message","content":[
            {"type":"input_text","text":"Reply only with OK."},
            {"type":"input_audio","audio_url":WAV_URL.as_str()}
        ]}], "stream":true, "store":false, "reasoning":{"effort":"low"}})
}

pub fn matches_error(error: &Value) -> bool {
    error["code"] == "invalid_value"
        && error["param"] == "input"
        && error["message"] == "Audio input is not supported by this model."
}

pub fn unsupported(fault: &PluginFault) -> bool {
    if fault.send_state != SendState::Sent || fault.http_status != Some(400) {
        return false;
    }
    let Some(details) = &fault.details else {
        return false;
    };
    let provider = &details["provider"];
    let raw = &provider["raw_upstream_error"];
    let body = &provider["response"]["body"];
    [raw, body, &provider["error"], &details["error"]]
        .into_iter()
        .any(|v| {
            let parsed: Option<Value> = match v {
                Value::String(s) if s.len() <= 65536 => serde_json::from_str(s).ok(),
                Value::Array(bytes) if bytes.len() <= 65536 => bytes
                    .iter()
                    .map(|n| u8::try_from(n.as_u64()?).ok())
                    .collect::<Option<Vec<_>>>()
                    .and_then(|b| serde_json::from_slice(&b).ok()),
                _ => None,
            };
            let doc = parsed.as_ref().unwrap_or(v);
            matches_error(doc.get("error").unwrap_or(doc))
        })
}

// Only a definitive global verdict enters the standard post-detection actions.
pub fn record(job: &mut Job, outcome: ProbeOutcome) -> Option<&'static str> {
    let (status, verdict, message) = match outcome.diagnostics.kind.as_str() {
        UNSUPPORTED => (
            "completed",
            "degraded",
            "上游明确拒绝音频输入（400 · invalid_value · input）",
        ),
        "completed" if outcome.error.is_none() && !outcome.diagnostics.partial => {
            ("completed", "audio_accepted", "音频已接受")
        }
        _ => (
            "failed",
            "inconclusive",
            "音频快检无法判断，未获得完整的能力判定依据",
        ),
    };
    job.attempts.push(Attempt {
        request_id: outcome.request_id,
        at: outcome.at,
        error: (status == "failed").then(|| message.into()),
        diagnostics: Some(outcome.diagnostics),
    });
    if status == "completed" && job.config.probe_mode == crate::domain::ProbeMode::AudioFingerprint
    {
        if verdict == "degraded" {
            return Some(verdict);
        }
        job.pending_outcome = None;
        job.challenges.clear();
        job.round_attempts = 0;
        job.next_at = 0;
        job.message = "音频预检通过，开始指纹检测".into();
        return None;
    }
    if status == "completed" && job.global_audio {
        return Some(if verdict == "audio_accepted" {
            "no_match"
        } else {
            verdict
        });
    }
    if status == "completed" {
        job.rounds.push(Round {
            number: 1,
            verdict: verdict.into(),
            answer: None,
            score: None,
            finished_at: outcome.at,
        });
    }
    job.finish(status, verdict, message, outcome.at);
    None
}
