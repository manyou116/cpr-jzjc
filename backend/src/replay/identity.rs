//! Read-only request classification. Borrow the large input array directly from
//! the wire buffer. Only small metadata values need decoding.
use super::Hash;
use gateway_plugin_sdk::{
    call::middleware::{MiddlewareRequestHead, MiddlewareTransport},
    client::MiddlewareRequest,
};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;

const MIB: usize = 1024 * 1024;
const MAX_BODY: usize = 32 * MIB;
static WORKERS: Semaphore = Semaphore::const_new(2);

pub(crate) struct Sample {
    pub key: Hash,
    pub body: Hash,
    pub protocol: &'static str,
    pub source: &'static str,
    pub monitor_reason: Option<&'static str>,
}
pub(crate) type Classification = Result<Sample, &'static str>;

#[derive(Deserialize, Default)]
struct Metadata {
    session_id: Option<String>,
    #[serde(rename = "turnMetadata")]
    camel: Option<String>,
    turn_metadata: Option<String>,
    #[serde(rename = "x-codex-turn-metadata")]
    codex: Option<String>,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    input: Option<&'a RawValue>,
    #[serde(borrow)]
    messages: Option<&'a RawValue>,
    model: Option<String>,
    session_id: Option<String>,
    previous_response_id: Option<String>,
    #[serde(borrow)]
    client_metadata: Option<&'a RawValue>,
    #[serde(borrow)]
    context: Option<&'a RawValue>,
    #[serde(rename = "turnMetadata", borrow)]
    camel: Option<&'a RawValue>,
    #[serde(borrow)]
    turn_metadata: Option<&'a RawValue>,
    #[serde(rename = "x-codex-turn-metadata", borrow)]
    codex: Option<&'a RawValue>,
}

fn text(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn header<'a>(h: &'a MiddlewareRequestHead, names: &[&str]) -> Option<&'a str> {
    h.headers.iter().find_map(|v| {
        if names.iter().any(|name| v.name.eq_ignore_ascii_case(name)) {
            text(std::str::from_utf8(&v.value).ok())
        } else {
            None
        }
    })
}

fn metadata(raw: &str) -> Option<Metadata> {
    if raw.len() > 65536 {
        return None;
    }
    serde_json::from_str(raw).ok()
}

fn turn_session(raw: &str) -> Option<String> {
    let id = metadata(raw)?.session_id?;
    text(Some(&id)).map(str::to_owned)
}

// Match the host's logical account session order. A thread, user or shared
// client key alone is never sufficient evidence of session identity.
fn session(h: &MiddlewareRequestHead, env: &Envelope<'_>) -> Option<(String, &'static str)> {
    let client = env
        .client_metadata
        .and_then(|v| metadata(v.get()))
        .unwrap_or_default();
    if let Some(id) = text(client.session_id.as_deref()) {
        return Some((id.to_owned(), "clientMetadata"));
    }
    let embedded = [env.camel, env.turn_metadata, env.codex]
        .into_iter()
        .flatten()
        .filter(|v| v.get().len() <= 65536)
        .find_map(|raw| {
            serde_json::from_str::<String>(raw.get())
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    let turn = [
        embedded.as_deref(),
        client.codex.as_deref(),
        client.camel.as_deref(),
        client.turn_metadata.as_deref(),
    ]
    .into_iter()
    .find_map(text);
    if let Some(id) = turn.and_then(turn_session) {
        return Some((id, "turnBody"));
    }
    if let Some(id) = header(h, &["x-codex-turn-metadata"]).and_then(turn_session) {
        return Some((id, "turnHeader"));
    }
    if let Some(id) = text(env.session_id.as_deref()) {
        return Some((id.to_owned(), "body"));
    }
    if let Some(id) = header(h, &["session-id", "session_id"]) {
        return Some((id.to_owned(), "header"));
    }
    Some((turn_session(env.context?.get())?, "context"))
}

fn identify(r: &MiddlewareRequest) -> Classification {
    let h = &r.head;
    let protocol = match h.protocol.as_str() {
        "openai" => "openai",
        "chat_completions" => "chat_completions",
        _ => return Err("protocol"),
    };
    if !matches!(
        h.transport,
        MiddlewareTransport::HttpJson
            | MiddlewareTransport::HttpSse
            | MiddlewareTransport::WebSocket
    ) {
        return Err("transport");
    }
    if h.body_omitted || r.body.is_empty() {
        return Err("noBody");
    }
    if r.body.len() > MAX_BODY {
        return Err("size");
    }
    if h.client_key_id.is_empty() || h.request_id.is_empty() || h.request_id.len() > 256 {
        return Err("identity");
    }
    let env: Envelope<'_> = serde_json::from_slice(&r.body).map_err(|_| "parse")?;
    let model = text(h.model.as_deref())
        .or_else(|| text(env.model.as_deref()))
        .ok_or("model")?;
    let input = if protocol == "openai" {
        env.input
    } else {
        env.messages
    }
    .map(RawValue::get)
    .filter(|s| !matches!(*s, "[]" | "null" | "\"\""))
    .ok_or("input")?;
    let (id, source) = session(h, &env).ok_or("session")?;
    if id.len() > 512 {
        return Err("session");
    }
    let mut digest = Sha256::new();
    for part in [
        h.client_key_id.as_str(),
        id.as_str(),
        model,
        protocol,
        &h.operation,
        &h.endpoint,
        env.previous_response_id.as_deref().unwrap_or_default(),
        input,
    ] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    Ok(Sample {
        key: digest.finalize().into(),
        body: Sha256::digest(&r.body).into(),
        protocol,
        source,
        monitor_reason: if protocol != "openai" {
            Some("chat")
        } else if h.transport == MiddlewareTransport::WebSocket {
            Some("websocket")
        } else if r.body.len() > 8 * MIB {
            Some("large")
        } else {
            None
        },
    })
}

// The plugin uses a single-thread async runtime. Move ownership, not a clone,
// into a bounded worker for large bodies. Busy workers never stall traffic.
pub(crate) async fn classify(r: MiddlewareRequest) -> (MiddlewareRequest, Classification) {
    if !(MIB..=MAX_BODY).contains(&r.body.len()) {
        let result = identify(&r);
        return (r, result);
    }
    let Ok(permit) = WORKERS.try_acquire() else {
        return (r, Err("busy"));
    };
    let shared = std::sync::Arc::new(r);
    let worker = shared.clone();
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        identify(&worker)
    })
    .await
    .unwrap_or(Err("worker"));
    (
        std::sync::Arc::into_inner(shared).expect("worker has returned"),
        result,
    )
}
