//! Correlate distinct client requests only after a terminal upstream overload.
//! No prompt, session identifier or digest is written to plugin storage or logs.
use crate::host;
use gateway_plugin_sdk::{
    call::{
        middleware::{
            MiddlewareBodyFrame, MiddlewareBodyFraming, MiddlewareHeader, MiddlewareTransport,
        },
        observation::{RequestCompleted, RequestOutcome},
    },
    client::{MiddlewareBody, MiddlewareRequest, MiddlewareResponse},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

const WINDOW: u64 = 15 * 60_000;
const LIMIT: usize = 4096;
const HISTORY: usize = 100;
type Hash = [u8; 32];

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    input: Option<&'a RawValue>,
    model: Option<&'a str>,
    session_id: Option<&'a str>,
    previous_response_id: Option<&'a str>,
}

fn identify(r: &MiddlewareRequest) -> Option<Hash> {
    let h = &r.head;
    if h.body_omitted
        || h.protocol != "openai"
        || h.client_key_id.is_empty()
        || !matches!(
            h.transport,
            MiddlewareTransport::HttpJson
                | MiddlewareTransport::HttpSse
                | MiddlewareTransport::WebSocket
        )
        || r.body.len() > 8 * 1024 * 1024
        || h.request_id.is_empty()
        || h.request_id.len() > 256
    {
        return None;
    }
    let env: Envelope<'_> = serde_json::from_slice(&r.body).ok()?;
    let model = h.model.as_deref().or(env.model)?.trim();
    let input = env.input?.get();
    let session = h
        .headers
        .iter()
        .find(|v| {
            v.name.eq_ignore_ascii_case("session-id") || v.name.eq_ignore_ascii_case("session_id")
        })
        .and_then(|v| std::str::from_utf8(&v.value).ok())
        .or(env.session_id)?
        .trim();
    if model.is_empty()
        || session.is_empty()
        || session.len() > 512
        || matches!(input, "[]" | "null" | "\"\"")
    {
        return None;
    }
    let mut digest = Sha256::new();
    for item in [
        &h.client_key_id[..],
        session,
        model,
        &h.operation,
        &h.endpoint,
        env.previous_response_id.unwrap_or_default(),
        input,
    ] {
        digest.update((item.len() as u64).to_be_bytes());
        digest.update(item.as_bytes());
    }
    Some(digest.finalize().into())
}

#[derive(Clone)]
struct Failure {
    at: u64,
    account: String,
    until: u64,
    body: Hash,
    request: String,
    rewrite_count: usize,
}
struct Pending {
    at: u64,
    key: Hash,
    body: Hash,
    prior: Option<Failure>,
    first: Option<String>,
    rewrite_count: usize,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    at: u64,
    delay_ms: u64,
    origin: String,
    receiver: Option<String>,
    outcome: &'static str,
    exact: bool,
    rewrite_count: usize,
}
#[derive(Default)]
struct State {
    pending: HashMap<String, Pending>,
    recent: HashMap<Hash, Failure>,
    events: VecDeque<Row>,
    sweep: u64,
    tracked: u64,
    skipped: u64,
    failed: u64,
    matched: u64,
    blocked: u64,
    rewritten: u64,
}
impl State {
    fn prune(&mut self, now: u64) {
        if now < self.sweep {
            return;
        }
        self.sweep = now + 10_000;
        self.pending
            .retain(|_, p| now.saturating_sub(p.at) < WINDOW);
        self.recent.retain(|_, f| now.saturating_sub(f.at) < WINDOW);
    }
    fn log(
        &mut self,
        at: u64,
        prior: Failure,
        body: Hash,
        receiver: Option<String>,
        outcome: &'static str,
        rewrite_count: usize,
    ) {
        self.events.push_front(Row {
            at,
            delay_ms: at.saturating_sub(prior.at),
            origin: prior.account,
            receiver,
            outcome,
            exact: prior.body == body,
            rewrite_count,
        });
        self.events.truncate(HISTORY);
    }
}

#[derive(Default)]
pub struct Tracker(Mutex<State>);
impl Tracker {
    pub fn clear(&self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = State::default();
    }

    pub fn status(&self) -> Value {
        let s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        json!({"tracked":s.tracked,"skipped":s.skipped,"overloaded":s.failed,
        "matched":s.matched,"blocked":s.blocked,"rewritten":s.rewritten,"events":s.events})
    }

    pub fn start(
        &self,
        r: &mut MiddlewareRequest,
        guard: bool,
        rewrite: bool,
    ) -> Option<MiddlewareResponse> {
        let identity = identify(r).map(|key| (key, Hash::from(Sha256::digest(&r.body))));
        let now = host::now();
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.prune(now);
        let Some((key, body)) = identity.filter(|_| s.pending.len() < LIMIT) else {
            s.skipped += 1;
            return None;
        };
        let id = r.head.request_id.clone();
        if s.pending.contains_key(&id) {
            return None;
        }
        s.tracked += 1;
        let prior = s
            .recent
            .get(&key)
            .filter(|f| f.request != id && f.at <= now && now - f.at < WINDOW)
            .cloned();
        let mut rewrite_count = 0;
        if let Some(prev) = &prior {
            s.matched += 1;
            // Never synthesize a cooldown or block a merely similar input.
            if guard
                && prev.body == body
                && now < prev.until
                && matches!(
                    r.head.transport,
                    MiddlewareTransport::HttpJson | MiddlewareTransport::HttpSse
                )
            {
                let seconds = (prev.until - now).div_ceil(1000);
                s.blocked += 1;
                s.log(now, prev.clone(), body, None, "blocked", 0);
                return Some(wait_response(seconds));
            }
            if rewrite
                && prev.body == body
                && let Some(replacement) = append_replay_space(&r.body, prev.rewrite_count + 1)
            {
                rewrite_count = prev.rewrite_count + 1;
                r.replace_body(replacement);
                s.rewritten += 1;
            }
        }
        s.pending.insert(
            id,
            Pending {
                at: now,
                key,
                body,
                prior,
                first: None,
                rewrite_count,
            },
        );
        None
    }

    pub fn attempt(&self, id: &str, account: Option<&str>) {
        if let Some(a) = account.filter(|v| !v.is_empty() && v.len() <= 256)
            && let Some(p) = self
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pending
                .get_mut(id)
            && p.first.is_none()
        {
            p.first = Some(a.into());
        }
    }

    pub fn finish(&self, e: &RequestCompleted) {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let Some(p) = s.pending.remove(&e.request_id) else {
            return;
        };
        if e.provider.as_deref() != Some("openai") {
            return;
        }
        let at = e.completed_at_ms.min(host::now());
        let failure = e.usage.failure.as_ref();
        let success = e.terminal.outcome == RequestOutcome::Succeeded;
        let overloaded = !success
            && [
                e.terminal.error_code.as_deref(),
                failure.and_then(|f| f.error_code.as_deref()),
            ]
            .contains(&Some("server_is_overloaded"));
        if let Some(prev) = p.prior {
            let outcome = if success {
                "success"
            } else if overloaded {
                "overloaded"
            } else {
                "other"
            };
            s.log(p.at, prev, p.body, p.first, outcome, p.rewrite_count);
        }
        // A delayed completion must not clear or overwrite a later failure.
        if s.recent.get(&p.key).is_some_and(|f| f.at > at) {
            return;
        }
        if success {
            if s.recent.get(&p.key).is_some_and(|f| f.at <= p.at) {
                s.recent.remove(&p.key);
            }
        } else if overloaded
            && let Some(account) = e
                .account_id
                .as_ref()
                .filter(|a| !a.is_empty() && a.len() <= 256)
        {
            s.failed += 1;
            if s.recent.len() >= LIMIT && !s.recent.contains_key(&p.key) {
                return;
            }
            let wait = failure
                .and_then(|f| f.retry_after_ms)
                .unwrap_or(0)
                .min(WINDOW);
            s.recent.insert(
                p.key,
                Failure {
                    at,
                    until: at.saturating_add(wait),
                    account: account.clone(),
                    body: p.body,
                    request: e.request_id.clone(),
                    rewrite_count: p.rewrite_count,
                },
            );
        }
    }
}

/// Append one additional ASCII space for every replay generation. The client
/// commonly resends the original body, so generation N receives N spaces and
/// cannot repeat generation N-1 on the upstream wire.
fn append_replay_space(body: &[u8], count: usize) -> Option<Vec<u8>> {
    let mut root: Value = serde_json::from_slice(body).ok()?;
    let input = root.get_mut("input")?;
    let text = match input {
        Value::String(text) => text,
        Value::Array(items) => items.iter_mut().rev().find_map(last_user_text)?,
        _ => return None,
    };
    if text.is_empty() || count == 0 || count > 64 {
        return None;
    }
    text.extend(std::iter::repeat_n(' ', count));
    serde_json::to_vec(&root).ok()
}

fn last_user_text(item: &mut Value) -> Option<&mut String> {
    let object = item.as_object_mut()?;
    if object.get("role")?.as_str()? != "user" {
        return None;
    }
    match object.get_mut("content")? {
        Value::String(text) => Some(text),
        Value::Array(parts) => parts.iter_mut().rev().find_map(|part| {
            let part = part.as_object_mut()?;
            if part.get("type")?.as_str()? != "input_text" {
                return None;
            }
            match part.get_mut("text")? {
                Value::String(text) => Some(text),
                _ => None,
            }
        }),
        _ => None,
    }
}

fn wait_response(seconds: u64) -> MiddlewareResponse {
    let payload = json!({"error":{"type":"rate_limit_error","code":"replay_retry_pending",
        "message":"Previous request overloaded. Wait for Retry-After before resubmitting."}});
    MiddlewareResponse::direct(
        "openai",
        429,
        vec![
            MiddlewareHeader {
                name: "retry-after".into(),
                value: seconds.to_string().into_bytes(),
            },
            MiddlewareHeader {
                name: "content-type".into(),
                value: b"application/json".to_vec(),
            },
        ],
        MiddlewareBody::from_frames(
            MiddlewareBodyFraming::JsonDocument,
            vec![MiddlewareBodyFrame::new(
                payload.to_string().into_bytes(),
                true,
            )],
        ),
    )
}
