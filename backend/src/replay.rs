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
}
struct Pending {
    at: u64,
    key: Hash,
    body: Hash,
    prior: Option<Failure>,
    first: Option<String>,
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
    ) {
        self.events.push_front(Row {
            at,
            delay_ms: at.saturating_sub(prior.at),
            origin: prior.account,
            receiver,
            outcome,
            exact: prior.body == body,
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
        "matched":s.matched,"blocked":s.blocked,"events":s.events})
    }

    pub fn start(&self, r: &MiddlewareRequest, guard: bool) -> Option<MiddlewareResponse> {
        let identity = identify(r).map(|key| (key, Hash::from(Sha256::digest(&r.body))));
        let now = host::now();
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.prune(now);
        let Some((key, body)) = identity.filter(|_| s.pending.len() < LIMIT) else {
            s.skipped += 1;
            return None;
        };
        let id = &r.head.request_id;
        if s.pending.contains_key(id) {
            return None;
        }
        s.tracked += 1;
        let prior = s
            .recent
            .get(&key)
            .filter(|f| f.request != *id && f.at <= now && now - f.at < WINDOW)
            .cloned();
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
                s.log(now, prev.clone(), body, None, "blocked");
                return Some(wait_response(seconds));
            }
        }
        s.pending.insert(
            id.clone(),
            Pending {
                at: now,
                key,
                body,
                prior,
                first: None,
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
            s.log(p.at, prev, p.body, p.first, outcome);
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
                },
            );
        }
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
