//! Correlate distinct client requests only after a terminal upstream overload.
//! No prompt, session identifier or digest is written to plugin storage or logs.
mod identity;
use crate::{
    domain::TriggerCode,
    host::{self, RequestLog},
};
use gateway_plugin_sdk::{
    call::{
        middleware::{
            MiddlewareBodyFrame, MiddlewareBodyFraming, MiddlewareHeader, MiddlewareTransport,
        },
        observation::{RequestCompleted, RequestOutcome},
    },
    client::{MiddlewareBody, MiddlewareRequest, MiddlewareResponse},
};
use identity::Classification;
pub(crate) use identity::classify;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Mutex,
};

const WINDOW: u64 = 15 * 60_000;
const LIMIT: usize = 4096;
const HISTORY: usize = 100;
type Hash = [u8; 32];

fn overload_code(log: &RequestLog) -> bool {
    log.codes
        .iter()
        .any(|c| matches!(c,TriggerCode::Upstream(code) if code=="server_is_overloaded"))
}

struct Terminal {
    at: u64,
    account: Option<String>,
    pending: Option<Pending>,
    wait: u64,
    attempts: u32,
    resolved: bool,
    followup: Option<Row>,
}

#[derive(Clone)]
struct Failure {
    observe_only: bool,
    at: u64,
    account: String,
    until: u64,
    body: Hash,
    request: String,
    rewrite_count: usize,
}
struct Pending {
    observe_only: bool,
    protocol: &'static str,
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
    #[serde(skip)]
    request: String,
    protocol: &'static str,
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
    // Only provider errors on the last attempt can refine a generic terminal.
    errors: HashMap<String, (u32, u64)>,
    unresolved: HashMap<String, Terminal>,
    counted: HashMap<String, u64>,
    reasons: BTreeMap<&'static str, u64>,
    sources: BTreeMap<&'static str, u64>,
    protocols: BTreeMap<&'static str, u64>,
    unlinked: u64,
    recovered: u64,
    discarded: u64,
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
        self.errors
            .retain(|_, (_, at)| now.saturating_sub(*at) < WINDOW);
        self.unresolved
            .retain(|_, t| now.saturating_sub(t.at) < WINDOW);
        self.counted
            .retain(|_, at| now.saturating_sub(*at) < WINDOW);
        self.pending
            .retain(|_, p| now.saturating_sub(p.at) < WINDOW);
        self.recent.retain(|_, f| now.saturating_sub(f.at) < WINDOW);
    }
    fn log(&mut self, request: &str, p: &Pending, prior: &Failure, outcome: &'static str) {
        self.events.push_front(Row {
            request: request.to_owned(),
            protocol: p.protocol,
            at: p.at,
            delay_ms: p.at.saturating_sub(prior.at),
            origin: prior.account.clone(),
            receiver: p.first.clone(),
            outcome,
            exact: prior.body == p.body,
            rewrite_count: p.rewrite_count,
        });
        self.events.truncate(HISTORY);
    }
    fn terminal_overload(&mut self, id: String, t: Terminal, observe_only: bool) {
        if self.counted.contains_key(&id) {
            return;
        }
        if self.counted.len() >= LIMIT
            && let Some(oldest) = self
                .counted
                .iter()
                .min_by_key(|(_, at)| **at)
                .map(|(key, _)| key.clone())
        {
            self.counted.remove(&oldest);
        }
        self.counted.insert(id.clone(), t.at);
        self.failed += 1;
        if let Some(row) = self.events.iter_mut().find(|r| r.request == id) {
            row.outcome = "overloaded";
        }
        let (Some(p), Some(account)) = (t.pending, t.account) else {
            self.unlinked += 1;
            return;
        };
        if let Some(mut row) = t.followup {
            row.origin.clone_from(&account);
            if self.counted.contains_key(&row.request) {
                row.outcome = "overloaded";
            }
            self.matched += 1;
            self.events.push_front(row);
            self.events.truncate(HISTORY);
        }
        if t.resolved {
            return;
        }
        if self.recent.get(&p.key).is_some_and(|f| f.at > t.at) {
            return;
        }
        if self.recent.len() >= LIMIT && !self.recent.contains_key(&p.key) {
            self.discarded += 1;
            return;
        }
        let previous = Failure {
            at: t.at,
            account,
            until: t.at.saturating_add(t.wait.min(WINDOW)),
            body: p.body,
            request: id,
            rewrite_count: p.rewrite_count,
            observe_only: observe_only || p.observe_only,
        };
        // Backfill telemetry only. Never change a request already in flight.
        for candidate in self
            .pending
            .values_mut()
            .filter(|v| v.key == p.key && v.prior.is_none() && v.at >= t.at && v.at - t.at < WINDOW)
        {
            candidate.prior = Some(previous.clone());
            self.matched += 1;
        }
        self.recent.insert(p.key, previous);
    }
}

#[derive(Default)]
pub struct Tracker(Mutex<State>);
impl Tracker {
    pub fn clear(&self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = State::default();
    }

    pub fn needs_reconciliation(&self) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.prune(host::now());
        !state.unresolved.is_empty()
    }

    pub fn status(&self) -> Value {
        let s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        json!({"tracked":s.tracked,"skipped":s.skipped,"overloaded":s.failed,
            "unlinked":s.unlinked,"recovered":s.recovered,"discarded":s.discarded,
            "skipReasons":s.reasons,"sessionSources":s.sources,"protocols":s.protocols,
            "matched":s.matched,"blocked":s.blocked,"rewritten":s.rewritten,"events":s.events})
    }

    pub fn start(
        &self,
        r: &mut MiddlewareRequest,
        classification: Classification,
        guard: bool,
        rewrite: bool,
        now: u64,
    ) -> Option<MiddlewareResponse> {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.prune(now);
        let id = r.head.request_id.clone();
        if s.pending.contains_key(&id) {
            return None;
        }
        let sample = match classification {
            Ok(v) if s.pending.len() < LIMIT => v,
            other => {
                let reason = other.err().unwrap_or("capacity");
                s.skipped += 1;
                *s.reasons.entry(reason).or_default() += 1;
                return None;
            }
        };
        s.tracked += 1;
        *s.sources.entry(sample.source).or_default() += 1;
        *s.protocols.entry(sample.protocol).or_default() += 1;
        let prior = s
            .recent
            .get(&sample.key)
            .filter(|f| f.request != id && f.at <= now && now - f.at < WINDOW)
            .cloned();
        let mut p = Pending {
            protocol: sample.protocol,
            observe_only: sample.observe_only,
            at: now,
            key: sample.key,
            body: sample.body,
            prior,
            first: None,
            rewrite_count: 0,
        };
        if let Some(prev) = &p.prior {
            s.matched += 1;
            if !p.observe_only && !prev.observe_only && prev.body == p.body {
                if guard
                    && now < prev.until
                    && matches!(
                        r.head.transport,
                        MiddlewareTransport::HttpJson | MiddlewareTransport::HttpSse
                    )
                {
                    let seconds = (prev.until - now).div_ceil(1000);
                    s.blocked += 1;
                    s.log(&id, &p, prev, "blocked");
                    return Some(wait_response(seconds));
                }
                if rewrite
                    && let Some(replacement) = append_replay_space(&r.body, prev.rewrite_count + 1)
                {
                    p.rewrite_count = prev.rewrite_count + 1;
                    r.replace_body(replacement);
                    s.rewritten += 1;
                }
            }
        }
        s.pending.insert(id, p);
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

    pub fn note_error(&self, log: &RequestLog, attempt: u32) {
        if attempt == 0 || !overload_code(log) {
            return;
        }
        let Some(id) = log.request_id.as_ref() else {
            return;
        };
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if s.counted.contains_key(id) {
            return;
        }
        if s.unresolved.get(id).is_some_and(|t| t.attempts == attempt)
            && let Some(t) = s.unresolved.remove(id)
        {
            s.terminal_overload(id.clone(), t, true);
            return;
        }
        if s.errors.len() < LIMIT || s.errors.contains_key(id) {
            let entry = s.errors.entry(id.clone()).or_insert((attempt, host::now()));
            entry.0 = entry.0.max(attempt);
        }
    }

    pub fn finish(&self, e: &RequestCompleted) {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let now = host::now();
        s.prune(now);
        let id = &e.request_id;
        let pending = s.pending.remove(id);
        let last = s
            .errors
            .remove(id)
            .is_some_and(|(n, _)| n == e.terminal.attempt_count);
        if e.provider.as_deref() != Some("openai")
            || s.counted.contains_key(id)
            || s.unresolved.contains_key(id)
        {
            return;
        }
        let at = e.completed_at_ms.min(now);
        let failure = e.usage.failure.as_ref();
        let success = e.terminal.outcome == RequestOutcome::Succeeded;
        let direct = [
            e.terminal.error_code.as_deref(),
            failure.and_then(|f| f.error_code.as_deref()),
        ]
        .contains(&Some("server_is_overloaded"));
        let overloaded = !success && (direct || last);
        if let Some(p) = &pending {
            if let Some(prev) = &p.prior {
                let outcome = if success {
                    "success"
                } else if overloaded {
                    "overloaded"
                } else {
                    "other"
                };
                s.log(id, p, prev, outcome);
            }
            if success && s.recent.get(&p.key).is_some_and(|f| f.at <= p.at) {
                s.recent.remove(&p.key);
            }
            // A retry can complete before the next error-log poll. Record
            // only its metadata and only for the latest matching terminal.
            let mut latest = None;
            for old in s.unresolved.values_mut().filter(|v| {
                !v.resolved
                    && v.at <= p.at
                    && p.at - v.at < WINDOW
                    && v.pending.as_ref().is_some_and(|u| u.key == p.key)
            }) {
                old.resolved = success;
                if latest
                    .as_ref()
                    .is_none_or(|t: &&mut Terminal| t.at < old.at)
                {
                    latest = Some(old)
                }
            }
            if p.prior.is_none()
                && let Some(old) = latest
                && old.followup.is_none()
            {
                old.followup = Some(Row {
                    request: id.clone(),
                    protocol: p.protocol,
                    at: p.at,
                    delay_ms: p.at - old.at,
                    origin: String::new(),
                    receiver: p.first.clone(),
                    rewrite_count: 0,
                    exact: old.pending.as_ref().is_some_and(|u| u.body == p.body),
                    outcome: if success {
                        "success"
                    } else if overloaded {
                        "overloaded"
                    } else {
                        "other"
                    },
                });
            }
        }
        if success {
            return;
        }
        let t = Terminal {
            at,
            attempts: e.terminal.attempt_count,
            followup: None,
            resolved: false,
            account: e
                .account_id
                .clone()
                .filter(|id| !id.is_empty() && id.len() <= 256),
            pending,
            wait: failure.and_then(|f| f.retry_after_ms).unwrap_or_default(),
        };
        if overloaded {
            s.terminal_overload(id.clone(), t, !direct);
        } else if e.terminal.attempt_count > 0 && s.unresolved.len() < LIMIT {
            s.unresolved.insert(id.clone(), t);
        }
    }

    // The host sometimes supplies only a gateway error kind on completion.
    // Accept only final model_request records joined to a known failed request.
    pub fn reconcile(&self, records: &[RequestLog]) {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let now = host::now();
        s.prune(now);
        for log in records {
            if !log.key.starts_with("model_request:") || !overload_code(log) {
                continue;
            }
            let Some(id) = &log.request_id else { continue };
            let Some(mut t) = s.unresolved.remove(id) else {
                continue;
            };
            if now.saturating_sub(t.at) >= WINDOW {
                continue;
            }
            t.account = t.account.or_else(|| log.account_id.clone());
            s.recovered += 1;
            s.terminal_overload(id.clone(), t, true);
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
