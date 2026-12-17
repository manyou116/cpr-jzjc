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
use sha2::{Digest, Sha256};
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum OverloadSource {
    Direct,
    FinalAttempt,
    Log,
}

struct Terminal {
    failed: bool,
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
    source: OverloadSource,
    explicit_session: bool,
    monitor_reason: Option<&'static str>,
    at: u64,
    account: String,
    until: u64,
    body: Hash,
    request: String,
    rewrite_count: usize,
}
struct Pending {
    explicit_session: bool,
    monitor_reason: Option<&'static str>,
    protocol: &'static str,
    at: u64,
    key: Hash,
    body: Hash,
    prior: Option<Failure>,
    first: Option<String>,
    rewrite_count: usize,
    decision: &'static str,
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
    decision: &'static str,
}
// CPR retries reuse the request ID and the request-stage body. Never store prompt bytes.
struct AttemptChain {
    at: u64,
    index: u32,
    body: Hash,
    base: usize,
    added: usize,
}
#[derive(Default)]
struct State {
    attempts: HashMap<String, AttemptChain>,
    attempt_matches: u64,
    attempt_rewrites: u64,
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
        self.attempts
            .retain(|_, a| now.saturating_sub(a.at) < WINDOW);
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
            decision: p.decision,
        });
        self.events.truncate(HISTORY);
    }
    fn terminal_overload(&mut self, id: String, t: Terminal, source: OverloadSource) {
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
        // A matched final attempt can authorize future rewrites, not a new 429.
        let previous = Failure {
            source,
            at: t.at,
            account,
            until: t.at.saturating_add(t.wait.min(WINDOW)),
            body: p.body,
            request: id,
            rewrite_count: p.rewrite_count,
            explicit_session: p.explicit_session,
            monitor_reason: match source {
                OverloadSource::Log => Some("log"),
                OverloadSource::FinalAttempt if !t.failed => Some("attempt"),
                _ => p.monitor_reason,
            },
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
            "attemptMatches":s.attempt_matches,"attemptRewrites":s.attempt_rewrites,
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
            explicit_session: matches!(sample.source, "body" | "header"),
            monitor_reason: sample.monitor_reason,
            at: now,
            key: sample.key,
            body: sample.body,
            prior,
            first: None,
            rewrite_count: 0,
            decision: "lateMatch",
        };
        if let Some(prev) = &p.prior {
            s.matched += 1;
            if let Some(reason) = p.monitor_reason.or(prev.monitor_reason) {
                p.decision = reason;
            } else if prev.body != p.body {
                p.decision = "bodyChanged";
            } else {
                // Keep the existing 429 scope independent from text rewriting.
                if guard
                    && prev.source == OverloadSource::Direct
                    && p.explicit_session
                    && prev.explicit_session
                    && now < prev.until
                    && matches!(
                        r.head.transport,
                        MiddlewareTransport::HttpJson | MiddlewareTransport::HttpSse
                    )
                {
                    let seconds = (prev.until - now).div_ceil(1000);
                    p.decision = "blocked";
                    s.blocked += 1;
                    s.log(&id, &p, prev, "blocked");
                    return Some(wait_response(seconds));
                }
                let count = (prev.rewrite_count + 1).min(64);
                if !rewrite {
                    p.decision = "disabled";
                } else if let Some(replacement) = append_replay_space(&r.body, count) {
                    p.rewrite_count = count;
                    p.decision = if prev.source == OverloadSource::FinalAttempt {
                        "rewrittenFromAttempt"
                    } else {
                        "rewritten"
                    };
                    r.replace_body(replacement);
                    s.rewritten += 1;
                } else {
                    p.decision = "notEditable";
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

    pub fn rewrite_attempt(&self, r: &mut MiddlewareRequest) {
        let h = &r.head;
        let Some(index) = h.attempt_index.filter(|n| *n > 0) else {
            return;
        };
        if h.request_id.is_empty()
            || h.request_id.len() > 256
            || h.body_omitted
            || h.protocol != "openai"
            || h.operation != "generate"
            || !matches!(
                h.transport,
                MiddlewareTransport::HttpJson | MiddlewareTransport::HttpSse
            )
            || r.body.is_empty()
            || r.body.len() > 8 * 1024 * 1024
        {
            return;
        }
        let id = &h.request_id;
        let body = Hash::from(Sha256::digest(&r.body));
        let now = host::now();
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.prune(now);
        if index == 1 {
            if s.attempts.len() < LIMIT {
                let base = s.pending.get(id).map_or(0, |p| p.rewrite_count);
                s.attempts.insert(
                    id.clone(),
                    AttemptChain {
                        at: now,
                        index,
                        body,
                        base,
                        added: 0,
                    },
                );
            }
            return;
        }
        let overloaded = s.errors.get(id).is_some_and(|&(n, _)| n == index - 1);
        let Some(chain) = s.attempts.get_mut(id) else {
            return;
        };
        if index <= chain.index || now.saturating_sub(chain.at) >= WINDOW {
            return;
        }
        let adjacent = chain.index == index - 1;
        chain.index = index;
        if !adjacent || !overloaded || chain.body != body || chain.base >= 64 {
            return;
        }
        let count = (chain.added + 1).min(64 - chain.base);
        s.attempt_matches += 1;
        drop(s);
        let Some(replacement) = append_replay_space(&r.body, count) else {
            return;
        };
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(chain) = s.attempts.get_mut(id)
            && chain.index == index
            && chain.body == body
        {
            chain.added = count;
            r.replace_body(replacement);
            s.attempt_rewrites += 1;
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
            s.terminal_overload(id.clone(), t, OverloadSource::FinalAttempt);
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
        s.attempts.remove(id);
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
                    decision: "lateMatch",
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
            failed: e.terminal.outcome == RequestOutcome::Failed,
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
            let source = if direct {
                OverloadSource::Direct
            } else {
                OverloadSource::FinalAttempt
            };
            s.terminal_overload(id.clone(), t, source);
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
            s.terminal_overload(id.clone(), t, OverloadSource::Log);
        }
    }
}

/// Locate a borrowed JSON string. Preserve every wire byte except the insertion,
/// including escapes, numeric precision, opaque tool arguments and key order.
fn append_replay_space(body: &[u8], count: usize) -> Option<Vec<u8>> {
    use serde::Deserialize;
    use serde_json::value::RawValue;
    #[derive(Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        input: &'a RawValue,
    }
    #[derive(Deserialize)]
    struct Item<'a> {
        role: Option<String>,
        #[serde(rename = "type")]
        kind: Option<String>,
        #[serde(borrow)]
        content: Option<&'a RawValue>,
        #[serde(borrow)]
        text: Option<&'a RawValue>,
    }
    if !(1..=64).contains(&count) {
        return None;
    }
    let input = serde_json::from_slice::<Request<'_>>(body)
        .ok()?
        .input
        .get();
    let mut text = input;
    if input.starts_with('[') {
        let items: Vec<Item<'_>> = serde_json::from_str(input).ok()?;
        let user = items
            .into_iter()
            .rev()
            .find(|v| v.role.as_deref() == Some("user"))?;
        if !matches!(user.kind.as_deref(), None | Some("message")) {
            return None;
        }
        text = user.content?.get();
        if text.starts_with('[') {
            let parts: Vec<Item<'_>> = serde_json::from_str(text).ok()?;
            text = parts
                .into_iter()
                .rev()
                .find(|v| v.kind.as_deref() == Some("input_text"))?
                .text?
                .get();
        }
    }
    if !text.starts_with('"') || text.len() <= 2 {
        return None;
    }
    let end = (text.as_ptr() as usize).checked_sub(body.as_ptr() as usize)? + text.len() - 1;
    if body.get(end) != Some(&b'"') {
        return None;
    }
    let mut result = Vec::with_capacity(body.len() + count);
    result.extend_from_slice(&body[..end]);
    result.extend(std::iter::repeat_n(b' ', count));
    result.extend_from_slice(&body[end..]);
    Some(result)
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
