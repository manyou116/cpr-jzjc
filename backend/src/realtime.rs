//! Request-path error capture. No task retains a callback-scoped HostClient.
//! Stream read faults are not exposed by SDK inspect/map_frames callbacks; the
//! completed observer and the existing error-log poll remain the recovery path.
use crate::{
    domain::TriggerCode,
    host::{self, RequestLog},
    manager::Manager,
};
use gateway_plugin_sdk::{
    PluginFault,
    call::{
        middleware::{MiddlewareBodyFraming, MiddlewareMount},
        observation::{Event, RequestCompleted, RequestOutcome},
    },
    client::{AuthorError, Empty, HostClient, PluginBuilder, RequestCall, TypedReply, methods},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Mutex;

const MAX_PENDING: usize = 128;
const MAX_BYTES: usize = 220_000;
const KEY: &str = "realtime-inbox";

#[derive(Default, Serialize, Deserialize)]
struct Stored {
    records: Vec<RequestLog>,
}

/// Independent from Manager: maintenance can hold Manager while host.model is
/// executing. Capture never waits for that lock. Persisted events survive restart;
/// events whose state write failed only survive in memory (the log poll recovers).
#[derive(Default)]
pub struct Inbox {
    pub replay: crate::replay::Tracker,
    pub overload: crate::overload::Overload,
    pending: Mutex<Stored>,
    // inspect_frames is synchronous. Never retain a HostClient here and never
    // hold this std mutex across await. These rows are durable only after a later
    // observer callback/maintenance flush; a crash before that relies on log poll.
    frames: std::sync::Mutex<Vec<RequestLog>>,
}

fn merge(records: &mut Vec<RequestLog>, record: RequestLog) {
    let mut candidate = records.clone();
    if let Some(existing) = candidate.iter_mut().find(|r| r.key == record.key) {
        for code in record.codes {
            if !existing.codes.contains(&code) {
                existing.codes.push(code);
            }
        }
    } else if candidate.len() < MAX_PENDING {
        candidate.push(record);
    }
    // Leave headroom for the Stored object's JSON wrapper. Overflow is recovered
    // by the existing poll, and must not prevent draining already queued rows.
    if serde_json::to_vec(&candidate).is_ok_and(|bytes| bytes.len() + 32 <= MAX_BYTES) {
        *records = candidate;
    }
}

impl Inbox {
    fn has_buffered(&self) -> bool {
        !self
            .frames
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
            || self
                .pending
                .try_lock()
                .map_or(true, |pending| !pending.records.is_empty())
    }

    fn buffer_frame(&self, record: RequestLog) {
        self.overload.observe(&record);
        if !self.overload.detection_enabled() {
            return;
        }
        let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        merge(&mut frames, record);
    }

    fn flush_frames(&self, pending: &mut Stored) {
        let frames = {
            let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *frames)
        };
        for record in frames {
            merge(&mut pending.records, record);
        }
    }

    // Read on every mutation: cancellation during a state write may leave the
    // server at a newer version, so no cached version is considered authoritative.
    async fn refresh(host: &HostClient, pending: &mut Stored) -> Result<Option<u64>, PluginFault> {
        let stored = host::state_get(host, "control", KEY).await?;
        if let Some(stored) = stored {
            let durable: Stored = serde_json::from_value(stored.value)
                .map_err(|_| host::fault("实时错误收件箱格式无效"))?;
            let memory = std::mem::take(&mut pending.records);
            pending.records = durable.records;
            for record in memory {
                merge(&mut pending.records, record);
            }
            Ok(Some(stored.version))
        } else {
            Ok(None)
        }
    }

    async fn persist(
        host: &HostClient,
        pending: &Stored,
        version: Option<u64>,
    ) -> Result<(), PluginFault> {
        if serde_json::to_vec(pending)
            .map_err(|_| host::fault("实时错误编码失败"))?
            .len()
            > MAX_BYTES
        {
            return Err(host::fault("实时错误收件箱已满，等待请求日志补漏"));
        }
        host::state_put(host, "control", KEY, pending, version).await?;
        Ok(())
    }

    async fn push(&self, host: &HostClient, record: Option<RequestLog>) -> Result<(), PluginFault> {
        let mut pending = self.pending.lock().await;
        self.flush_frames(&mut pending);
        // Keep a bounded memory copy even if reading/writing state fails.
        if let Some(record) = record {
            merge(&mut pending.records, record);
        }
        let version = Self::refresh(host, &mut pending).await?;
        Self::persist(host, &pending, version).await
    }

    /// Call with Manager already locked, at maintenance entry and batch boundaries.
    /// Acknowledge only after processing succeeds without a recoverable trigger
    /// error. Cancellation or a failed acknowledgement leaves durable replay data.
    pub async fn consume(
        &self,
        manager: &mut Manager,
        host: &HostClient,
    ) -> Result<(), PluginFault> {
        let records = {
            let mut pending = self.pending.lock().await;
            self.flush_frames(&mut pending);
            let version = Self::refresh(host, &mut pending).await?;
            if pending.records.is_empty() {
                return Ok(());
            }
            Self::persist(host, &pending, version).await?;
            pending.records.clone()
        };
        let mut reload = ReloadGuard {
            flag: manager.reload_flag(),
            armed: true,
        };
        manager.load(host).await?;
        manager
            .process_error_triggers(host, records.clone())
            .await?;
        if manager.control.error_trigger.error.is_some() {
            reload.armed = false;
            return Ok(());
        }
        let mut pending = self.pending.lock().await;
        let version = Self::refresh(host, &mut pending).await?;
        let remaining = Stored {
            records: pending
                .records
                .iter()
                .filter(|r| {
                    !records.iter().any(|done| {
                        done.key == r.key && r.codes.iter().all(|code| done.codes.contains(code))
                    })
                })
                .cloned()
                .collect(),
        };
        Self::persist(host, &remaining, version).await?;
        *pending = remaining;
        reload.armed = false;
        Ok(())
    }
}

struct ReloadGuard {
    flag: Arc<AtomicBool>,
    armed: bool,
}
impl Drop for ReloadGuard {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, Ordering::SeqCst);
        }
    }
}

async fn capture(
    inbox: &Inbox,
    manager: &Mutex<Manager>,
    host: &HostClient,
    instance: &str,
    record: Option<RequestLog>,
) {
    // Bound request-path overhead, retaining the original next result even when
    // storage/management is slow. The timeout never outlives this callback.
    let budget = host
        .remaining_budget()
        .unwrap_or_default()
        .min(std::time::Duration::from_millis(750));
    if budget.is_zero() {
        return;
    }
    let _ = tokio::time::timeout(budget, async {
        inbox.overload.flush(host).await;
        if !inbox.overload.detection_enabled() {
            return Ok(());
        }
        inbox.push(host, record).await?;
        if let Ok(mut manager) = manager.try_lock() {
            manager.instance_id = instance.to_owned();
            inbox.consume(&mut manager, host).await?;
        }
        Ok::<(), PluginFault>(())
    })
    .await;
}

pub fn register(
    builder: PluginBuilder,
    manager: Arc<Mutex<Manager>>,
    inbox: Arc<Inbox>,
) -> Result<PluginBuilder, AuthorError> {
    let attempt_manager = manager.clone();
    let attempt_inbox = inbox.clone();
    let schedule_inbox = inbox.clone();
    builder
        .on(methods::SCHEDULE_ACCOUNT, move |call| {
            let inbox = schedule_inbox.clone();
            async move {
                Ok(TypedReply::new(
                    inbox.overload.schedule(&call.host, &call.request).await,
                ))
            }
        })?
        .middleware(move |mut call: RequestCall| {
            let manager = attempt_manager.clone();
            let inbox = attempt_inbox.clone();
            async move {
                if call
                    .request
                    .head
                    .provider
                    .as_deref()
                    .is_some_and(|p| p != "openai")
                {
                    return call.next.run(call.request).await;
                }
                inbox.overload.init(&call.host).await;
                let enabled = inbox.overload.replay_options().0;
                if call.request.head.mount == MiddlewareMount::Request {
                    if enabled {
                        let at = host::now();
                        let (request, sample) = crate::replay::classify(call.request).await;
                        call.request = request;
                        let (active, guard, rewrite) = inbox.overload.replay_options();
                        if active
                            && let Some(wait) =
                                inbox
                                    .replay
                                    .start(&mut call.request, sample, guard, rewrite, at)
                        {
                            return Ok(wait);
                        }
                    }
                    return call.next.run(call.request).await;
                }
                if enabled {
                    inbox.replay.attempt(
                        &call.request.head.request_id,
                        call.context.account_id.as_deref().or(call
                            .request
                            .head
                            .account_id
                            .as_deref()),
                    );
                }
                if enabled && inbox.overload.attempt_rewrite() {
                    inbox.replay.rewrite_attempt(&mut call.request);
                }
                let listening = inbox.overload.listening();
                if !listening && !enabled {
                    return call.next.run(call.request).await;
                }
                let request_id = call.request.head.request_id.clone();
                let account_id = call
                    .context
                    .account_id
                    .clone()
                    .or_else(|| call.request.head.account_id.clone());
                let attempt = call.request.head.attempt_index.unwrap_or_default();
                let mut result = call.next.run(call.request).await;
                let record = match &result {
                    Err(error) => fault_record(&request_id, account_id.as_deref(), attempt, error),
                    Ok(response) if response.status >= 400 => make_record(
                        format!("realtime:attempt:{request_id}:{attempt}"),
                        &request_id,
                        account_id.as_deref(),
                        vec![TriggerCode::Http(response.status)],
                    ),
                    _ => None,
                };
                if enabled && let Some(record) = &record {
                    inbox.replay.note_error(record, attempt);
                }
                if listening && let Some(record) = record {
                    inbox.overload.observe(&record);
                    capture(
                        &inbox,
                        &manager,
                        &call.host,
                        &call.context.instance_id,
                        Some(record),
                    )
                    .await;
                }
                if let Ok(response) = &mut result
                    && matches!(response.protocol.as_str(), "openai" | "chat_completions")
                    && let Some(
                        framing @ (MiddlewareBodyFraming::SseEvent
                        | MiddlewareBodyFraming::JsonDocument),
                    ) = response.body.framing()
                {
                    let buffer = inbox.clone();
                    let body = std::mem::replace(
                        &mut response.body,
                        gateway_plugin_sdk::client::MiddlewareBody::empty(),
                    );
                    // SDK guarantees complete SSE events / JSON documents here.
                    // RawBytes has no framing guarantee, so is intentionally not parsed.
                    response.body = body.inspect_frames(move |frame| {
                        if let Some(record) = stream_record(
                            &request_id,
                            account_id.as_deref(),
                            attempt,
                            framing,
                            &frame.payload,
                        ) {
                            if enabled {
                                buffer.replay.note_error(&record, attempt);
                            }
                            if listening {
                                buffer.buffer_frame(record);
                            }
                        }
                    })?;
                }
                result
            }
        })?
        .on(methods::OBSERVE, move |call| {
            let manager = manager.clone();
            let inbox = inbox.clone();
            async move {
                let record = match &call.request {
                    Event::RequestCompleted(event) => {
                        if inbox.overload.replay_options().0 {
                            inbox.replay.finish(event);
                        }
                        completed_record(event)
                    }
                    Event::WebSocketResponse(event)
                        if event.payload_included
                            && event.protocol == "openai"
                            && event
                                .event_type
                                .as_deref()
                                .is_none_or(|t| matches!(t, "error" | "response.failed")) =>
                    {
                        websocket_record(
                            &event.event_id,
                            &event.request_id,
                            event.account_id.as_deref(),
                            &call.payload,
                        )
                    }
                    _ => None,
                };
                let openai = match &call.request {
                    Event::RequestCompleted(e) => e.provider.as_deref() == Some("openai"),
                    Event::WebSocketResponse(e) => e.provider == "openai",
                };
                if openai {
                    if inbox.overload.replay_options().0
                        && let Event::WebSocketResponse(event) = &call.request
                        && let Some(log) = &record
                    {
                        inbox.replay.note_error(log, event.attempt_index);
                    }
                    if let Some(record) = &record {
                        inbox.overload.init(&call.host).await;
                        inbox.overload.observe(record);
                    } else if let Event::RequestCompleted(e) = &call.request
                        && e.terminal.outcome == RequestOutcome::Succeeded
                        && let Some(id) = &e.account_id
                    {
                        inbox
                            .overload
                            .success(id, e.completed_at_ms.min(host::now()));
                        if inbox.overload.dirty() {
                            inbox.overload.flush(&call.host).await;
                        }
                    }
                }
                // A recovered/successful terminal may follow an earlier failed
                // stream attempt. Always flush on completed, regardless of outcome.
                if record.is_some()
                    || (matches!(&call.request, Event::RequestCompleted(_)) && inbox.has_buffered())
                {
                    capture(
                        &inbox,
                        &manager,
                        &call.host,
                        &call.context.instance_id,
                        record,
                    )
                    .await;
                }
                Ok(TypedReply::new(Empty {}))
            }
        })
}

fn make_record(
    key: String,
    request: &str,
    account: Option<&str>,
    codes: Vec<TriggerCode>,
) -> Option<RequestLog> {
    let account = account.filter(|s| !s.is_empty() && s.len() <= 256)?;
    if request.is_empty() || request.len() > 256 || key.len() > 768 || codes.is_empty() {
        return None;
    }
    Some(RequestLog {
        key,
        request_id: Some(request.into()),
        account_id: Some(account.into()),
        account_name: None,
        account_email: None,
        codes,
        plugin_instance: None,
        // Never store arbitrary request content, raw provider bodies or headers.
        message: Some("实时捕获上游错误".into()),
    })
}

fn add_code(codes: &mut Vec<TriggerCode>, code: Option<TriggerCode>) {
    if let Some(code) = code
        && !codes.contains(&code)
    {
        codes.push(code);
    }
}
fn status(value: &Value) -> Option<TriggerCode> {
    let n = value.as_u64().or_else(|| value.as_str()?.parse().ok())?;
    u16::try_from(n)
        .ok()
        .filter(|n| (400..=599).contains(n))
        .map(TriggerCode::Http)
}
fn provider_code(value: &Value) -> Option<TriggerCode> {
    status(value).or_else(|| value.as_str().and_then(TriggerCode::upstream))
}

/// Only actual error envelopes are parsed. Arbitrary nested `code` fields in
/// model text/tool arguments and successful Responses snapshots are ignored.
fn error_envelope(value: &Value, codes: &mut Vec<TriggerCode>, bare_error: bool) {
    let error = match value["type"].as_str() {
        Some("response.failed") => value.pointer("/response/error").filter(|v| v.is_object()),
        Some("error") => value.get("error").filter(|v| v.is_object()).or(Some(value)),
        None if bare_error => value.get("error").filter(|v| v.is_object()),
        _ => None,
    };
    let Some(error) = error else {
        return;
    };
    add_code(codes, provider_code(&error["code"]));
    for source in [value, error] {
        for name in ["status", "status_code", "http_status"] {
            add_code(codes, status(&source[name]));
        }
    }
}

fn fault_record(
    request: &str,
    account: Option<&str>,
    attempt: u32,
    error: &PluginFault,
) -> Option<RequestLog> {
    let mut codes = vec![];
    let details = error.details.as_ref().unwrap_or(&Value::Null);
    // Exact SDK runtime/callback/error.rs contract, not recursive JSON search.
    add_code(&mut codes, provider_code(&details["provider"]["code"]));
    add_code(&mut codes, provider_code(&details["code"]));
    add_code(
        &mut codes,
        status(&details["provider"]["response"]["status"]),
    );
    if let Some(raw) = details["provider"]["raw_upstream_error"].as_str()
        && raw.len() <= 262144
        && let Ok(value) = serde_json::from_str::<Value>(raw)
    {
        error_envelope(&value, &mut codes, true);
    }
    // The SDK encodes provider response bodies as byte arrays.
    if let Some(bytes) = details["provider"]["response"]["body"].as_array()
        && bytes.len() <= 262144
        && let Some(bytes) = bytes
            .iter()
            .map(|v| v.as_u64().and_then(|n| u8::try_from(n).ok()))
            .collect::<Option<Vec<_>>>()
        && let Ok(value) = serde_json::from_slice::<Value>(&bytes)
    {
        error_envelope(&value, &mut codes, true);
    }
    add_code(
        &mut codes,
        error
            .http_status
            .filter(|n| (400..=599).contains(n))
            .map(TriggerCode::Http),
    );
    // Prefer named provider codes over HTTP classifications, matching poll order.
    codes.sort_by_key(|c| matches!(c, TriggerCode::Http(_)));
    make_record(
        format!("realtime:attempt:{request}:{attempt}"),
        request,
        account,
        codes,
    )
}

fn stream_record(
    request: &str,
    account: Option<&str>,
    attempt: u32,
    framing: MiddlewareBodyFraming,
    payload: &[u8],
) -> Option<RequestLog> {
    if payload.len() > 262144 {
        return None;
    }
    let value: Value = match framing {
        MiddlewareBodyFraming::JsonDocument => serde_json::from_slice(payload).ok()?,
        MiddlewareBodyFraming::SseEvent => {
            let text = std::str::from_utf8(payload).ok()?;
            // SseEvent is a complete host-framed event, not a network chunk.
            // Preserve multiline data semantics; ignore event/id/comments.
            let data = text
                .lines()
                .filter_map(|line| {
                    line.strip_prefix("data:")
                        .map(|s| s.strip_prefix(' ').unwrap_or(s))
                })
                .collect::<Vec<_>>()
                .join("\n");
            if data.is_empty() || data == "[DONE]" {
                return None;
            }
            serde_json::from_str(&data).ok()?
        }
        MiddlewareBodyFraming::RawBytes => return None,
    };
    let mut codes = vec![];
    error_envelope(
        &value,
        &mut codes,
        framing == MiddlewareBodyFraming::JsonDocument,
    );
    make_record(
        format!("realtime:stream:{request}:{attempt}"),
        request,
        account,
        codes,
    )
}

fn websocket_record(
    event_id: &str,
    request: &str,
    account: Option<&str>,
    payload: &[u8],
) -> Option<RequestLog> {
    if payload.len() > 262144 {
        return None;
    }
    let value: Value = serde_json::from_slice(payload).ok()?;
    let mut codes = vec![];
    error_envelope(&value, &mut codes, false);
    make_record(format!("realtime:ws:{event_id}"), request, account, codes)
}

fn completed_record(event: &RequestCompleted) -> Option<RequestLog> {
    if event.terminal.outcome == RequestOutcome::Succeeded {
        return None;
    }
    let mut codes = vec![];
    add_code(
        &mut codes,
        event
            .terminal
            .client_status_code
            .filter(|n| (400..=599).contains(n))
            .map(TriggerCode::Http),
    );
    add_code(
        &mut codes,
        event
            .terminal
            .error_code
            .as_deref()
            .and_then(TriggerCode::upstream),
    );
    if let Some(failure) = &event.usage.failure {
        for code in [failure.upstream_status_code, failure.client_status_code]
            .into_iter()
            .flatten()
        {
            add_code(
                &mut codes,
                (400..=599)
                    .contains(&code)
                    .then_some(TriggerCode::Http(code)),
            );
        }
        add_code(
            &mut codes,
            failure
                .error_code
                .as_deref()
                .and_then(TriggerCode::upstream),
        );
    }
    make_record(
        format!("realtime:completed:{}", event.event_id),
        &event.request_id,
        event.account_id.as_deref(),
        codes,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn structured_fault_preserves_complete_code_and_actual_account() {
        let mut fault = host::fault("ignored text status=401 code=made_up");
        fault.http_status = Some(503);
        fault.details = Some(json!({"code":"upstream_unavailable","provider":{
            "code":"server_is_overloaded", "response":{"status":502},
            "raw_upstream_error":"{\"error\":{\"code\":\"rate_limit_exceeded\"}}"
        }}));
        let record = fault_record("r", Some("selected-acct"), 2, &fault).unwrap();
        assert_eq!(record.account_id.as_deref(), Some("selected-acct"));
        assert!(
            record
                .codes
                .contains(&TriggerCode::Upstream("server_is_overloaded".into()))
        );
        assert!(record.codes.contains(&TriggerCode::Http(503)));
        assert!(record.codes.contains(&TriggerCode::Http(502)));
        assert!(!record.codes.contains(&TriggerCode::Http(401)));
        assert!(fault_record("r", None, 2, &fault).is_none());
    }
    #[test]
    fn websocket_accepts_only_real_failed_events() {
        for value in [
            json!({"type":"error","error":{"code":"server_is_overloaded"},"status":503}),
            json!({"type":"response.failed","response":{"error":{"code":"server_is_overloaded"}}}),
            json!({"type":"error","code":"server_is_overloaded"}),
        ] {
            let record =
                websocket_record("e", "r", Some("a"), &serde_json::to_vec(&value).unwrap())
                    .unwrap();
            assert!(
                record
                    .codes
                    .contains(&TriggerCode::Upstream("server_is_overloaded".into()))
            );
        }
        for value in [
            json!({"type":"response.output_text.delta","delta":"server_is_overloaded","code":"server_is_overloaded"}),
            json!({"type":"response.completed","response":{"error":{"code":"server_is_overloaded"}}}),
            json!({"code":"server_is_overloaded"}),
            json!({"error":{"code":"server_is_overloaded"}}),
            json!({"type":"error","error":{"message":"code=server_is_overloaded status=503"}}),
        ] {
            assert!(
                websocket_record("e", "r", Some("a"), &serde_json::to_vec(&value).unwrap())
                    .is_none()
            );
        }
        assert!(websocket_record("e", "r", Some("a"), b"not json").is_none());
    }
    #[test]
    fn duplicate_inbox_entries_merge_codes_and_bound_memory() {
        let mut records = vec![];
        for code in [503, 502, 503] {
            merge(
                &mut records,
                make_record("same".into(), "r", Some("a"), vec![TriggerCode::Http(code)]).unwrap(),
            );
        }
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].codes,
            vec![TriggerCode::Http(503), TriggerCode::Http(502)]
        );
        for index in 0..MAX_PENDING + 5 {
            merge(
                &mut records,
                make_record(
                    index.to_string(),
                    "r",
                    Some("a"),
                    vec![TriggerCode::Http(503)],
                )
                .unwrap(),
            );
        }
        assert_eq!(records.len(), MAX_PENDING);
    }
    #[test]
    fn sse_complete_frames_parse_multiline_data_without_text_false_positives() {
        let payload = b"event: error\r\n: comment\r\ndata: {\"type\":\"error\",\r\ndata: \"error\":{\"code\":\"server_is_overloaded\"}}\r\n\r\n";
        let record = stream_record(
            "r",
            Some("selected"),
            3,
            MiddlewareBodyFraming::SseEvent,
            payload,
        )
        .unwrap();
        assert_eq!(
            record.codes,
            vec![TriggerCode::Upstream("server_is_overloaded".into())]
        );
        assert_eq!(record.account_id.as_deref(), Some("selected"));
        for bytes in [
            b"data: [DONE]\n\n".as_slice(),
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"server_is_overloaded\"}\n\n".as_slice(),
            b"data: {\"type\":\"error\",".as_slice(),
        ] {
            assert!(stream_record("r", Some("a"), 1, MiddlewareBodyFraming::SseEvent, bytes).is_none());
        }
        assert!(
            stream_record("r", Some("a"), 1, MiddlewareBodyFraming::RawBytes, payload).is_none()
        );
    }

    #[test]
    fn synchronous_frame_buffer_flushes_without_retaining_host() {
        let inbox = Inbox::default();
        inbox.buffer_frame(
            make_record(
                "stream:r:1".into(),
                "r",
                Some("a"),
                vec![TriggerCode::Http(503)],
            )
            .unwrap(),
        );
        let mut stored = Stored::default();
        inbox.flush_frames(&mut stored);
        assert_eq!(stored.records.len(), 1);
        assert!(inbox.frames.lock().unwrap().is_empty());
    }

    #[test]
    fn terminal_status_uses_upstream_and_client_facts() {
        let mut event: RequestCompleted = serde_json::from_value(json!({
            "event_id":"done", "request_id":"r", "config_revision":1, "operation":"generate",
            "account_id":"actual", "completed_at_ms":1,
            "terminal":{"outcome":"failed","send_state":"sent","attempt_count":2,"client_status_code":502},
            "usage":{"failure":{"outcome":"failed","send_state":"sent","attempt_count":2,
                "upstream_status_code":503,"error_code":"server_is_overloaded"}}
        })).unwrap();
        let record = completed_record(&event).unwrap();
        assert_eq!(record.account_id.as_deref(), Some("actual"));
        assert!(record.codes.contains(&TriggerCode::Http(503)));
        assert!(record.codes.contains(&TriggerCode::Http(502)));
        event.terminal.outcome = RequestOutcome::Succeeded;
        assert!(completed_record(&event).is_none());
    }
}
