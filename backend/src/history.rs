//! Rebuildable index of immutable reports. Never use an index entry as the
//! authority for a pending action, a retryable mutation or an in-flight job.
use crate::{
    domain::Job,
    host::{self, fault},
};
use gateway_plugin_sdk::{PluginFault, client::HostClient};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};

const PAGES: usize = 32;
fn page(id: &str) -> usize {
    usize::from(sha2::Sha256::digest(id.as_bytes())[0]) % PAGES
}
use sha2::Digest;
fn key(n: usize) -> String {
    format!("index-{n:02}")
}

// The original job remains intact. Never expose a historical cache hit as a
// completed measurement, including rows loaded from the persisted brief index.
fn mark_legacy(row: &mut Value) {
    if row["cachedAt"].is_u64() {
        row["verdict"] = json!("not_measured");
        row["message"] = json!("旧版复用记录，未发起模型请求");
    }
}

pub fn summary(j: &Job) -> Value {
    let failure = j
        .attempts
        .last()
        .and_then(|a| a.diagnostics.as_ref())
        .and_then(|d| d.failure.as_ref())
        .filter(|_| j.status == "failed" || j.waiting_for_retry());
    let score = j.rounds.last().and_then(|r| r.score.as_ref());
    let mut summary = json!({"id":j.id,"accountId":j.account_id,"accountName":j.account_name,"source":j.source,"status":j.status,"verdict":j.verdict,"message":j.message,"createdAt":j.created_at,"finishedAt":j.finished_at,"roundCount":j.rounds.len(),"sampleCount":j.samples.len(),"consecutive":j.consecutive,"roundAttempts":j.round_attempts,"attemptLimit":j.retry_limit().saturating_add(1),"attemptCount":j.attempts.len(),"nextAt":j.next_at,"prediction":score.map(|s|&s.prediction),"probability":score.and_then(|s|s.probability),"bankHash":j.bank_hash,"protectionAction":j.protection_action,"disableState":j.disable_state,"groupState":j.group_state,"triggerGroupVerified":j.trigger_group_verified,"triggerCode":j.trigger.as_ref().map(|t|&t.code),"failure":failure});
    // Exclude queue time, backoff and scoring. Incomplete diagnostics are not zero.
    if !j.active()
        && !j.attempts.is_empty()
        && j.cached_at.is_none()
        && let Some(ms) = j.attempts.iter().try_fold(0_u64, |sum, a| {
            sum.checked_add(a.diagnostics.as_ref()?.elapsed_ms)
        })
    {
        summary["requestMs"] = json!(ms);
    }
    if j.pending_probe {
        summary["inFlight"] = json!(true);
    }
    if let Some(at) = j.cached_at {
        summary["cachedAt"] = json!(at);
        mark_legacy(&mut summary);
    }
    if j.config.probe_mode != crate::domain::ProbeMode::Fingerprint {
        summary["probeMode"] = json!(j.config.probe_mode);
    }
    if j.is_candy() {
        summary["answer"] = json!(j.rounds.last().and_then(|r| r.answer));
    }
    summary
}
pub fn report(j: &Job) -> Value {
    let mut value = serde_json::to_value(j).unwrap();
    let obj = value.as_object_mut().unwrap();
    for key in ["samples", "challenges", "pendingOutcome"] {
        obj.remove(key);
    }
    mark_legacy(&mut value);
    value
}
pub fn immutable(j: &Job) -> bool {
    !j.active() && !j.actions_pending() && j.disable_state != "failed" && j.group_state != "failed"
}
#[derive(Serialize, Deserialize)]
pub struct Brief {
    pub row: Value,
    pub bytes: usize,
    pub requests: Vec<String>,
}
impl Brief {
    pub fn account(&self) -> &str {
        self.row["accountId"].as_str().unwrap_or_default()
    }
    pub fn created(&self) -> u64 {
        self.row["createdAt"].as_u64().unwrap_or_default()
    }
    pub fn source(&self) -> &str {
        self.row["source"].as_str().unwrap_or_default()
    }
    fn valid(&self, id: &str) -> bool {
        self.row["id"] == id
            && self.bytes > 0
            && !self.account().is_empty()
            && self.row["createdAt"].is_u64()
            && matches!(
                self.row["status"].as_str(),
                Some("completed" | "failed" | "interrupted" | "cancelled")
            )
            && !["disableState", "groupState", "protectionAction"]
                .iter()
                .any(|k| matches!(self.row[*k].as_str(), Some("attempting" | "pending")))
            && self.row["disableState"] != "failed"
            && self.row["groupState"] != "failed"
    }
}
#[derive(Default)]
pub struct History {
    pub items: HashMap<String, Brief>,
    dirty: BTreeSet<usize>,
    versions: [Option<u64>; PAGES],
}
impl History {
    pub async fn load(&mut self, host: &HostClient, ids: &[String]) -> Result<(), PluginFault> {
        *self = Self::default();
        let wanted: BTreeSet<_> = ids.iter().map(String::as_str).collect();
        for n in 0..PAGES {
            let Some(record) = host::state_get(host, "summaries", &key(n)).await? else {
                continue;
            };
            self.versions[n] = Some(record.version);
            let Ok(rows) = serde_json::from_value::<BTreeMap<String, Brief>>(record.value) else {
                self.dirty.insert(n);
                continue;
            };
            for (id, mut item) in rows {
                mark_legacy(&mut item.row);
                if wanted.contains(id.as_str()) && item.valid(&id) && page(&id) == n {
                    self.items.insert(id, item);
                } else {
                    self.dirty.insert(n);
                }
            }
        }
        Ok(())
    }
    pub fn add(&mut self, j: &Job) {
        let row = summary(j);
        let bytes = serde_json::to_vec(j).unwrap().len();
        let requests = j
            .attempts
            .iter()
            .filter_map(|a| a.request_id.clone())
            .collect();
        self.items.insert(
            j.id.clone(),
            Brief {
                row,
                bytes,
                requests,
            },
        );
        self.dirty.insert(page(&j.id));
    }
    pub fn remove(&mut self, id: &str) {
        if self.items.remove(id).is_some() {
            self.dirty.insert(page(id));
        }
    }
    pub async fn flush(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        if self.dirty.is_empty() {
            return Ok(());
        }
        let mut pages: BTreeMap<usize, BTreeMap<&str, &Brief>> = BTreeMap::new();
        for (id, entry) in &self.items {
            let n = page(id);
            if self.dirty.contains(&n) {
                pages.entry(n).or_default().insert(id, entry);
            }
        }
        while let Some(&n) = self.dirty.first() {
            let mut rows = pages.remove(&n).unwrap_or_default();
            // Over-sized diagnostic rows remain readable through the old path.
            // Dropping a cache entry never deletes its full job.
            if serde_json::to_vec(&rows)
                .map_err(|_| fault("摘要编码失败"))?
                .len()
                > 245000
            {
                let mut left = 244000usize;
                rows.retain(|id, row| {
                    let len = serde_json::to_vec(&(id, row)).unwrap().len() + 2;
                    if len > left {
                        return false;
                    }
                    left -= len;
                    true
                });
            }
            self.versions[n] =
                Some(host::state_put(host, "summaries", &key(n), &rows, self.versions[n]).await?);
            self.dirty.remove(&n);
        }
        Ok(())
    }
}
