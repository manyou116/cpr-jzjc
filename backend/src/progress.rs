use crate::host::now;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, RwLock},
};
use tokio::sync::Notify;

/// Read-only UI snapshots never wait for model execution or host storage.
pub struct Progress {
    state: RwLock<Snapshot>,
    cancelled: Mutex<BTreeSet<String>>,
    cancellation: Notify,
    queue_change: Notify,
}

#[derive(Default)]
struct Snapshot {
    dispatch_limit: usize,
    ready: bool,
    epoch: String,
    revision: u64,
    jobs: BTreeMap<String, Value>,
    order: Vec<String>,
    changed: BTreeMap<String, u64>,
    removed: std::collections::VecDeque<(u64, String)>,
    floor: u64,
    reports: BTreeMap<String, Value>,
    phases: BTreeMap<String, Value>,
    banks: Value,
    next_due: Option<u64>,
    schedule_error: Option<String>,
    trigger: Value,
}

impl Progress {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(Snapshot {
                epoch: uuid::Uuid::new_v4().to_string(),
                ..Snapshot::default()
            }),
            cancelled: Mutex::new(BTreeSet::new()),
            cancellation: Notify::new(),
            queue_change: Notify::new(),
        }
    }

    pub fn reset(&self, rows: Vec<Value>, reports: impl Iterator<Item = (String, Value)>) {
        let mut s = self.state.write().unwrap();
        s.epoch = uuid::Uuid::new_v4().to_string();
        s.revision = 1;
        s.floor = 1;
        s.order = rows
            .iter()
            .rev()
            .map(|v| v["id"].as_str().unwrap().to_owned())
            .collect();
        s.jobs = rows
            .into_iter()
            .map(|v| (v["id"].as_str().unwrap().to_owned(), v))
            .collect();
        s.reports = reports.collect();
        s.phases.clear();
        s.changed.clear();
        s.removed.clear();
        s.ready = true;
        self.cancelled
            .lock()
            .unwrap()
            .retain(|id| s.reports.contains_key(id));
    }
    pub fn set_dispatch_limit(&self, limit: usize) {
        let mut s = self.state.write().unwrap();
        if s.dispatch_limit != limit {
            s.dispatch_limit = limit;
            s.revision += 1;
        }
    }
    pub fn metadata(&self, banks: Value, next: Option<u64>, error: Option<String>) {
        let mut s = self.state.write().unwrap();
        if s.banks != banks || s.next_due != next || s.schedule_error != error {
            s.banks = banks;
            s.next_due = next;
            s.schedule_error = error;
            s.revision += 1;
        }
    }
    pub fn update(&self, j: &crate::domain::Job) {
        let row = crate::history::summary(j);
        let report = (!crate::history::immutable(j)).then(|| crate::history::report(j));
        let mut s = self.state.write().unwrap();
        if s.jobs.insert(j.id.clone(), row).is_none() {
            s.order.push(j.id.clone());
        }
        if !j.active() {
            s.phases.remove(&j.id);
            self.cancelled.lock().unwrap().remove(&j.id);
        }
        if let Some(r) = report {
            s.reports.insert(j.id.clone(), r);
        } else {
            s.reports.remove(&j.id);
        }
        s.revision += 1;
        let rev = s.revision;
        s.changed.insert(j.id.clone(), rev);
    }
    pub fn remove(&self, ids: &BTreeSet<String>) {
        let mut s = self.state.write().unwrap();
        s.order.retain(|id| !ids.contains(id));
        s.revision += 1;
        let rev = s.revision;
        for id in ids {
            s.jobs.remove(id);
            s.changed.remove(id);
            s.phases.remove(id);
            s.reports.remove(id);
            s.removed.push_back((rev, id.clone()));
        }
        while s.removed.len() > 512 {
            s.floor = s.removed.pop_front().unwrap().0;
        }
    }
    /// Request-log trigger status; only bumps the revision when it changes.
    pub fn set_trigger(&self, trigger: Value) {
        let mut s = self.state.write().unwrap();
        if s.trigger != trigger {
            s.trigger = trigger;
            s.revision += 1;
        }
    }

    pub fn phase(&self, id: &str, stage: &str, detail: Value) {
        let mut s = self.state.write().unwrap();
        let started = s
            .phases
            .get(id)
            .filter(|p| p["stage"] == stage)
            .map(|p| p["stageStartedAt"].clone())
            .unwrap_or_else(|| json!(now()));
        s.phases.insert(
            id.to_owned(),
            json!({"stage":stage,"stageStartedAt":started,"updatedAt":now(),"detail":detail}),
        );
        s.revision += 1;
        let rev = s.revision;
        s.changed.insert(id.to_owned(), rev);
    }
    fn row(s: &Snapshot, id: &str) -> Option<Value> {
        let mut row = s.jobs.get(id)?.clone();
        if let Some(phase) = s.phases.get(id) {
            row["progress"] = phase.clone();
        }
        Some(row)
    }
    pub fn read(&self, since: Option<&str>, lightweight: bool) -> Option<Value> {
        self.read_mode(since, lightweight, false)
    }
    pub fn read_mode(&self, since: Option<&str>, lightweight: bool, delta: bool) -> Option<Value> {
        let s = self.state.read().unwrap();
        if !s.ready {
            return None;
        }
        let revision = format!("{}:{}", s.epoch, s.revision);
        let changed = since != Some(revision.as_str());
        let mut v = json!({"revision":revision,"changed":changed,"jobs":null,"nextDue":s.next_due,"scheduleError":s.schedule_error,"errorTrigger":s.trigger});
        v["dispatchLimit"] = json!(s.dispatch_limit);
        if changed {
            let after = since
                .and_then(|r| r.split_once(':'))
                .and_then(|(epoch, n)| (epoch == s.epoch).then(|| n.parse::<u64>().ok()).flatten())
                .filter(|n| delta && *n >= s.floor && *n < s.revision);
            let mut rows = Vec::new();
            for (position, id) in s.order.iter().enumerate().rev() {
                if after.is_some_and(|n| s.changed.get(id).copied().unwrap_or_default() <= n) {
                    continue;
                }
                if let Some(mut row) = Self::row(&s, id) {
                    if after.is_some() {
                        row["position"] = json!(s.order.len() - position - 1);
                    }
                    rows.push(row);
                }
            }
            if let Some(n) = after {
                v["delta"] = json!(true);
                v["previousRevision"] = json!(since);
                v["removedJobIds"] = json!(
                    s.removed
                        .iter()
                        .filter(|(rev, _)| *rev > n)
                        .map(|(_, id)| id)
                        .collect::<Vec<_>>()
                );
            }
            v["jobs"] = Value::Array(rows);
        }
        if !lightweight {
            v["banks"] = s.banks.clone();
        }
        Some(v)
    }
    pub fn archived(&self, id: &str) -> bool {
        let s = self.state.read().unwrap();
        s.ready && s.jobs.contains_key(id) && !s.reports.contains_key(id)
    }
    pub fn report(&self, id: &str) -> Option<Value> {
        let s = self.state.read().unwrap();
        let mut r = s.reports.get(id)?.clone();
        if let Some(p) = s.phases.get(id) {
            r["progress"] = p.clone();
        }
        Some(r)
    }

    pub fn cancel(
        &self,
        id: Option<&str>,
        source: Option<&str>,
    ) -> Result<(), gateway_plugin_sdk::PluginFault> {
        let ids = {
            let s = self.state.read().unwrap();
            if !s.ready {
                return Err(crate::host::fault("插件尚未完成初始化"));
            }
            s.jobs
                .values()
                .filter(|j| {
                    id.is_none_or(|id| j["id"] == id)
                        && source.is_none_or(|source| j["source"] == source)
                        && ["queued", "running"].contains(&j["status"].as_str().unwrap_or(""))
                })
                .filter_map(|j| j["id"].as_str().map(str::to_owned))
                .collect::<Vec<_>>()
        };
        self.cancelled.lock().unwrap().extend(ids.iter().cloned());
        for id in ids {
            self.phase(&id, "cancelling", json!({}));
        }
        self.cancellation.notify_waiters();
        self.wake_queue();
        Ok(())
    }

    pub fn wake_queue(&self) {
        self.queue_change.notify_waiters();
    }

    pub async fn wait_for_queue_change(&self, delay: std::time::Duration) {
        let _ = tokio::time::timeout(delay, self.queue_change.notified()).await;
    }

    pub fn is_cancelled(&self, id: &str) -> bool {
        self.cancelled.lock().unwrap().contains(id)
    }

    pub async fn cancelled(&self, id: &str) {
        loop {
            let notified = self.cancellation.notified();
            if self.is_cancelled(id) {
                return;
            }
            notified.await;
        }
    }
}
