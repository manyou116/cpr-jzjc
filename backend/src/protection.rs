//! A lease is an exclusion, never a mutation of the host account. Expiry is
//! checked on every selection, independently of reconciliation and history GC.
use crate::{
    domain::{Identity, Job, ProbeMode},
    host::{self, fault, now},
};
use gateway_plugin_sdk::{
    PluginFault,
    call::policy::{AccountScheduleDecision, AccountScheduleRequest},
    client::HostClient,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

const HOUR: u64 = 3_600_000;
// CPR requires a finite display timestamp. Only its published view uses this sentinel.
const CPR_OPEN_END: u64 = 253_402_300_799_999;
const SHARDS: usize = 32;
const HISTORY_MS: u64 = 7 * 24 * HOUR;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Settings {
    pub enabled: bool,
    pub hours: u32,
    pub renew: bool,
    pub max_hours: u32,
    pub auto_check: bool,
    pub first_minutes: u32,
    pub interval_minutes: u32,
    pub concurrency: u32,
    pub early_release: bool,
    pub require_recovery: bool,
    pub recovery_mode: Option<ProbeMode>,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: false,
            hours: 12,
            renew: true,
            max_hours: 24,
            auto_check: true,
            first_minutes: 30,
            interval_minutes: 60,
            concurrency: 2,
            early_release: true,
            require_recovery: false,
            recovery_mode: None,
        }
    }
}
impl Settings {
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=720).contains(&self.hours)
            || !(1..=720).contains(&self.max_hours)
            || (!self.require_recovery && self.max_hours < self.hours)
        {
            return Err("暂停时间须为 1–720 小时，连续上限不得小于单次有效期".into());
        }
        if !(1..=43200).contains(&self.first_minutes)
            || !(1..=43200).contains(&self.interval_minutes)
            || !(1..=16).contains(&self.concurrency)
        {
            return Err("复检间隔须为 1–43200 分钟，并发数须为 1–16".into());
        }
        if self.enabled
            && !self.require_recovery
            && self.auto_check
            && self.first_minutes >= self.hours * 60
        {
            return Err("首次复检时间必须早于暂停到期时间".into());
        }
        Ok(())
    }
}

/// One short pointer swap per committed change. The read guard is dropped
/// before even iterating candidates. No manager/IO on the scheduling path.
#[derive(Default)]
pub struct Filter {
    view: RwLock<Option<(Records, Option<String>)>>,
    snapshot: RwLock<Option<Arc<HashMap<String, u64>>>>,
    last_call: AtomicU64,
    filtered: AtomicU64,
    revision: AtomicU64,
}
impl Filter {
    fn update_view(&self, records: &Records, error: &Option<String>) {
        *self.view.write().unwrap_or_else(|e| e.into_inner()) =
            Some((records.clone(), error.clone()));
    }
    pub fn list(&self, brief: bool, detail: &str) -> Option<Value> {
        let (records, error) = self
            .view
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()?;
        Some(records.list(brief, detail, error.as_deref()))
    }
    pub fn ready(&self) -> bool {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }
    fn publish(&self, records: &Records) {
        let t = now();
        let next = records
            .iter()
            .filter(|(_, r)| r.active(t))
            .map(|(id, r)| (id.clone(), r.filter_until()))
            .collect();
        let old = self
            .snapshot
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .replace(Arc::new(next));
        drop(old);
        self.changed();
    }
    // Apply only the touched IDs. A concurrent reader retains its immutable
    // snapshot; otherwise make_mut can update the existing table in place.
    fn patch(&self, changes: Vec<(String, Option<u64>)>) {
        let mut lock = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
        if let Some(snapshot) = lock.as_mut() {
            let map = Arc::make_mut(snapshot);
            for (id, until) in changes {
                if let Some(until) = until {
                    map.insert(id, until);
                } else {
                    map.remove(&id);
                }
            }
        }
        drop(lock);
        self.changed();
    }
    pub fn changed(&self) {
        self.revision
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(now().max(v + 1))
            })
            .ok();
    }
    pub fn decide(&self, req: &AccountScheduleRequest) -> AccountScheduleDecision {
        if req.provider != "openai" {
            return AccountScheduleDecision::Delegate;
        }
        let t = now();
        self.last_call.store(t, Ordering::Relaxed);
        let snapshot = self
            .snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        // Availability first on cold start, until maintenance or management
        // can load the persisted snapshot. Do not block a user request on IO.
        let Some(snapshot) = snapshot else {
            return AccountScheduleDecision::Delegate;
        };
        if snapshot.is_empty() {
            return AccountScheduleDecision::Delegate;
        }
        let exclude_account_ids: Vec<_> = req
            .candidates
            .iter()
            .filter(|c| snapshot.get(&c.account_id).is_some_and(|until| t < *until))
            .map(|c| c.account_id.clone())
            .collect();
        if exclude_account_ids.is_empty() {
            AccountScheduleDecision::Delegate
        } else {
            self.filtered
                .fetch_add(exclude_account_ids.len() as u64, Ordering::Relaxed);
            AccountScheduleDecision::DelegateFiltered {
                exclude_account_ids,
            }
        }
    }
    pub fn status(&self) -> Value {
        json!({
            "ready":self.snapshot.read().unwrap_or_else(|e|e.into_inner()).is_some(),
            "lastCall":self.last_call.load(Ordering::Relaxed),
            "filtered":self.filtered.load(Ordering::Relaxed),
            "revision":self.revision.load(Ordering::Relaxed),
            "serverTime":now()
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Event {
    at: u64,
    action: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Lease {
    pub first_paused_at: u64,
    #[serde(default)]
    pub require_recovery: bool,
    pub paused_until: u64,
    pub max_paused_until: u64,
    pub next_check_at: u64,
    last_check_at: Option<u64>,
    recheck_count: u32,
    renew_count: u32,
    source: String,
    identity_hash: String,
    pub last_job_id: String,
    released_at: Option<u64>,
    events: Vec<Event>,
}
fn identity_hash(i: &Identity) -> String {
    format!("{:x}", Sha256::digest(serde_json::to_vec(i).unwrap()))
}
impl Lease {
    pub fn active(&self, t: u64) -> bool {
        self.released_at.is_none() && t < self.filter_until()
    }
    fn filter_until(&self) -> u64 {
        if self.require_recovery {
            u64::MAX
        } else {
            self.paused_until
        }
    }
    pub fn same_identity(&self, i: &Identity) -> bool {
        self.identity_hash == identity_hash(i)
    }
    fn event(&mut self, at: u64, action: &str) {
        if self.events.len() >= 8 {
            self.events.remove(0);
        }
        self.events.push(Event {
            at,
            action: action.into(),
        });
    }
    fn ended_at(&self) -> u64 {
        self.released_at.unwrap_or_else(|| self.filter_until())
    }
    fn start(job: &Job, settings: &Settings, at: u64, identity: &Identity) -> Self {
        let mut r = Self {
            first_paused_at: at,
            require_recovery: settings.require_recovery,
            paused_until: at + u64::from(settings.hours) * HOUR,
            max_paused_until: at + u64::from(settings.max_hours) * HOUR,
            next_check_at: at + u64::from(settings.first_minutes) * 60_000,
            last_check_at: None,
            recheck_count: 0,
            renew_count: 0,
            source: job.source.clone(),
            identity_hash: identity_hash(identity),
            last_job_id: job.id.clone(),
            released_at: None,
            events: vec![],
        };
        r.event(at, "paused");
        r
    }
    fn check(&mut self, job: &Job, settings: &Settings, at: u64) {
        self.last_job_id = job.id.clone();
        self.last_check_at = Some(at);
        self.recheck_count += 1;
        self.next_check_at = at + u64::from(settings.interval_minutes) * 60_000;
        // A clean audio completion is a release signal only for an explicit audio recheck.
        let passed = job.verdict == "no_match"
            || (job.verdict == "audio_accepted"
                && job.is_audio()
                && settings.recovery_mode == Some(ProbeMode::Audio));
        let action = match (job.status.as_str(), job.verdict.as_str()) {
            ("completed", _) if passed && (self.require_recovery || settings.early_release) => {
                self.released_at = Some(at);
                "recovered"
            }
            ("completed", _) if passed => "healthy",
            ("completed", "degraded") => {
                let until = (at + u64::from(settings.hours) * HOUR).min(self.max_paused_until);
                if !self.require_recovery && settings.renew && until > self.paused_until {
                    self.paused_until = until;
                    self.renew_count += 1;
                    "renewed"
                } else {
                    "degraded"
                }
            }
            ("cancelled", _) => "cancelled",
            ("completed", _) => "inconclusive",
            _ => "failed",
        };
        self.event(at, action);
    }
}

#[derive(Clone, Default)]
pub struct Records([Arc<BTreeMap<String, Lease>>; SHARDS]);
impl Records {
    fn list(&self, brief: bool, detail: &str, error: Option<&str>) -> Value {
        let row = |(id, r): (&str, &Lease)| {
            if brief {
                return json!({"accountId":id,"requireRecovery":r.require_recovery,"maxPausedUntil":r.max_paused_until,"pausedUntil":r.paused_until,"releasedAt":r.released_at,"lastJobId":r.last_job_id,"events":r.events.last().into_iter().collect::<Vec<_>>()});
            }
            let mut value = serde_json::to_value(r).unwrap();
            value.as_object_mut().unwrap().remove("identityHash");
            value["accountId"] = json!(id);
            value
        };
        let rows: Vec<Value> = if detail.is_empty() {
            self.iter().map(|(id, r)| row((id, r))).collect()
        } else {
            self.get(detail)
                .map(|r| row((detail, r)))
                .into_iter()
                .collect()
        };
        json!({"protections":rows,"error":error})
    }

    pub fn get(&self, id: &str) -> Option<&Lease> {
        self.0[bucket(id)].get(id)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Lease)> {
        self.0.iter().flat_map(|shard| shard.iter())
    }
}
/// Fixed shard keys avoid a second index write, keeping each account's
/// deadline, generation (last job ID) and audit tail in one CAS record.
#[derive(Default)]
pub struct Protection {
    pub filter: Arc<Filter>,
    pub records: Records,
    versions: [Option<u64>; SHARDS],
    display_dirty: bool,
    display_unsupported: bool,
    pub error: Option<String>,
}
fn bucket(id: &str) -> usize {
    usize::from(Sha256::digest(id.as_bytes())[0]) % SHARDS
}
fn key(n: usize) -> String {
    format!("leases-{n:02}")
}
impl Protection {
    pub fn active(&self, id: &str) -> Option<&Lease> {
        self.records.get(id).filter(|r| r.active(now()))
    }
    pub fn set_error(&mut self, error: Option<String>) {
        if self.error != error {
            self.error = error;
            self.filter.update_view(&self.records, &self.error);
            self.filter.changed();
        }
    }
    /// 仅在管理或维护调用内同步已提交的名单，选号路径不等待宿主
    pub async fn sync_display(&mut self, h: &HostClient) {
        use std::time::Duration;
        if !self.display_dirty
            || self.display_unsupported
            || h.remaining_budget()
                .is_none_or(|budget| budget < Duration::from_secs(1))
        {
            return;
        }
        let t = now();
        let pauses: Vec<_> = self
            .records
            .iter()
            .filter(|(_, lease)| lease.active(t))
            .map(|(id, lease)| {
                json!({
                    "account_id": id,
                    "reason": if lease.require_recovery { "确认降智，等待通过复检或手动解除" } else { "确认降智，临时暂停调度" },
                    "started_at_ms": lease.first_paused_at,
                    "until_ms": lease.filter_until().min(CPR_OPEN_END),
                })
            })
            .collect();
        let Ok(payload) = serde_json::to_vec(&pauses) else {
            return;
        };
        let report = h.call("host.scheduler.publish_pauses", json!({}), payload);
        // 旧宿主或局部绑定只尝试一次，临时故障留到下轮重试
        match tokio::time::timeout(Duration::from_millis(300), report).await {
            Ok(Ok(_)) => self.display_dirty = false,
            Ok(Err(error)) => {
                self.display_unsupported = matches!(
                    error.into_plugin_fault().code,
                    gateway_plugin_sdk::ErrorCode::Unsupported
                        | gateway_plugin_sdk::ErrorCode::PermissionDenied
                );
            }
            Err(_) => {}
        }
    }

    pub async fn load(
        &mut self,
        h: &HostClient,
        promote_at: Option<u64>,
    ) -> Result<(), PluginFault> {
        let mut data = Records::default();
        let mut versions = [None; SHARDS];
        for (n, version) in versions.iter_mut().enumerate() {
            if let Some(r) = host::state_get(h, "protection", &key(n)).await? {
                let page: BTreeMap<String, Lease> =
                    serde_json::from_value(r.value).map_err(|_| fault("保护记录格式错误"))?;
                if page.keys().any(|id| bucket(id) != n) {
                    return Err(fault("保护记录分片异常"));
                }
                data.0[n] = Arc::new(page);
                *version = Some(r.version);
            }
        }
        let t = now();
        self.display_dirty |= self
            .records
            .iter()
            .chain(data.iter())
            .any(|(_, lease)| lease.active(t));
        self.records = data;
        self.versions = versions;
        self.publish(promote_at);
        Ok(())
    }
    // Publish all eligible accounts together before writing any migration shard.
    fn publish(&mut self, promote_at: Option<u64>) {
        if let Some(at) = promote_at {
            for page in &mut self.records.0 {
                for lease in Arc::make_mut(page).values_mut().filter(|r| r.active(at)) {
                    lease.require_recovery = true;
                }
            }
            self.display_dirty = true;
        }
        self.filter.update_view(&self.records, &self.error);
        self.filter.publish(&self.records);
    }
    pub async fn promote(&mut self, h: &HostClient, at: u64) -> Result<(), PluginFault> {
        self.publish(Some(at));
        for n in 0..SHARDS {
            if self.records.0[n]
                .values()
                .any(|r| r.require_recovery && r.active(at))
            {
                self.commit(h, n, vec![]).await?;
            }
        }
        Ok(())
    }
    async fn commit(
        &mut self,
        h: &HostClient,
        n: usize,
        updates: Vec<(String, Lease)>,
    ) -> Result<(), PluginFault> {
        let changes = self.commit_page(h, n, updates).await?;
        self.filter.update_view(&self.records, &self.error);
        self.filter.patch(changes);
        Ok(())
    }
    async fn commit_page(
        &mut self,
        h: &HostClient,
        n: usize,
        updates: Vec<(String, Lease)>,
    ) -> Result<Vec<(String, Option<u64>)>, PluginFault> {
        let mut page = (*self.records.0[n]).clone();
        let t = now();
        let mut changes: Vec<_> = updates
            .iter()
            .map(|(id, r)| (id.clone(), r.active(t).then_some(r.filter_until())))
            .collect();
        page.extend(updates);
        page.retain(|id, r| {
            let keep = t.saturating_sub(r.ended_at()) < HISTORY_MS;
            if !keep {
                changes.push((id.clone(), None));
            }
            keep
        });
        let version = host::state_put(h, "protection", &key(n), &page, self.versions[n]).await?;
        self.display_dirty |= changes
            .iter()
            .any(|(id, until)| self.active(id).map(Lease::filter_until) != *until);
        self.versions[n] = Some(version);
        self.records.0[n] = Arc::new(page);
        Ok(changes)
    }
    // 跳过到期的本轮复检，不计次数、不换代、不改变暂停期限。
    pub async fn skip_due(
        &mut self,
        h: &HostClient,
        ids: Vec<&str>,
        minutes: u32,
        at: u64,
    ) -> Result<(), PluginFault> {
        let next = at + u64::from(minutes) * 60_000;
        let mut pages: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for id in ids {
            if let Some(mut r) = self.active(id).filter(|r| r.next_check_at <= at).cloned() {
                r.next_check_at = next.min(r.filter_until());
                pages
                    .entry(bucket(id))
                    .or_default()
                    .push((id.to_owned(), r));
            }
        }
        for (n, updates) in pages {
            self.commit(h, n, updates).await?;
        }
        Ok(())
    }
    pub async fn release(
        &mut self,
        h: &HostClient,
        expected: BTreeMap<String, String>,
    ) -> Result<usize, PluginFault> {
        if expected.is_empty() || expected.len() > 500 {
            return Err(fault("每次请选择 1–500 个账户"));
        }
        let mut pages: BTreeMap<usize, Vec<_>> = BTreeMap::new();
        let t = now();
        let count = expected.len();
        for (id, generation) in expected {
            let mut r = self
                .active(&id)
                .filter(|r| r.last_job_id == generation)
                .ok_or_else(|| fault("保护记录已变化，请刷新后重试"))?
                .clone();
            r.released_at = Some(t);
            r.event(t, "manual");
            pages.entry(bucket(&id)).or_default().push((id, r));
        }
        // One publication for the batch, including the successful prefix if a
        // later CAS fails or the RPC future is cancelled mid-batch.
        let mut batch = Publication {
            store: self,
            changes: Vec::new(),
        };
        for (n, updates) in pages {
            let changes = batch.store.commit_page(h, n, updates).await?;
            batch.changes.extend(changes);
        }
        Ok(count)
    }
    pub async fn gc(&mut self, h: &HostClient) -> Result<(), PluginFault> {
        let t = now();
        let stale = self.records.0.iter().position(|shard| {
            shard
                .values()
                .any(|r| t.saturating_sub(r.ended_at()) >= HISTORY_MS)
        });
        if let Some(n) = stale {
            self.commit(h, n, vec![]).await?;
        }
        Ok(())
    }
    /// The completed job is persisted as pending first. Replaying a lost
    /// acknowledgement must not renew twice or resurrect an old cycle.
    pub async fn apply(
        &mut self,
        h: &HostClient,
        j: &Job,
        compatible: bool,
    ) -> Result<String, PluginFault> {
        let id = &j.account_id;
        let at = j.finished_at.unwrap_or(j.created_at);
        if let Some(r) = self.records.get(id).filter(|r| r.last_job_id == j.id) {
            return Ok(r
                .events
                .iter()
                .rev()
                .find(|e| e.action != "manual")
                .map_or("stale", |e| e.action.as_str())
                .into());
        }
        if !compatible {
            return Ok("stale".into());
        }
        let settings = &j.config.protection;
        let lease = if let Some(generation) = &j.protection_generation {
            let Some(old) = self.active(id).filter(|r| r.last_job_id == *generation) else {
                return Ok("stale".into());
            };
            if j.identity.as_ref().is_some_and(|i| !old.same_identity(i)) {
                return Ok("stale".into());
            }
            if j.attempts
                .last()
                .and_then(|a| a.diagnostics.as_ref())
                .is_some_and(|d| d.kind == "schedule_blocked")
            {
                self.skip_due(h, vec![id], settings.interval_minutes, at)
                    .await?;
                return Ok("cancelled".into());
            }
            let mut record = old.clone();
            record.check(j, settings, at);
            record
        } else {
            if !settings.enabled
                || j.status != "completed"
                || j.verdict != "degraded"
                || self.active(id).is_some()
                || self
                    .records
                    .get(id)
                    .is_some_and(|r| r.ended_at() > j.created_at)
            {
                return Ok("stale".into());
            }
            let Some(identity) = j.identity.as_ref() else {
                return Ok("stale".into());
            };
            let r = Lease::start(j, settings, at, identity);
            if !r.active(now()) {
                return Ok("stale".into());
            }
            r
        };
        let action = lease.events.last().unwrap().action.clone();
        self.commit(h, bucket(id), vec![(id.clone(), lease)])
            .await?;
        Ok(action)
    }
}

struct Publication<'a> {
    store: &'a mut Protection,
    changes: Vec<(String, Option<u64>)>,
}
impl Drop for Publication<'_> {
    fn drop(&mut self) {
        if !self.changes.is_empty() {
            self.store
                .filter
                .update_view(&self.store.records, &self.store.error);
            self.store.filter.patch(std::mem::take(&mut self.changes));
        }
    }
}
