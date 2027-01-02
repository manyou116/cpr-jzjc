use crate::accounts::{Cycle, Pages};
use crate::history::{self, History};
use crate::progress::Progress;

#[derive(Clone, Serialize, Deserialize)]
struct Intent {
    id: String,
    account_id: String,
    account_name: String,
    source: String,
    generation: Option<String>,
    created_at: u64,
    trigger: Option<TriggerSource>,
}

use crate::{
    banks::{self, Bank, Update},
    domain::*,
    engine::Engine,
    host::{self, ExecutionError, ExecutionResult, fault, now},
};
use gateway_plugin_sdk::{PluginFault, client::HostClient};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{Mutex, MutexGuard},
    task::JoinSet,
};

/// One runner owns queue order, but not the manager lock during model IO.
/// Only persisted job IDs survive an unlock. Management can prune/reorder
/// history or submit new work, so never carry a vector index across it.
pub struct Runner<'a> {
    owner: &'a Mutex<Manager>,
    guard: Option<MutexGuard<'a, Manager>>,
}
impl std::ops::Deref for Runner<'_> {
    type Target = Manager;
    fn deref(&self) -> &Manager {
        self.guard.as_deref().expect("queue lock")
    }
}
impl std::ops::DerefMut for Runner<'_> {
    fn deref_mut(&mut self) -> &mut Manager {
        self.guard.as_deref_mut().expect("queue lock")
    }
}
impl<'a> Runner<'a> {
    pub fn new(owner: &'a Mutex<Manager>, guard: MutexGuard<'a, Manager>) -> Self {
        Self {
            owner,
            guard: Some(guard),
        }
    }
    async fn unlocked<F: std::future::Future>(&mut self, f: F) -> F::Output {
        drop(self.guard.take());
        let out = f.await;
        self.guard = Some(self.owner.lock().await);
        out
    }
    fn index(&self, id: &str) -> Result<usize, PluginFault> {
        self.jobs
            .iter()
            .position(|(j, _)| j.id == id)
            .ok_or_else(|| fault("任务已移除"))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Control {
    pub config: Config,
    pub config_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mode_revision: Option<u64>,
    // Durable migration intent, replayed after a cancelled/partial multi-shard save.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    promote_at: Option<u64>,
    #[serde(default)]
    tiered_history: bool,
    pub job_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    inserting: Vec<Intent>,
    pub banks: Vec<Bank>,
    pub active_bank: String,
    pub previous_bank: Option<String>,
    pub pending_bank: Option<Bank>,
    pub update: Update,
    pub next_due: Option<u64>,
    pub schedule_error: Option<String>,
    pub last_schedule_at: Option<u64>,
    pub pending_schedule: Option<String>,
    /// Request-log records already considered by the automatic trigger.
    #[serde(default)]
    pub error_trigger_seen: Vec<String>,
    /// Poll window and last outcome of the request-log trigger.
    #[serde(default)]
    pub error_trigger: TriggerStatus,
}

/// Request-log trigger state shown on the accounts page. `since` is the
/// watermark of the last successful poll; the next poll re-reads a short
/// overlap because CPR may persist failures after their timestamps.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TriggerStatus {
    pub since: Option<u64>,
    pub checked_at: Option<u64>,
    pub error: Option<String>,
    pub matched_at: Option<u64>,
    pub matched_account: Option<String>,
    pub matched_code: Option<TriggerCode>,
    pub matched_total: u64,
}

/// Re-read window for late-persisted log entries.
const TRIGGER_OVERLAP_MS: u64 = 5 * 60 * 1000;
/// First poll after enabling, and the maximum catch-up after downtime.
const TRIGGER_LOOKBACK_MS: u64 = 15 * 60 * 1000;
const TRIGGER_MAX_LOOKBACK_MS: u64 = 60 * 60 * 1000;
const TRIGGER_SEEN_LIMIT: usize = 1024;
impl Default for Control {
    fn default() -> Self {
        let b = banks::builtin();
        Self {
            config: Config::default(),
            config_revision: 0,
            mode_revision: None,
            promote_at: None,
            tiered_history: true,
            job_ids: vec![],
            inserting: vec![],
            active_bank: b.hash.clone(),
            banks: vec![b],
            previous_bank: None,
            pending_bank: None,
            update: Update::default(),
            next_due: None,
            schedule_error: None,
            last_schedule_at: None,
            pending_schedule: None,
            error_trigger_seen: vec![],
            error_trigger: TriggerStatus::default(),
        }
    }
}
pub struct Manager {
    pub control: Control,
    pub accounts: Arc<Pages>,
    pub execution: Arc<Mutex<()>>,
    pub lanes: Arc<crate::lanes::Pool>,
    pub protection: crate::protection::Protection,
    version: Option<u64>,
    pub jobs: Vec<(Job, Option<u64>)>,
    history: History,
    dispatch: crate::fast::Dispatch,
    pub loaded: bool,
    reload_required: Arc<AtomicBool>,
    pub engine: Engine,
    pub progress: Arc<Progress>,
    deadline: Option<tokio::time::Instant>,
    request_window: std::time::Duration,
    last_job_source: Option<String>,
    /// Host instance ID, used to ignore this plugin's own probe failures.
    pub instance_id: String,
}
impl Manager {
    pub fn new(progress: Arc<Progress>) -> Self {
        Self {
            control: Control::default(),
            accounts: Default::default(),
            execution: Default::default(),
            lanes: Default::default(),
            protection: Default::default(),
            version: None,
            jobs: vec![],
            history: History::default(),
            dispatch: Default::default(),
            loaded: false,
            reload_required: Arc::new(AtomicBool::new(false)),
            engine: Engine::new(),
            progress,
            deadline: None,
            request_window: std::time::Duration::ZERO,
            last_job_source: None,
            instance_id: String::new(),
        }
    }
    /// Shared with the RPC layer so an interrupted maintenance callback can
    /// force a clean reload on the next management or maintenance call.
    pub fn reload_flag(&self) -> Arc<AtomicBool> {
        self.reload_required.clone()
    }
    pub async fn save(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        self.write_control(host).await?;
        self.progress.metadata(
            self.bank_status(),
            self.control.next_due,
            self.control.schedule_error.clone(),
        );
        self.progress.set_trigger(self.trigger_status());
        Ok(())
    }
    async fn write_control(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        match host::state_put(host, "control", "main", &self.control, self.version).await {
            Ok(v) => {
                self.version = Some(v);
                Ok(())
            }
            Err(e) => {
                self.loaded = false;
                Err(e)
            }
        }
    }
    async fn archive(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        self.jobs.retain(|(job, _)| {
            if history::immutable(job) {
                self.history.add(job);
                false
            } else {
                true
            }
        });
        self.history.flush(host).await
    }
    async fn save_job(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        self.persist_job(host, i).await?;
        if self.jobs[i].0.protection_action.as_deref() == Some("pending") {
            self.commit_protection(host, i).await?;
        }
        self.progress.update(&self.jobs[i].0);
        Ok(())
    }
    async fn commit_protection(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        let job = &self.jobs[i].0;
        // The editor revision is a CAS token, not a protection policy version.
        // Still fence mode toggles (even off -> on), identity changes and bank changes.
        let mut compatible = job.mode_revision == self.control.mode_revision
            && (job.protection_revision == Some(self.control.config_revision)
                || job.config.same_policy(&self.control.config))
            && job
                .bank_hash
                .as_ref()
                .is_none_or(|b| b == &self.control.active_bank);
        if compatible
            && job.status == "completed"
            && matches!(
                job.verdict.as_str(),
                "degraded" | "no_match" | "audio_accepted"
            )
        {
            compatible = job.identity.is_some() && self.check_identity(host, i).await.is_ok();
        }
        let action = match self
            .protection
            .apply(host, &self.jobs[i].0, compatible)
            .await
        {
            Ok(action) => action,
            Err(e) => {
                self.loaded = false;
                return Err(e);
            }
        };
        let j = &mut self.jobs[i].0;
        if let Some(r) = self
            .protection
            .records
            .get(&j.account_id)
            .filter(|r| r.last_job_id == j.id)
        {
            let p = &j.config.protection;
            j.protection_window = Some(ProtectionWindow {
                first_paused_at: r.first_paused_at,
                require_recovery: r.require_recovery,
                paused_until: r.paused_until,
                next_check_at: (action != "recovered"
                    && p.enabled
                    && p.auto_check
                    && r.active(r.next_check_at))
                .then_some(r.next_check_at),
            });
        }
        j.protection_action = Some(action);
        self.persist_job(host, i).await
    }
    async fn persist_job(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        let (j, v) = &mut self.jobs[i];
        match host::state_put(host, "jobs", &j.id, j, *v).await {
            Ok(version) => *v = Some(version),
            Err(error) => {
                self.loaded = false;
                return Err(error);
            }
        }
        Ok(())
    }
    async fn save_probe_job(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        let deadline = self.deadline.ok_or_else(|| fault("维护预算不可用"))?;
        match tokio::time::timeout_at(deadline, self.save_job(host, i)).await {
            Ok(result) => result,
            Err(_) => {
                // 写入可能已提交，必须重新读取 CAS 版本，不能重用内存中的未确认状态。
                self.loaded = false;
                Err(fault("结果保存超过维护预算，下次调度将重新读取已保存状态"))
            }
        }
    }
    pub async fn load(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        // A cancelled RPC future drops the tick without running its error path.
        // The RPC layer raises this flag so the next call re-reads persisted
        // state instead of trusting in-memory mutations that never reached the
        // host.
        if self.loaded && !self.reload_required.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        self.loaded = false;
        self.jobs.clear();
        self.dispatch = Default::default();
        if let Some(mut r) = host::state_get(host, "control", "main").await? {
            if let Some(config) = r.value.get_mut("config") {
                Config::strip_legacy_mode(config);
            }
            self.control =
                serde_json::from_value(r.value).map_err(|_| fault("插件状态格式错误"))?;
            self.version = Some(r.version);
        } else {
            self.control = Control::default();
            self.version = None;
        }
        self.protection.load(host, self.control.promote_at).await?;
        self.finish_promotion(host).await?;
        // retentionDays 已废弃（1.15 起按账户保留最近 N 条），仅归一化旧字段。
        self.control.config.retention_days = HISTORY_RETENTION_DAYS;
        // Upgrade the previous default once; preserve custom settings and subsequent edits.
        if !self.control.tiered_history {
            if self.control.config.retention_per_account == 10 {
                self.control.config.retention_per_account = DEFAULT_RETENTION_PER_ACCOUNT;
            }
            self.control.tiered_history = true;
        }
        self.history.load(host, &self.control.job_ids).await?;
        for id in self.control.job_ids.clone() {
            if self.history.items.contains_key(&id) {
                continue;
            }
            if let Some(r) = host::state_get(host, "jobs", &id).await? {
                let mut job =
                    Job::from_stored(r.value, now()).map_err(|_| fault("历史任务格式错误"))?;
                if job.active() && job.pending_probe && job.pending_outcome.is_none() {
                    job.finish(
                        "interrupted",
                        "inconclusive",
                        "上一次探针执行被中断，结果不确定；请重新检测",
                        now(),
                    );
                }
                if job.disable_state == "attempting" {
                    job.disable_state = "failed".into();
                    job.disable_error = Some("操作时插件中断，请检查宿主状态或重试".into());
                    job.action_message();
                }
                if job.group_state == "attempting" {
                    job.group_state = "failed".into();
                    job.group_error = Some("操作时插件中断，请检查宿主状态或重试".into());
                    job.action_message();
                }
                self.jobs.push((job, Some(r.version)));
            }
        }
        for i in 0..self.jobs.len() {
            if self.jobs[i].0.status == "interrupted"
                || self.jobs[i].0.protection_action.as_deref() == Some("pending")
                || self.jobs[i].0.disable_state == "cancelled"
                || self.jobs[i].0.group_state == "cancelled"
                || self.jobs[i].0.disable_state == "failed"
                || self.jobs[i].0.group_state == "failed"
            {
                self.save_job(host, i).await?;
            }
        }
        let live: BTreeSet<_> = self.jobs.iter().map(|(j, _)| j.id.as_str()).collect();
        self.control
            .job_ids
            .retain(|id| live.contains(id.as_str()) || self.history.items.contains_key(id));
        if !self.control.inserting.is_empty() {
            self.finish_batch(host).await?;
        }
        self.migrate_banks(host).await?;
        if let Some(p) = self.control.pending_bank.take()
            && !self.control.banks.iter().any(|b| b.hash == p.hash)
        {
            banks::remove(host, &p).await?;
        }
        self.control.pending_schedule = None;
        self.archive(host).await?;
        self.save(host).await?;
        self.progress.set_dispatch_limit(self.concurrency());
        self.progress.reset(
            self.summaries(),
            self.jobs
                .iter()
                .map(|(j, _)| (j.id.clone(), history::report(j))),
        );
        self.loaded = true;
        Ok(())
    }
    /// Drops fingerprint banks of the former ModelTrace engine: they cannot be scored by lm-detector. Active jobs that
    /// still reference one are ended, and model names that no longer exist are removed from the configuration.
    async fn migrate_banks(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        let builtin = banks::builtin();
        let stale: Vec<Bank> = self
            .control
            .banks
            .iter()
            .filter(|b| b.format != banks::FORMAT)
            .cloned()
            .collect();
        let missing_builtin = !self.control.banks.iter().any(|b| b.hash == builtin.hash);
        if stale.is_empty() && !missing_builtin {
            return Ok(());
        }
        // A bundled bank has no host chunks. A same-engine upgrade must not
        // leave its old metadata pointing at bytes no longer in the binary.
        if missing_builtin
            && stale.is_empty()
            && let Ok(old) = self.bank(&self.control.active_bank)
        {
            self.control.banks.insert(0, builtin.clone());
            self.control.update = Update::default();
            // Never override an explicitly downloaded bank or silently delete
            // user-selected models. Incompatible configs keep the old bytes.
            if old.chunks == 0 && old.hash == banks::previous_hash() {
                let ids = builtin
                    .models
                    .iter()
                    .map(|m| m.id.clone())
                    .collect::<Vec<_>>();
                match self.control.config.validate(&ids) {
                    Ok(()) => {
                        self.control.active_bank = builtin.hash;
                        if self.control.previous_bank.is_none() {
                            self.control.previous_bank = Some(old.hash);
                        }
                    }
                    Err(reason) => {
                        self.control.update.error = Some(format!(
                            "已保留旧内置库：{reason}。调整配置后可恢复新版内置库"
                        ))
                    }
                }
            }
            return Ok(());
        }
        for b in &stale {
            banks::remove(host, b).await?;
        }
        self.control.banks.retain(|b| b.format == banks::FORMAT);
        if missing_builtin {
            self.control.banks.insert(0, builtin.clone());
        }
        let known = |hash: &str, banks: &[Bank]| banks.iter().any(|b| b.hash == hash);
        if !known(&self.control.active_bank, &self.control.banks) {
            self.control.active_bank = builtin.hash.clone();
        }
        if self
            .control
            .previous_bank
            .as_ref()
            .is_some_and(|h| !known(h, &self.control.banks))
        {
            self.control.previous_bank = None;
        }
        if self
            .control
            .update
            .available
            .as_ref()
            .is_some_and(|b| b.format != banks::FORMAT)
        {
            self.control.update = Update::default();
        }
        let ids: Vec<String> = self
            .active_bank()
            .models
            .iter()
            .map(|m| m.id.clone())
            .collect();
        let cfg = &mut self.control.config;
        cfg.degraded_models.retain(|m| ids.contains(m));
        if cfg.degraded_models.is_empty() {
            cfg.degraded_models = Config::default()
                .degraded_models
                .into_iter()
                .filter(|m| ids.contains(m))
                .collect();
        }
        cfg.aliases.retain(|_, v| ids.contains(v));
        self.control.config_revision += 1;
        for i in 0..self.jobs.len() {
            let j = &mut self.jobs[i].0;
            if j.active()
                && j.bank_hash
                    .as_ref()
                    .is_some_and(|h| !known(h, &self.control.banks))
            {
                j.finish(
                    "interrupted",
                    "inconclusive",
                    "评分内核已升级为 lm-detector，请重新检测",
                    now(),
                );
                self.save_job(host, i).await?;
            }
        }
        Ok(())
    }
    /// Clears execution boundaries left behind by an RPC cancellation. A probe
    /// whose outcome was never collected is marked interrupted instead of
    /// remaining pending and being skipped forever; idempotent account actions
    /// return to pending so the next callback can verify and retry them.
    async fn recover_interrupted(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        let mut changed = vec![];
        for i in 0..self.jobs.len() {
            let j = &mut self.jobs[i].0;
            let mut dirty = false;
            if j.pending_probe && j.pending_outcome.is_none() {
                j.finish(
                    "interrupted",
                    "inconclusive",
                    "上一次探针执行被中断，结果不确定；请重新检测",
                    now(),
                );
                dirty = true;
            }
            if j.disable_state == "attempting" {
                j.disable_state = "pending".into();
                j.disable_error = None;
                dirty = true;
            }
            if j.group_state == "attempting" {
                j.group_state = "pending".into();
                j.group_error = None;
                dirty = true;
            }
            if dirty {
                j.action_message();
                changed.push(i);
            }
        }
        for i in changed {
            self.save_job(host, i).await?;
        }
        Ok(())
    }
    pub fn bank(&self, hash: &str) -> Result<Bank, PluginFault> {
        self.control
            .banks
            .iter()
            .find(|b| b.hash == hash)
            .cloned()
            .ok_or_else(|| fault("任务引用的指纹库不存在"))
    }
    pub fn active_bank(&self) -> Bank {
        self.control
            .banks
            .iter()
            .find(|b| b.hash == self.control.active_bank)
            .unwrap()
            .clone()
    }
    pub fn bank_status(&self) -> Value {
        json!({"active":self.active_bank(),"previous":self.control.previous_bank.as_ref().and_then(|h|self.control.banks.iter().find(|b|&b.hash==h)),"builtin":banks::builtin(),"update":self.control.update,"engineCommit":banks::engine_commit()})
    }
    pub fn summaries(&self) -> Vec<Value> {
        let live: BTreeMap<_, _> = self.jobs.iter().map(|(j, _)| (&j.id, j)).collect();
        self.control
            .job_ids
            .iter()
            .rev()
            .filter_map(|id| {
                live.get(id)
                    .map(|j| history::summary(j))
                    .or_else(|| self.history.items.get(id).map(|r| r.row.clone()))
            })
            .collect()
    }
    /// Decodes the job's bank into the in-process scoring cache (once per bank).
    async fn prepare_score(
        &mut self,
        host: &HostClient,
        i: usize,
    ) -> Result<Arc<crate::lmfpd::Detector>, PluginFault> {
        let bank = self.bank(self.jobs[i].0.bank_hash.as_ref().unwrap())?;
        if let Some(detector) = self.engine.cached(&bank.hash) {
            return Ok(detector);
        }
        let bytes = banks::read(host, &bank).await?;
        // Bank decompression must not occupy the same executor as the scheduler.
        let mut engine = std::mem::take(&mut self.engine);
        let (engine, result) = tokio::task::spawn_blocking(move || {
            let result = engine.load(&bank.hash, &bytes);
            (engine, result)
        })
        .await
        .map_err(|_| fault("指纹库加载线程异常"))?;
        self.engine = engine;
        result
    }
    async fn finish_promotion(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        if let Some(at) = self.control.promote_at {
            if let Err(e) = self.protection.promote(host, at).await {
                self.loaded = false;
                return Err(e);
            }
            self.control.promote_at = None;
            self.write_control(host).await?;
        }
        Ok(())
    }
    pub async fn set_config(
        &mut self,
        host: &HostClient,
        mut config: Config,
        revision: u64,
    ) -> Result<(), PluginFault> {
        if revision != self.control.config_revision {
            return Err(fault("配置已由其他页面更新，请刷新后重试"));
        }
        config.retention_days = HISTORY_RETENTION_DAYS;
        config
            .validate(
                &self
                    .active_bank()
                    .models
                    .iter()
                    .map(|m| m.id.clone())
                    .collect::<Vec<_>>(),
            )
            .map_err(fault)?;
        if !config.key_id.is_empty()
            && !host::keys(host)
                .await?
                .iter()
                .any(|k| k.id == config.key_id)
        {
            return Err(fault("所选Key不存在或已停用"));
        }
        Self::validate_target_group(host, &config, true).await?;
        if config.schedule.normalized() != self.control.config.schedule.normalized() {
            self.control.next_due = if config.schedule.enabled {
                Some(next_due(&config.schedule, now()))
            } else {
                None
            };
        }
        // Re-enabling starts from a fresh short window instead of replaying
        // errors logged while the trigger was off; disabling clears stale errors.
        match (
            self.control.config.trigger_error_codes.is_empty(),
            config.trigger_error_codes.is_empty(),
        ) {
            (true, false) => self.control.error_trigger.since = None,
            (false, true) => self.control.error_trigger.error = None,
            _ => {}
        }
        // Fence old automatic actions in the same CAS as the new configuration.
        // Do not rewrite jobs here: an in-flight probe owns its record version.
        self.control.config_revision += 1;
        if config.protection.enabled != self.control.config.protection.enabled {
            self.control.mode_revision = Some(self.control.config_revision);
        }
        if config.fast_mode != self.control.config.fast_mode
            || !config.same_policy(&self.control.config)
        {
            self.dispatch = Default::default();
        }
        if config.protection.enabled
            && config.protection.require_recovery
            && !(self.control.config.protection.enabled
                && self.control.config.protection.require_recovery)
        {
            self.control.promote_at = Some(now());
        }
        let shrink = config.retention_per_account < self.control.config.retention_per_account;
        self.control.config = config;
        self.progress.set_dispatch_limit(self.concurrency());
        self.save(host).await?;
        self.finish_promotion(host).await?;
        self.prune(host).await?;
        if shrink {
            // Trim already archived rows even when no full report needs evicting.
            let mut counts = BTreeMap::new();
            for brief in self.history.items.values() {
                *counts.entry(brief.account()).or_insert(0usize) += 1;
            }
            let limit = self.control.config.retention_per_account as usize;
            for (account, count) in counts {
                crate::timeline::append(host, account, vec![], limit.saturating_sub(count)).await?;
            }
        }
        Ok(())
    }
    pub async fn submit(
        &mut self,
        host: &HostClient,
        ids: Vec<String>,
        request: &str,
        source: &str,
    ) -> Result<Vec<String>, PluginFault> {
        self.enqueue(host, ids, request, source, &Cycle::default(), None)
            .await
    }
    async fn enqueue(
        &mut self,
        host: &HostClient,
        ids: Vec<String>,
        request: &str,
        source: &str,
        cycle: &Cycle,
        triggers: Option<&BTreeMap<String, (String, TriggerSource)>>,
    ) -> Result<Vec<String>, PluginFault> {
        if request.is_empty() || request.len() > 128 || ids.is_empty() || ids.len() > 500 {
            return Err(fault("提交ID无效，或账户数量不在1至500之间"));
        }
        let audio = source == "audio";
        if audio && ids.len() > 10 {
            return Err(fault("每批音频快检最多 10 个账户"));
        }
        let mut unique = BTreeSet::new();
        if ids.iter().any(|id| id.len() > 128 || !unique.insert(id)) {
            return Err(fault("账户ID重复或过长"));
        }
        let cfg = self.control.config.clone();
        cfg.validate(
            &self
                .active_bank()
                .models
                .iter()
                .map(|m| m.id.clone())
                .collect::<Vec<_>>(),
        )
        .map_err(fault)?;
        if cfg.key_id.is_empty() {
            return Err(fault("请先在参数配置页选择计量Key"));
        }
        if !audio && !cfg.protection.enabled && source != "recovery" && source != "recovery_auto" {
            Self::validate_target_group(host, &cfg, false).await?;
        }
        let rows = cycle.get(host, &self.accounts).await?;
        let known: BTreeSet<_> = self.control.job_ids.iter().map(String::as_str).collect();
        // Retry of a partially eligible batch must not add accounts that became idle later.
        if audio {
            let prior: Vec<_> = ids
                .iter()
                .map(|id| {
                    format!(
                        "j-{}",
                        &banks::hash(format!("audio:{request}:{id}").as_bytes())[..32]
                    )
                })
                .filter(|key| known.contains(key.as_str()))
                .collect();
            if !prior.is_empty() {
                return Ok(prior);
            }
        }
        let mut busy = BTreeSet::new();
        let mut by_source = BTreeSet::new();
        let mut audio_busy = BTreeSet::new();
        for (j, _) in &self.jobs {
            if j.active() || j.actions_pending() {
                busy.insert(j.account_id.as_str());
                if j.is_audio() && !j.global_audio {
                    audio_busy.insert(j.account_id.as_str());
                }
            }
            if j.active() || (j.source == "recovery" && j.actions_pending()) {
                by_source.insert((j.account_id.as_str(), j.source.as_str()));
            }
        }
        let legacy_sources: BTreeMap<_, _> = self
            .jobs
            .iter()
            .map(|(j, _)| (j.id.as_str(), j.source.as_str()))
            .collect();
        let mut selected = vec![];
        let automatic = source == "recovery_auto";
        let mut skipped = Vec::new();
        let input_source = source;
        for id in &ids {
            let trigger = triggers.and_then(|ts| ts.get(id));
            let log_request =
                trigger.map(|t| format!("request-log-{}", &banks::hash(t.0.as_bytes())[..32]));
            let request = log_request.as_deref().unwrap_or(request);
            let lease = self.protection.active(id);
            // Keep the original manual request idempotent even when its result
            // moved the account into or out of recovery between HTTP retries.
            if matches!(input_source, "manual" | "recovery") {
                let key = format!(
                    "j-{}",
                    &banks::hash(format!("{input_source}:{request}:{id}").as_bytes())[..32]
                );
                if known.contains(key.as_str()) {
                    selected.push((key, None));
                    continue;
                }
            }
            if audio_busy.contains(id.as_str())
                || audio && (lease.is_some() || busy.contains(id.as_str()))
            {
                continue;
            }
            let source = if lease.is_some() {
                if matches!(input_source, "schedule" | "error_code") {
                    continue;
                }
                "recovery"
            } else if automatic {
                continue;
            } else if input_source == "recovery" {
                return Err(fault("账号已不在暂停名单中"));
            } else {
                input_source
            };
            let id_source = if automatic { source } else { input_source };
            let legacy = format!(
                "j-{}",
                &banks::hash(format!("{request}:{id}").as_bytes())[..32]
            );
            // Preserve replay IDs from older releases while separating new
            // requests by source, even if a manual request uses a schedule ID.
            let existing = if legacy_sources.get(legacy.as_str()).copied() == Some(source)
                || self
                    .history
                    .items
                    .get(&legacy)
                    .is_some_and(|r| r.source() == source)
            {
                legacy
            } else {
                format!(
                    "j-{}",
                    &banks::hash(format!("{id_source}:{request}:{id}").as_bytes())[..32]
                )
            };
            if known.contains(existing.as_str()) {
                selected.push((existing, None));
                continue;
            }
            let Some(a) = rows.get(id) else {
                if automatic || audio {
                    continue;
                }
                return Err(fault(format!("账户已不存在：{id}")));
            };
            if a.schedule_blocked() {
                if automatic {
                    skipped.push(id.as_str());
                }
                continue;
            }
            if (automatic || audio) && (!a.supported || !a.enabled) {
                continue;
            }
            if !a.supported || !a.enabled {
                return Err(fault(format!("账户未启用或不支持检测：{}", a.name)));
            }
            if cfg.fast_mode && busy.contains(id.as_str()) {
                // Never create another probe for an account that already has work.
                // A manual request can follow the existing task; the original source owns it.
                if matches!(input_source, "manual" | "recovery")
                    && let Some((j, _)) = self
                        .jobs
                        .iter()
                        .find(|(j, _)| j.account_id == *id && j.active())
                {
                    selected.push((j.id.clone(), None));
                }
                continue;
            }
            if (cfg.protection.enabled || lease.is_some()) && busy.contains(id.as_str())
                || by_source.contains(&(id.as_str(), source))
                || by_source.contains(&(id.as_str(), "recovery"))
            {
                if matches!(source, "schedule" | "error_code") || automatic {
                    continue;
                }
                return Err(fault(format!("账户已有检测或处理任务：{}", a.name)));
            }
            selected.push((
                existing.clone(),
                Some(Intent {
                    id: existing,
                    account_id: a.id.clone(),
                    account_name: a
                        .email
                        .as_ref()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or(&a.name)
                        .clone(),
                    source: source.into(),
                    generation: lease.map(|r| r.last_job_id.clone()),
                    created_at: now(),
                    trigger: trigger.map(|t| t.1.clone()),
                }),
            ));
        }
        if !skipped.is_empty() {
            self.protection
                .skip_due(host, skipped, cfg.protection.interval_minutes, now())
                .await?;
        }
        // Reserve only genuinely new jobs. Keep all ids already returned by an
        // idempotent replay, even if they are otherwise due for retention cleanup.
        if selected.iter().any(|(_, op)| op.is_some()) {
            self.reserve_jobs(host, &selected).await?;
        }
        let mut submitted = Vec::with_capacity(selected.len());
        let mut chunk = Vec::new();
        let mut bytes = 0;
        let room = 248_000usize
            .saturating_sub(serde_json::to_vec(&self.control).unwrap().len() + selected.len() * 40);
        for (id, op) in selected {
            submitted.push(id);
            let Some(op) = op else { continue };
            let len = serde_json::to_vec(&op).unwrap().len() + 1;
            if len > room {
                return Err(fault("任务索引存储空间不足，请清理历史"));
            }
            if chunk.len() == 50 || bytes + len > room {
                self.submit_batch(host, std::mem::take(&mut chunk)).await?;
                bytes = 0;
            }
            bytes += len;
            chunk.push(op);
        }
        if !chunk.is_empty() {
            self.submit_batch(host, chunk).await?;
        }
        self.progress.wake_queue();
        Ok(submitted)
    }
    // A durable intent precedes the first job write. Replay only fills the
    // missing records and never starts a probe before publishing its index.
    async fn submit_batch(
        &mut self,
        host: &HostClient,
        chunk: Vec<Intent>,
    ) -> Result<(), PluginFault> {
        self.control.inserting = chunk;
        self.write_control(host).await?;
        let result = self.finish_batch(host).await;
        if result.is_err() {
            self.loaded = false;
        }
        result
    }
    // Admission and insertion must measure the very same serialized snapshot.
    fn queued_job(&self, cfg: &Config, intent: Intent) -> Job {
        let Intent {
            id,
            account_id,
            account_name,
            source,
            generation,
            created_at,
            trigger,
        } = intent;
        let mut task_config = cfg.clone();
        // Keep audio in the manual queue but use its own idempotency key and snapshot.
        let audio = source == "audio";
        if generation.is_some()
            && let Some(mode) = cfg.protection.recovery_mode
        {
            task_config.probe_mode = mode;
        }
        if audio || task_config.probe_mode == ProbeMode::Audio {
            task_config.probe_mode = ProbeMode::Audio;
            task_config.request_model = crate::audio::MODEL.into();
            task_config.reasoning_effort = "low".into();
            task_config.temperature = None;
            task_config.failure_retries = 0;
            task_config.confirmation_rounds = 1;
            task_config.challenges_per_round = 1;
            task_config.protection.enabled &= !audio;
        }
        // Even after protection is switched off, an outstanding lease may
        // be checked manually. Never run legacy host mutations on recovery.
        if generation.is_some() || audio {
            task_config.auto_disable = false;
            task_config.auto_move_group = false;
            task_config.request_rejected_action = RequestRejectedAction::Continue;
            task_config.trigger_pending_group_id.clear();
            task_config.trigger_auto_restore = false;
            if !cfg.protection.enabled {
                task_config.protection.renew = false;
            }
        }
        Job {
            global_audio: !audio
                && cfg.probe_mode == ProbeMode::Audio
                && task_config.probe_mode == ProbeMode::Audio,
            cached_at: None,
            id,
            account_id,
            account_name,
            source: if audio { "manual".into() } else { source },
            status: "queued".into(),
            verdict: String::new(),
            message: trigger.as_ref().map_or_else(
                || "等待检测".into(),
                |t| format!("请求日志出现 {}，已自动排队检测", t.code),
            ),
            created_at,
            finished_at: None,
            next_at: 0,
            protection_revision: (task_config.protection.enabled || generation.is_some())
                .then_some(self.control.config_revision),
            mode_revision: self.control.mode_revision,
            protection_generation: generation,
            protection_action: None,
            protection_window: None,
            config: task_config,
            bank_hash: None,
            bank_commit: None,
            engine_commit: banks::engine_commit(),
            identity: None,
            rounds: vec![],
            samples: vec![],
            challenges: vec![],
            attempts: vec![],
            round_attempts: 0,
            consecutive: 0,
            low_retries_used: 0,
            pending_probe: false,
            pending_outcome: None,
            disable_state: "none".into(),
            disable_error: None,
            group_state: "none".into(),
            group_error: None,
            trigger_group_verified: false,
            trigger,
        }
    }
    async fn finish_batch(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        let cfg = self.control.config.clone();
        let first = self.jobs.len();
        for intent in self.control.inserting.clone() {
            let job = self.queued_job(&cfg, intent);
            let id = job.id.clone();
            // A deterministic key makes replay after an interrupted submission idempotent.
            let old = host::state_get(host, "jobs", &id).await?;
            if let Some(old) = old {
                let j =
                    Job::from_stored(old.value, now()).map_err(|_| fault("已有提交记录损坏"))?;
                self.jobs.push((j, Some(old.version)));
            } else {
                let version = host::state_put(host, "jobs", &id, &job, None).await?;
                self.jobs.push((job, Some(version)));
            }
            self.control.job_ids.push(id);
        }
        self.control.inserting.clear();
        self.write_control(host).await?;
        if self.loaded {
            for i in first..self.jobs.len() {
                self.progress.update(&self.jobs[i].0);
            }
        }
        Ok(())
    }
    pub async fn cancel(
        &mut self,
        host: &HostClient,
        id: Option<&str>,
        source: Option<&str>,
    ) -> Result<(), PluginFault> {
        for i in 0..self.jobs.len() {
            if self.jobs[i].0.active()
                && !self.jobs[i].0.pending_probe
                && id.is_none_or(|id| id == self.jobs[i].0.id)
                && source.is_none_or(|source| source == self.jobs[i].0.source)
            {
                self.jobs[i]
                    .0
                    .finish("cancelled", "inconclusive", "管理员取消检测", now());
                self.save_job(host, i).await?;
            }
        }
        Ok(())
    }
    pub async fn delete_job(&mut self, host: &HostClient, id: &str) -> Result<(), PluginFault> {
        if !self.control.job_ids.iter().any(|v| v == id) {
            return Err(fault("任务不存在"));
        }
        let result = self.delete_jobs(host, &[id.to_owned()]).await?;
        if result["deleted"] != 1 {
            return Err(fault("请先取消活动检测，或等待调度与移组操作结束"));
        }
        Ok(())
    }
    pub async fn delete_jobs(
        &mut self,
        host: &HostClient,
        ids: &[String],
    ) -> Result<Value, PluginFault> {
        let wanted: BTreeSet<_> = ids.iter().collect();
        let protected: BTreeSet<_> = self
            .jobs
            .iter()
            .filter(|(j, _)| j.active() || j.actions_pending())
            .map(|(j, _)| &j.id)
            .collect();
        let mut skipped = 0;
        let mut deleted = BTreeSet::new();
        for id in &self.control.job_ids {
            if wanted.contains(id) {
                if protected.contains(id) {
                    skipped += 1;
                } else {
                    deleted.insert(id.clone());
                }
            }
        }
        if !deleted.is_empty() {
            self.remove_jobs(host, &deleted).await?;
        }
        Ok(json!({"deleted":deleted.len(),"skipped":skipped}))
    }
    async fn remove_jobs(
        &mut self,
        host: &HostClient,
        removed: &BTreeSet<String>,
    ) -> Result<(), PluginFault> {
        // Evict the index before retiring a key. An interrupted removal can
        // always rebuild the summary from its still-indexed original job.
        for id in removed {
            self.history.remove(id);
        }
        // Keep the durable list until the actual records have been retired.
        // On interruption load() drops missing keys and reindexes survivors.
        // The opposite order leaks unindexed records against the host quota.
        if let Err(e) = self.history.flush(host).await {
            self.loaded = false;
            return Err(e);
        }
        for id in removed {
            if let Err(e) = host::state_delete(host, "jobs", id).await {
                self.loaded = false;
                return Err(e);
            }
        }
        self.control.job_ids.retain(|id| !removed.contains(id));
        self.write_control(host).await?;
        self.jobs.retain(|(j, _)| !removed.contains(&j.id));
        self.progress.remove(removed);
        Ok(())
    }
    pub async fn timeline(
        &self,
        host: &HostClient,
        account: &str,
    ) -> Result<Vec<Value>, PluginFault> {
        let mut rows: Vec<_> = self
            .history
            .items
            .values()
            .filter(|b| b.account() == account)
            .map(|b| b.row.clone())
            .collect();
        rows.extend(
            self.jobs
                .iter()
                .filter(|(j, _)| j.account_id == account && !j.active())
                .map(|(j, _)| history::summary(j)),
        );
        crate::timeline::read(
            host,
            account,
            rows,
            self.control.config.retention_per_account as usize,
        )
        .await
    }
    async fn prune(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        self.reserve_jobs(host, &[]).await
    }
    async fn reserve_jobs(
        &mut self,
        host: &HostClient,
        selected: &[(String, Option<Intent>)],
    ) -> Result<(), PluginFault> {
        const LIMIT: usize = 2000;
        // Leave 4 MiB of the host's 16 MiB for live challenge data and receipts.
        const WATERMARK: usize = 12 * 1024 * 1024;
        let mut incoming = 0usize;
        let mut pending_bytes = 0usize;
        let mut replay = BTreeSet::new();
        for (id, intent) in selected {
            if let Some(intent) = intent {
                let j = self.queued_job(&self.control.config, intent.clone());
                let size = serde_json::to_vec(&j).unwrap().len();
                if size > 250_000 {
                    return Err(fault("单条任务超过存储上限，请缩减配置"));
                }
                incoming += 1;
                pending_bytes += size;
            } else {
                replay.insert(id);
            }
        }
        let limit = self.control.config.retention_per_account.clamp(1, 100) as usize;
        let keep = limit.min(3);
        let live: BTreeMap<_, _> = self.jobs.iter().map(|(j, _)| (&j.id, j)).collect();
        let mut order: Vec<_> = self
            .control
            .job_ids
            .iter()
            .filter_map(|id| {
                if let Some(j) = live.get(id) {
                    Some((
                        id,
                        &*j.account_id,
                        j.created_at,
                        serde_json::to_vec(j).unwrap().len(),
                        !history::immutable(j),
                    ))
                } else {
                    self.history
                        .items
                        .get(id)
                        .map(|r| (id, r.account(), r.created(), r.bytes, false))
                }
            })
            .collect();
        order.sort_by_key(|x| std::cmp::Reverse(x.2));
        let mut seen = BTreeMap::new();
        let mut removed = BTreeSet::new();
        let mut candidates = Vec::new();
        let mut bytes = pending_bytes;
        for &(id, account, _, size, protected) in &order {
            if protected {
                bytes += size;
                continue;
            }
            let n = seen.entry(account).or_insert(0);
            *n += 1;
            if !replay.contains(id) {
                if *n > keep {
                    removed.insert(id.clone());
                    continue;
                }
                candidates.push((id, size, *n == 1));
            }
            bytes += size;
        }
        let mut count = self.control.job_ids.len() + incoming - removed.len();
        // Oldest first, preferring accounts with more than one record. Only
        // consider singletons if duplicates cannot satisfy the whole batch.
        for last in [false, true] {
            for &(id, size, latest) in candidates.iter().rev() {
                if count <= LIMIT && bytes <= WATERMARK {
                    break;
                }
                if last != latest {
                    continue;
                }
                removed.insert(id.clone());
                count -= 1;
                bytes = bytes.saturating_sub(size);
            }
        }
        // Never partially prune a batch that cannot fit even after reclamation.
        if incoming > 0 && (count > LIMIT || bytes > WATERMARK) {
            return Err(fault(format!(
                "本批新增 {incoming} 条，活动任务或待处理记录占用过多空间，请等待队列完成或减小批次（上限 {LIMIT} 条）"
            )));
        }
        if !removed.is_empty() {
            // Write compact rows first. On interrupted deletion a retry merges by job ID.
            // Explicit user deletion never passes through this path.
            let mut batches: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
            for id in &removed {
                if let Some(b) = self.history.items.get(id) {
                    batches.entry(b.account()).or_default().push(b.row.clone());
                } else if let Some(j) = live.get(id) {
                    batches
                        .entry(&j.account_id)
                        .or_default()
                        .push(history::summary(j));
                } else {
                    return Err(fault("找不到待归档的报告"));
                }
            }
            for (account, rows) in batches {
                let remaining = seen[account] - rows.len();
                crate::timeline::append(host, account, rows, limit.saturating_sub(remaining))
                    .await?;
            }
            self.remove_jobs(host, &removed).await?;
        }
        Ok(())
    }
    async fn gc_banks(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        let builtin = banks::builtin().hash;
        let mut keep = BTreeSet::from([builtin, self.control.active_bank.clone()]);
        if let Some(p) = &self.control.previous_bank {
            keep.insert(p.clone());
        }
        for (j, _) in &self.jobs {
            if j.active()
                && let Some(h) = &j.bank_hash
            {
                keep.insert(h.clone());
            }
        }
        // Delete data before metadata: cleanup is safe to retry while holding the controller lock.
        let obsolete: Vec<_> = self
            .control
            .banks
            .iter()
            .filter(|b| !keep.contains(&b.hash))
            .cloned()
            .collect();
        if obsolete.is_empty() {
            return Ok(());
        }
        for b in obsolete {
            banks::remove(host, &b).await?;
            self.control.banks.retain(|v| v.hash != b.hash);
        }
        self.save(host).await
    }
    pub async fn check_update(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        self.control.update.last_attempt_at = Some(now());
        self.save(host).await?;
        let mirror = self.control.config.mirror_prefix.clone();
        let result = tokio::time::timeout(std::time::Duration::from_secs(24), async {
            let data = banks::download(host, &mirror, None).await?;
            banks::inspect_download(data).await
        })
        .await
        .unwrap_or_else(|_| Err(fault("更新检查超过24秒，当前指纹库保持可用")));
        match result {
            Ok(bank) => {
                let current = self.active_bank();
                // A CDN fallback can lag the primary by several releases. Do not
                // advertise it as a forward update over a newer built-in copy.
                if let (Ok(remote), Ok(active)) = (
                    chrono::DateTime::parse_from_rfc3339(&bank.built_at),
                    chrono::DateTime::parse_from_rfc3339(&current.built_at),
                ) && remote < active
                {
                    self.control.update.available = None;
                    self.control.update.added.clear();
                    self.control.update.removed.clear();
                    self.control.update.error =
                        Some("数据源版本早于当前指纹库，已保留当前版本，请稍后重试".into());
                    return self.save(host).await;
                }
                self.control.update.added = bank
                    .models
                    .iter()
                    .filter(|m| !current.models.iter().any(|n| n.id == m.id))
                    .map(|m| m.id.clone())
                    .collect();
                self.control.update.removed = current
                    .models
                    .iter()
                    .filter(|m| !bank.models.iter().any(|n| n.id == m.id))
                    .map(|m| m.id.clone())
                    .collect();
                self.control.update.available = if bank.commit != current.commit {
                    Some(bank)
                } else {
                    None
                };
                self.control.update.checked_at = Some(now());
                self.control.update.error = None;
            }
            Err(e) => {
                self.control.update.error = Some(e.message);
                self.control.update.available = None;
            }
        }
        self.save(host).await
    }
    pub async fn apply_update(&mut self, host: &HostClient) -> Result<(), PluginFault> {
        let candidate = self
            .control
            .update
            .available
            .clone()
            .ok_or_else(|| fault("请先检查更新，没有待应用版本"))?;
        self.gc_banks(host).await?;
        let new_bank = !self.control.banks.iter().any(|b| b.hash == candidate.hash);
        let stored = self.control.banks.iter().filter(|b| b.chunks > 0).count();
        let replace_previous = new_bank && stored >= banks::MAX_STORED_BANKS;
        if replace_previous {
            let can_release = self.control.previous_bank.as_ref().is_some_and(|p| {
                self.control
                    .banks
                    .iter()
                    .any(|b| &b.hash == p && b.chunks > 0)
                    && !self
                        .jobs
                        .iter()
                        .any(|(j, _)| j.active() && j.bank_hash.as_ref() == Some(p))
            });
            if !can_release {
                return Err(fault("旧任务仍引用指纹库，待任务完成后再应用更新"));
            }
        }
        let mirror = self.control.config.mirror_prefix.clone();
        let data = tokio::time::timeout(
            std::time::Duration::from_secs(24),
            banks::download(host, &mirror, Some(&candidate.commit)),
        )
        .await
        .map_err(|_| fault("指纹库下载超时"))??;
        if banks::hash(&data) != candidate.hash {
            return Err(fault("下载内容与检查时摘要不一致，请重新检查"));
        }
        let mut bank = candidate;
        self.control
            .config
            .validate(&bank.models.iter().map(|m| m.id.clone()).collect::<Vec<_>>())
            .map_err(fault)?;
        if new_bank {
            // Re-check the exact bytes against the stored candidate and verify
            // the size before discarding a previous online copy.
            let (checked, chunks) = banks::prepare_update(data).await?;
            bank = checked;
            // Only discard a rollback copy once we know the replacement fits.
            if replace_previous {
                self.control.previous_bank = None;
                self.gc_banks(host).await?;
            }
            bank.chunks = chunks.len();
            self.control.pending_bank = Some(bank.clone());
            self.save(host).await?;
            banks::persist(host, &bank, &chunks).await?;
            self.control.banks.push(bank.clone());
        }
        self.control.previous_bank = Some(self.control.active_bank.clone());
        self.control.active_bank = bank.hash;
        self.dispatch = Default::default();
        self.control.pending_bank = None;
        self.control.update.available = None;
        self.control.update.error = None;
        self.save(host).await?;
        self.gc_banks(host).await
    }
    pub async fn switch_bank(
        &mut self,
        host: &HostClient,
        builtin: bool,
    ) -> Result<(), PluginFault> {
        let target = if builtin {
            banks::builtin().hash
        } else {
            self.control
                .previous_bank
                .clone()
                .ok_or_else(|| fault("没有可回退的指纹库"))?
        };
        let bank = self.bank(&target)?;
        self.control
            .config
            .validate(&bank.models.iter().map(|m| m.id.clone()).collect::<Vec<_>>())
            .map_err(fault)?;
        let data = banks::read(host, &bank).await?;
        banks::inspect_download(data).await?;
        if target != self.control.active_bank {
            self.control.update = Update::default();
            self.control.previous_bank = Some(self.control.active_bank.clone());
            self.control.active_bank = target;
            self.dispatch = Default::default();
            self.save(host).await?;
        }
        Ok(())
    }
    async fn check_identity(&self, host: &HostClient, i: usize) -> Result<Identity, PluginFault> {
        let j = &self.jobs[i].0;
        let a = host::runtime(host, &j.account_id).await?;
        if a.account_id != j.account_id || a.provider_id != "openai" || !a.enabled {
            return Err(fault("账户不存在、已停用或提供方已变化"));
        }
        let ident = host::identity(&a);
        if let Some(expected) = &j.identity
            && serde_json::to_value(expected).unwrap() != serde_json::to_value(&ident).unwrap()
        {
            return Err(fault("账户身份已变化，本次检测已终止"));
        }
        Ok(ident)
    }
    async fn validate_target_group(
        host: &HostClient,
        config: &Config,
        include_trigger: bool,
    ) -> Result<(), PluginFault> {
        let check_pending = include_trigger && !config.trigger_pending_group_id.is_empty();
        if !check_pending && config.target_group_id.is_empty() && config.normal_group_id.is_empty()
        {
            return Ok(());
        }
        let groups = host::groups(host).await?;
        if check_pending
            && !groups
                .iter()
                .any(|g| g.id == config.trigger_pending_group_id)
        {
            return Err(fault("待测试分组不存在，请重新选择"));
        }
        if !config.target_group_id.is_empty()
            && !groups.iter().any(|g| g.id == config.target_group_id)
        {
            return Err(fault("降智目标分组不存在，请重新选择"));
        }
        if !config.normal_group_id.is_empty()
            && !groups.iter().any(|g| g.id == config.normal_group_id)
        {
            return Err(fault("正常分组不存在，请重新选择"));
        }
        Ok(())
    }
    /// A manual move is independent of the two configured automation targets.
    /// The manager lock prevents a new probe/action starting during the write.
    pub async fn move_selected_accounts(
        &self,
        host: &HostClient,
        ids: &[String],
        group: &str,
    ) -> Result<Value, PluginFault> {
        let valid_id = |s: &str| {
            !s.is_empty()
                && s.len() <= 128
                && !s.chars().any(|c| c.is_whitespace() || c.is_control())
        };
        if !(1..=1000).contains(&ids.len())
            || ids.iter().any(|id| !valid_id(id))
            || ids.iter().collect::<BTreeSet<_>>().len() != ids.len()
        {
            return Err(fault("请选择 1–1000 个有效且不重复的账户"));
        }
        if !valid_id(group) || !host::groups(host).await?.iter().any(|g| g.id == group) {
            return Err(fault("目标分组不存在，请重新选择"));
        }
        let busy: BTreeSet<_> = self
            .jobs
            .iter()
            .filter(|(j, _)| j.active() || j.actions_pending())
            .map(|(j, _)| &j.account_id)
            .collect();
        let at_target = |a: &Account| a.groups.len() == 1 && a.groups[0].id == group;
        let mut pending = Vec::new();
        let mut unchanged = Vec::new();
        let mut skipped = Vec::new();
        let before = Cycle::default();
        let directory = before.get(host, &self.accounts).await?;
        for id in ids {
            match directory.get(id) {
                Some(a) if a.enabled && a.supported && !busy.contains(id) => {
                    if at_target(a) {
                        unchanged.push(id)
                    } else {
                        pending.push(id)
                    }
                }
                _ => skipped.push(id),
            }
        }
        let mut moved = Vec::new();
        let mut unverified = Vec::new();
        if !pending.is_empty() {
            host::admin(
                host,
                "POST",
                "/api/admin/accounts/batch-update",
                Some(json!({"accountIds":pending,"groupIds":[group]})),
            )
            .await?;
            // Never verify against an in-flight read started before the mutation.
            // Read pages rather than making one detail RPC per selected account.
            let after = Cycle::default();
            let fresh = after.get(host, &Pages::default()).await;
            for id in pending {
                if fresh
                    .as_ref()
                    .is_ok_and(|d| d.get(id).is_some_and(at_target))
                {
                    moved.push(id);
                } else {
                    unverified.push(id);
                }
            }
        }
        Ok(json!({"moved":moved,"unchanged":unchanged,"skipped":skipped,"unverified":unverified}))
    }

    /// Replaces account group memberships without changing scheduling.
    pub async fn move_account_group(
        &mut self,
        host: &HostClient,
        account_id: &str,
        to_degraded: bool,
    ) -> Result<bool, PluginFault> {
        let config = &self.control.config;
        let (group, label) = if to_degraded {
            (&config.target_group_id, "降智目标分组")
        } else {
            (&config.normal_group_id, "正常分组")
        };
        if group.is_empty() {
            return Err(fault(format!("请先在参数配置中选择{label}")));
        }
        if self
            .jobs
            .iter()
            .any(|(j, _)| j.account_id == account_id && (j.active() || j.actions_pending()))
        {
            return Err(fault("该账户正在检测或处理中，请稍后再移组"));
        }
        let a = host::runtime(host, account_id).await?;
        if a.account_id != account_id || a.provider_id != "openai" {
            return Err(fault("账户不存在或提供方不受支持"));
        }
        Self::replace_group(host, account_id, group, label).await
    }
    async fn replace_group(
        host: &HostClient,
        account_id: &str,
        group: &str,
        label: &str,
    ) -> Result<bool, PluginFault> {
        let target = [group];
        if host::account_groups(host, account_id).await? == target {
            return Ok(false);
        }
        if !host::groups(host).await?.iter().any(|g| g.id == *group) {
            return Err(fault(format!("{label}不存在，请重新选择")));
        }
        host::admin(
            host,
            "POST",
            "/api/admin/accounts/batch-update",
            Some(json!({"accountIds":[account_id],"groupIds":target})),
        )
        .await?;
        if host::account_groups(host, account_id).await? != target {
            return Err(fault(format!("移入{label}后校验未通过")));
        }
        Ok(true)
    }
    // Disabled accounts remain eligible for moving: both actions can be enabled.
    async fn action_account(host: &HostClient, job: &Job) -> Result<bool, PluginFault> {
        let a = host::runtime(host, &job.account_id).await?;
        if a.account_id != job.account_id
            || a.provider_id != "openai"
            || job.identity.as_ref().is_none_or(|id| {
                serde_json::to_value(id).unwrap()
                    != serde_json::to_value(host::identity(&a)).unwrap()
            })
        {
            return Err(fault("账户身份已变化，调度操作已终止"));
        }
        Ok(a.enabled)
    }
    // Called only for automatic actions while holding the manager lock. A
    // switch back to the original mode must not revive an earlier action.
    async fn retire_old_actions(
        &mut self,
        host: &HostClient,
        i: usize,
    ) -> Result<bool, PluginFault> {
        let job = &mut self.jobs[i].0;
        if job.mode_revision == self.control.mode_revision {
            return Ok(false);
        }
        for state in [&mut job.disable_state, &mut job.group_state] {
            if state == "pending" {
                *state = "cancelled".into();
            }
        }
        job.action_message();
        job.message
            .push_str("。临时暂停模式已切换，跳过旧模式下待执行的账户操作");
        self.save_job(host, i).await?;
        Ok(true)
    }
    pub async fn disable(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        self.disable_before(host, i, None).await
    }
    async fn disable_before(
        &mut self,
        host: &HostClient,
        i: usize,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), PluginFault> {
        if self.control.config.protection.enabled
            || self.protection.active(&self.jobs[i].0.account_id).is_some()
        {
            return Err(fault("临时保护模式不执行系统停用"));
        }
        if !self.jobs[i].0.can_disable() {
            return Err(fault("任务未满足已配置的关闭调度条件"));
        }
        self.jobs[i].0.disable_state = "attempting".into();
        self.jobs[i].0.disable_error = None;
        self.jobs[i].0.action_message();
        self.save_job(host, i).await?;
        let action = async {
            let j = &self.jobs[i].0;
            if Self::action_account(host, j).await? {
                host::admin(
                    host,
                    "POST",
                    "/api/admin/accounts/batch-update",
                    Some(json!({"accountIds":[j.account_id],"enabled":false})),
                )
                .await?;
            }
            if Self::action_account(host, j).await? {
                return Err(fault("账户关闭调度后校验未通过"));
            }
            Ok(())
        };
        let result = match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, action).await {
                Ok(result) => result,
                Err(_) => {
                    // Disabling is idempotent; defer to the next callback
                    // instead of surfacing a false failure when the budget
                    // was already exhausted.
                    self.jobs[i].0.disable_state = "pending".into();
                    self.jobs[i].0.disable_error = None;
                    self.jobs[i].0.action_message();
                    return self.save_job(host, i).await;
                }
            },
            None => action.await,
        };
        match result {
            Ok(()) => self.jobs[i].0.disable_state = "disabled".into(),
            Err(e) => {
                self.jobs[i].0.disable_state = "failed".into();
                self.jobs[i].0.disable_error = Some(e.message);
            }
        }
        self.jobs[i].0.action_message();
        self.save_job(host, i).await
    }
    pub async fn move_group(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        self.move_group_before(host, i, None).await
    }
    async fn move_group_before(
        &mut self,
        host: &HostClient,
        i: usize,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(), PluginFault> {
        let job = &self.jobs[i].0;
        if self.control.config.protection.enabled
            || self.protection.active(&job.account_id).is_some()
        {
            return Err(fault("临时保护模式不执行自动移组"));
        }
        let restore = job.should_restore_group();
        if !restore && (job.verdict != "degraded" || !job.config.auto_move_group) {
            return Err(fault("任务未满足已配置的移组条件"));
        }
        self.jobs[i].0.group_state = "attempting".into();
        self.jobs[i].0.group_error = None;
        self.jobs[i].0.action_message();
        self.save_job(host, i).await?;
        let action = async {
            let j = &self.jobs[i].0;
            if restore {
                // A retry must never release an account isolated by a newer check.
                if self
                    .history
                    .items
                    .values()
                    .any(|r| r.account() == j.account_id && r.created() >= j.created_at)
                    || self.jobs.iter().any(|(other, _)| {
                        other.account_id == j.account_id
                            && other.id != j.id
                            && other.created_at >= j.created_at
                    })
                {
                    return Err(fault("账户已有更新的检测任务，请核对结果后手动移回"));
                }
                Self::action_account(host, j).await?;
            }
            let target = [if restore {
                &j.config.normal_group_id
            } else {
                &j.config.target_group_id
            }
            .as_str()];
            // Re-detection of an account that already sits in the target group
            // is a no-op. Check membership first so a late callback does not
            // spend its remaining budget on redundant identity/update calls.
            let current = host::account_groups(host, &j.account_id).await?;
            if current == target {
                return Ok(());
            }
            if restore {
                if current != [j.config.trigger_pending_group_id.as_str()] {
                    return Err(fault("账户分组已变化，已停止自动移回"));
                }
                if !host::groups(host)
                    .await?
                    .iter()
                    .any(|g| g.id == j.config.normal_group_id)
                {
                    return Err(fault("正常分组不存在，请重新选择"));
                }
            } else {
                Self::validate_target_group(host, &j.config, false).await?;
                Self::action_account(host, j).await?;
            }
            // Replace memberships without changing enabled or other account settings.
            host::admin(
                host,
                "POST",
                "/api/admin/accounts/batch-update",
                Some(json!({"accountIds":[j.account_id],"groupIds":target})),
            )
            .await?;
            Self::action_account(host, j).await?;
            if host::account_groups(host, &j.account_id).await? != target {
                return Err(fault("账户移组后校验未通过"));
            }
            Ok(())
        };
        let result = match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, action).await {
                Ok(result) => result,
                Err(_) => {
                    // The update is idempotent and membership is re-read on
                    // retry. Keep the action pending rather than reporting a
                    // failure when this callback simply ran out of budget.
                    self.jobs[i].0.group_state = "pending".into();
                    self.jobs[i].0.group_error = None;
                    self.jobs[i].0.action_message();
                    return self.save_job(host, i).await;
                }
            },
            None => action.await,
        };
        match result {
            Ok(()) => self.jobs[i].0.group_state = "moved".into(),
            Err(e) => {
                self.jobs[i].0.group_state = "failed".into();
                self.jobs[i].0.group_error = Some(e.message);
            }
        }
        self.jobs[i].0.action_message();
        self.save_job(host, i).await
    }
    async fn prepare_trigger_group(
        &mut self,
        host: &HostClient,
        i: usize,
    ) -> Result<(), PluginFault> {
        let deadline = self.deadline.unwrap() - Duration::from_millis(500);
        let action = async {
            let identity = self.check_identity(host, i).await?;
            if self.jobs[i].0.identity.is_none() {
                let j = &mut self.jobs[i].0;
                j.identity = Some(identity);
                j.message = "检测前正在移入待测试分组".into();
                self.save_job(host, i).await?;
            }
            let j = &self.jobs[i].0;
            Self::replace_group(
                host,
                &j.account_id,
                &j.config.trigger_pending_group_id,
                "待测试分组",
            )
            .await?;
            self.check_identity(host, i).await
        };
        match tokio::time::timeout_at(deadline, action).await {
            // A state write or membership change may have committed.
            Err(_) => {
                self.loaded = false;
                return Err(fault("检测前移组超时，下次调度将重新核验"));
            }
            Ok(Err(e)) if !self.loaded => return Err(e),
            Ok(Err(e)) => self.jobs[i].0.finish(
                "failed",
                "inconclusive",
                format!("检测前移组失败，已停止检测：{}", e.message),
                now(),
            ),
            Ok(Ok(_)) => {
                let j = &mut self.jobs[i].0;
                j.trigger_group_verified = true;
                j.message = "已移入待测试分组，等待检测".into();
            }
        }
        self.save_job(host, i).await
    }
    pub fn has_due_jobs(&self) -> bool {
        let at = now();
        self.jobs.iter().any(|(j, _)| j.active() && j.next_at <= at)
    }

    async fn schedule_recovery(
        &mut self,
        host: &HostClient,
        cycle: &Cycle,
    ) -> Result<(), PluginFault> {
        let cfg = &self.control.config.protection;
        if !cfg.enabled || !cfg.auto_check {
            return Ok(());
        }
        let at = now();
        let busy: BTreeSet<_> = self
            .jobs
            .iter()
            .filter(|(j, _)| j.active() || j.actions_pending())
            .map(|(j, _)| &j.account_id)
            .collect();
        let mut due: Vec<_> = self
            .protection
            .records
            .iter()
            .filter(|(id, r)| r.active(at) && r.next_check_at <= at && !busy.contains(id))
            .map(|(id, r)| (r.next_check_at, id.clone()))
            .collect();
        due.sort();
        if due.is_empty() {
            return Ok(());
        }
        // Chunking prevents one delayed account from blocking every other due lease.
        for group in due.chunks(500) {
            if self.remaining() < Duration::from_secs(6) {
                break;
            }
            let ids = group.iter().map(|(_, id)| id.clone()).collect();
            self.enqueue(
                host,
                ids,
                &format!("recheck-{}", uuid::Uuid::new_v4()),
                "recovery_auto",
                cycle,
                None,
            )
            .await?;
        }
        Ok(())
    }
    /// Run one fair pass. Only the host maintenance entry can create automatic
    /// jobs. A UI dispatch and continuations only advance already saved work.
    async fn prepare_tick(
        &mut self,
        host: &HostClient,
        budget: Duration,
        initial_budget: Duration,
        maintenance: bool,
    ) -> Result<(), PluginFault> {
        self.request_window = initial_budget.saturating_sub(Duration::from_secs(1));
        self.deadline =
            Some(tokio::time::Instant::now() + budget.saturating_sub(Duration::from_millis(400)));
        self.load(host).await?;
        self.recover_interrupted(host).await?;
        let cycle = Cycle::default();
        if maintenance {
            self.prune(host).await?;
            self.protection.gc(host).await?;
            let recovery_error = match self.schedule_recovery(host, &cycle).await {
                Ok(()) => None,
                Err(e) if self.loaded => Some(e.message),
                Err(e) => return Err(e),
            };
            self.protection.set_error(recovery_error);
            self.poll_error_triggers(host, &cycle).await?;
        }
        for i in 0..self.jobs.len() {
            if self.jobs[i].0.active() && self.progress.is_cancelled(&self.jobs[i].0.id) {
                self.jobs[i]
                    .0
                    .finish("cancelled", "inconclusive", "管理员取消检测", now());
                self.save_job(host, i).await?;
            }
        }
        if maintenance
            && !self.jobs.iter().any(|(j, _)| j.actions_pending())
            && self.control.config.schedule.enabled
            && self.control.next_due.is_some_and(|t| t <= now())
        {
            let due = self.control.next_due.unwrap();
            let request = format!("schedule-{due}");
            self.control.pending_schedule = Some(request.clone());
            self.save(host).await?;
            let rows = &cycle.get(host, &self.accounts).await?.rows;
            let s = &self.control.config.schedule;
            let ineligible: BTreeSet<_> = self
                .jobs
                .iter()
                .filter(|(j, _)| {
                    j.active()
                        && (self.control.config.protection.enabled
                            || matches!(j.source.as_str(), "recovery" | "schedule"))
                })
                .map(|(j, _)| j.account_id.as_str())
                .collect();
            let fixed: BTreeSet<_> = s.account_ids.iter().map(String::as_str).collect();
            let ids = rows
                .iter()
                .filter(|a| {
                    a.enabled
                        && !a.schedule_blocked()
                        && self.protection.active(&a.id).is_none()
                        && a.supported
                        && if s.scope == "ids" {
                            fixed.contains(a.id.as_str())
                        } else {
                            a.matches(&s.filter)
                        }
                })
                .filter(|a| !ineligible.contains(a.id.as_str()))
                .map(|a| a.id.clone())
                .collect::<Vec<_>>();
            let result = if ids.is_empty() {
                Ok(vec![])
            } else {
                self.enqueue(host, ids, &request, "schedule", &cycle, None)
                    .await
            };
            if !self.loaded {
                result?;
                return Err(fault("调度提交需要重新加载"));
            }
            self.control.schedule_error = result.err().map(|e| e.message);
            self.control.last_schedule_at = Some(now());
            self.control.next_due = Some(next_due(&self.control.config.schedule, now()));
            self.control.pending_schedule = None;
            self.save(host).await?;
        }
        Ok(())
    }
}
impl Runner<'_> {
    pub async fn tick(
        &mut self,
        host: &HostClient,
        budget: Duration,
        initial_budget: Duration,
        maintenance: bool,
    ) -> Result<Option<Duration>, PluginFault> {
        self.prepare_tick(host, budget, initial_budget, maintenance)
            .await?;
        let mut visited = BTreeSet::new();
        let mut deferred = false;
        loop {
            // Finish confirmed actions before dispatching another account. A
            // completed action is persisted before the next one starts.
            if let Some(i) = self
                .jobs
                .iter()
                .position(|(j, _)| j.disable_state == "pending")
            {
                if self.remaining() < std::time::Duration::from_secs(6) {
                    break;
                }
                if self.retire_old_actions(host, i).await? {
                    continue;
                }
                let deadline = self.deadline.map(|d| d - Duration::from_millis(500));
                self.disable_before(host, i, deadline).await?;
                continue;
            }
            if let Some(i) = self
                .jobs
                .iter()
                .position(|(j, _)| j.group_state == "pending")
            {
                if self.remaining() < std::time::Duration::from_secs(6) {
                    break;
                }
                if self.retire_old_actions(host, i).await? {
                    continue;
                }
                let deadline = self.deadline.map(|d| d - Duration::from_millis(500));
                self.move_group_before(host, i, deadline).await?;
                continue;
            }
            if self.remaining() < std::time::Duration::from_secs(6) {
                break;
            }
            // Isolate all eligible accounts before spending the callback on probes.
            if let Some(i) = self.jobs.iter().position(|(j, _)| {
                j.source == "error_code"
                    && j.status == "queued"
                    && j.mode_revision == self.control.mode_revision
                    && !j.config.trigger_pending_group_id.is_empty()
                    && !j.trigger_group_verified
            }) {
                self.prepare_trigger_group(host, i).await?;
                continue;
            }
            if deferred {
                break;
            }
            let ready = self.ready_queue(&visited);
            let Some(head) = ready.first().copied() else {
                break;
            };
            // 先恢复已落盘的回答/样本，不能为了重新采样丢弃可重放的结果。
            if self.jobs[head].0.pending_outcome.is_some() || self.jobs[head].0.round_ready() {
                let head_id = self.jobs[head].0.id.clone();
                visited.insert(head_id.clone());
                self.last_job_source = Some(self.jobs[head].0.source.clone());
                let result = async {
                    if self.jobs[head].0.pending_outcome.is_some() {
                        let precheck = self.jobs[head].0.audio_probe();
                        self.validate_probe(host, head).await?;
                        if precheck && self.jobs[head].0.active() {
                            visited.remove(&head_id);
                        }
                    }
                    self.score_ready(host, head).await
                }
                .await;
                if let Err(e) = result {
                    if !self.loaded {
                        return Err(e);
                    }
                    let head = self.index(&head_id)?;
                    self.jobs[head]
                        .0
                        .finish("failed", "inconclusive", e.message, now());
                    self.save_job(host, head).await?;
                }
                continue;
            }
            deferred = self.probe_ready(host, ready, &mut visited).await?;
        }
        // A pass visits each job once, so even zero-delay retries cannot
        // jump ahead of accounts that have not had their first chance.
        if self.remaining() > Duration::from_millis(600) {
            let finished = self.jobs.iter().any(|(j, _)| history::immutable(j));
            self.archive(host).await?;
            if finished && !self.has_due_jobs() && self.remaining() >= Duration::from_secs(10) {
                self.prune(host).await?;
            }
        }
        if !deferred && let Some(delay) = self.next_dispatch_delay() {
            return Ok(Some(delay));
        }
        if maintenance
            && visited.is_empty()
            && !self.jobs.iter().any(|(j, _)| j.actions_pending())
            && !self.has_due_jobs()
            && self.remaining() >= Duration::from_secs(6)
        {
            if self.remaining() >= Duration::from_secs(25)
                && self.control.config.auto_check_updates
                && self.control.update.last_attempt_at.is_none_or(|at| {
                    now().saturating_sub(at)
                        >= u64::from(self.control.config.update_interval_hours) * 3600000
                })
            {
                self.check_update(host).await?;
            } else {
                self.gc_banks(host).await?;
            }
        }
        Ok(None)
    }

    /// Refill slots as peers finish. Keep the original per-pass order and
    /// never start an account action while another probe is still in flight.
    async fn probe_ready(
        &mut self,
        host: &HostClient,
        ready: Vec<usize>,
        visited: &mut BTreeSet<String>,
    ) -> Result<bool, PluginFault> {
        let ceiling = self.control.config.max_concurrency as usize;
        let max_wave = if self.control.config.fast_mode {
            ceiling
        } else {
            ceiling.min(ready.len())
        };
        let reserve = self.effective_reserve(Manager::finish_reserve(max_wave));
        let mut candidates = ready
            .into_iter()
            .map(|i| self.jobs[i].0.id.clone())
            .collect::<std::collections::VecDeque<_>>();
        let mut considered: BTreeSet<_> = candidates.iter().cloned().collect();
        let mut pending = BTreeMap::new();
        let mut pending_accounts = BTreeSet::new();
        let mut probes = JoinSet::new();
        let mut recovering = 0usize;
        let mut deferred = false;
        loop {
            let fast = self.control.config.fast_mode;
            let limit = self.concurrency().min(max_wave);
            let recovery_limit = if fast {
                limit
            } else {
                self.control.config.protection.concurrency as usize
            };
            while probes.len() < limit && !deferred && self.remaining() >= Duration::from_secs(6) {
                let Some(id) = candidates.front() else {
                    break;
                };
                let Ok(i) = self.index(id) else {
                    candidates.pop_front();
                    continue;
                };
                if !self.jobs[i].0.active() {
                    candidates.pop_front();
                    continue;
                }
                // Only the outer loop consumes already persisted results.
                if self.jobs[i].0.pending_outcome.is_some()
                    || self.jobs[i].0.round_ready()
                    || (!fast && self.jobs.iter().any(|(j, _)| j.actions_pending()))
                {
                    break;
                }
                candidates.pop_front();
                // Protected results are committed by save_job immediately. In fast mode
                // unrelated legacy group/disable operations need not drain the pool.
                if fast
                    && self.jobs.iter().any(|(j, _)| {
                        j.account_id == self.jobs[i].0.account_id
                            && (j.actions_pending() || j.pending_probe)
                    })
                {
                    continue;
                }
                if self.jobs[i].0.is_audio()
                    && !self.jobs[i].0.global_audio
                    && self
                        .jobs
                        .iter()
                        .any(|(j, _)| j.is_audio() && !j.global_audio && j.pending_probe)
                {
                    continue;
                }
                // Do not issue a second request for an account already in this wave.
                if pending_accounts.contains(&self.jobs[i].0.account_id) {
                    continue;
                }
                // Skipped indices remain unvisited for the next wave.
                let recovery = self.jobs[i].0.source == "recovery";
                if recovery && recovering >= recovery_limit {
                    continue;
                }
                let Some((stream_host, permit)) = self.lanes.acquire() else {
                    candidates.push_front(self.jobs[i].0.id.clone());
                    break;
                };
                visited.insert(self.jobs[i].0.id.clone());
                self.last_job_source = Some(self.jobs[i].0.source.clone());
                match self.begin_probe(host, i, reserve).await {
                    Ok(Some(mut task)) => {
                        task.host = stream_host;
                        if let Some(remaining) = task.host.remaining_budget() {
                            let end =
                                tokio::time::Instant::now() + remaining.saturating_sub(reserve);
                            task.deadline = Some(task.deadline.map_or(end, |d| d.min(end)));
                        }
                        pending_accounts.insert(task.job.account_id.clone());
                        recovering += usize::from(recovery);
                        pending.insert(task.job.id.clone(), self.jobs[i].1);
                        probes.spawn(async move {
                            let _permit = permit;
                            task.run().await
                        });
                    }
                    Ok(None) => deferred = self.jobs[i].0.active(),
                    Err(e) => {
                        if !self.loaded {
                            return Err(e);
                        }
                        self.jobs[i]
                            .0
                            .finish("failed", "inconclusive", e.message, now());
                        self.save_job(host, i).await?;
                    }
                }
            }
            let mut received = vec![];
            // A helper may attach after the leader has already filled all 16 slots.
            let awaiting_lane = !deferred
                && !candidates.is_empty()
                && !probes.is_empty()
                && probes.len() < limit
                && limit > crate::lanes::PER_CALL;
            // A second submit cannot obtain the single runner permit. Wake this
            // runner instead of parking the entire new batch behind a slow tail.
            let can_refill = fast
                && !deferred
                && !probes.is_empty()
                && probes.len() < limit
                && candidates.is_empty()
                && self.remaining() >= Duration::from_secs(6);
            let mut next = if can_refill {
                // A submit may already have notified us while the pool was full.
                // Only append unseen queued jobs; never replay an existing receipt.
                for (j, _) in &self.jobs {
                    if j.status == "queued"
                        && j.next_at <= now()
                        && j.source != "error_code"
                        && !visited.contains(&j.id)
                        && considered.insert(j.id.clone())
                    {
                        candidates.push_back(j.id.clone());
                    }
                }
                if !candidates.is_empty() {
                    continue;
                }
                let progress = self.progress.clone();
                let wait = self.remaining();
                let event = self
                    .unlocked(async {
                        tokio::select! {
                            biased;
                            result = probes.join_next() => Some(result),
                            () = progress.wait_for_queue_change(wait) => None,
                        }
                    })
                    .await;
                if !self.loaded || self.reload_required.load(Ordering::SeqCst) {
                    return Err(fault("状态需要重新载入"));
                }
                let Some(result) = event else {
                    continue;
                };
                result
            } else if awaiting_lane {
                let lanes = self.lanes.clone();
                let event = self
                    .unlocked(async {
                        tokio::select! {
                            biased;
                            result = probes.join_next() => Some(result),
                            () = lanes.joined.notified() => None,
                        }
                    })
                    .await;
                if !self.loaded || self.reload_required.load(Ordering::SeqCst) {
                    return Err(fault("状态需要重新载入"));
                }
                let Some(result) = event else { continue };
                result
            } else {
                self.unlocked(probes.join_next()).await
            };
            while let Some(completed) = next {
                let (id, outcome) = completed.map_err(|_| fault("探针任务异常退出"))?;
                let index = self
                    .jobs
                    .iter()
                    .position(|(j, _)| j.id == id)
                    .ok_or_else(|| fault("探针任务返回了未知任务"))?;
                pending_accounts.remove(&self.jobs[index].0.account_id);
                recovering -= usize::from(self.jobs[index].0.source == "recovery");
                if !self.loaded || self.reload_required.load(Ordering::SeqCst) {
                    return Err(fault("状态需要重新载入"));
                }
                let (job, version) = &self.jobs[index];
                if job.active() && job.pending_probe && pending.remove(&id) == Some(*version) {
                    self.record_probe(host, index, outcome).await?;
                    received.push(id);
                }
                // Persist all available receipts before doing any scoring.
                // Near the deadline reserve the remaining time for the whole batch.
                next = if self.remaining() < Duration::from_secs(6) {
                    self.unlocked(probes.join_next()).await
                } else {
                    probes.try_join_next()
                };
            }
            let mut sampled = vec![];
            for id in received {
                let Ok(index) = self.index(&id) else {
                    continue;
                };
                if !self.jobs[index].0.active() {
                    continue;
                }
                let precheck = self.jobs[index].0.audio_probe();
                match self.validate_probe(host, index).await {
                    Ok(true) => sampled.push(self.jobs[index].0.id.clone()),
                    // A passed precheck is not a retry. Refill the slot with the
                    // fingerprint request, still respecting the callback budget.
                    Ok(false) if precheck && self.jobs[index].0.active() => {
                        visited.remove(&id);
                        candidates.push_front(id);
                    }
                    Ok(false) => {}
                    Err(e) => {
                        if !self.loaded {
                            return Err(e);
                        }
                        self.jobs[index]
                            .0
                            .finish("failed", "inconclusive", e.message, now());
                        self.save_job(host, index).await?;
                    }
                }
            }
            for id in sampled {
                let Ok(index) = self.index(&id) else { continue };
                // The sample is already persisted at this point. If scoring
                // cannot finish before the deadline it records waiting_score
                // and the next callback retries without another model request.
                if let Err(e) = self.score_ready(host, index).await {
                    let index = self.index(&id)?;
                    if !self.loaded {
                        return Err(e);
                    }
                    self.jobs[index]
                        .0
                        .finish("failed", "inconclusive", e.message, now());
                    self.save_job(host, index).await?;
                }
            }

            if probes.is_empty() {
                return Ok(deferred);
            }
        }
    }
}
impl Manager {
    /// Do not hold a callback for a long timer or trade a retry for a
    /// shortened model timeout. begin_probe checks the actual wave again.
    fn next_dispatch_delay(&self) -> Option<Duration> {
        let now = now();
        let remaining = self.remaining();
        self.jobs
            .iter()
            .filter_map(|(job, _)| {
                if !job.active() || job.pending_probe {
                    return None;
                }
                let delay = Duration::from_millis(job.next_at.saturating_sub(now));
                let window = if job.config.timeout_seconds == 0 {
                    self.request_window
                } else {
                    Duration::from_secs(job.config.timeout_seconds)
                };
                let needed = window
                    .saturating_add(Self::finish_reserve(1))
                    .max(Duration::from_secs(6));
                (delay <= Duration::from_secs(30) && remaining.saturating_sub(delay) >= needed)
                    .then_some(delay)
            })
            .min()
    }

    /// Poll CPR's request error log and enqueue the normal detection workflow
    /// for accounts whose configured status or error code was observed. Failures to
    /// read the log are recorded for the page but never stop other work.
    async fn poll_error_triggers(
        &mut self,
        host: &HostClient,
        cycle: &Cycle,
    ) -> Result<(), PluginFault> {
        if self.control.config.trigger_error_codes.is_empty() {
            return Ok(());
        }
        if self.remaining() < std::time::Duration::from_secs(8) {
            return Ok(());
        }
        let started = now();
        let since = self
            .control
            .error_trigger
            .since
            .map_or(started.saturating_sub(TRIGGER_LOOKBACK_MS), |since| {
                since.saturating_sub(TRIGGER_OVERLAP_MS)
            })
            .max(started.saturating_sub(TRIGGER_MAX_LOOKBACK_MS));
        let previous_error = self.control.error_trigger.error.clone();
        let previous_since = self.control.error_trigger.since;
        self.control.error_trigger.checked_at = Some(started);
        let records = match host::request_logs(host, since).await {
            Ok(records) => records,
            Err(e) => {
                self.control.error_trigger.error =
                    Some(format!("读取请求错误日志失败：{}", e.message));
                if previous_error != self.control.error_trigger.error {
                    self.save(host).await?;
                }
                return Ok(());
            }
        };
        self.control.error_trigger.error = None;
        // Do not checkpoint the watermark or dedup keys until every batch is
        // durable. Replay uses the per-log deterministic job ID after a crash.
        let own_requests: BTreeSet<&str> = self
            .jobs
            .iter()
            .flat_map(|(j, _)| j.attempts.iter())
            .filter_map(|a| a.request_id.as_deref())
            .chain(
                self.history
                    .items
                    .values()
                    .flat_map(|r| r.requests.iter().map(String::as_str)),
            )
            .collect();
        let mut fresh = vec![];
        for record in records {
            if self.control.error_trigger_seen.contains(&record.key) {
                continue;
            }
            let own = record.plugin_instance.as_deref() == Some(self.instance_id.as_str())
                || record
                    .request_id
                    .as_deref()
                    .is_some_and(|id| own_requests.contains(id));
            let codes = &self.control.config.trigger_error_codes;
            let matched = (!own)
                .then(|| record.codes.iter().find(|c| codes.contains(c)))
                .flatten()
                .cloned();
            fresh.push((record, matched));
        }
        drop(own_requests);
        // Persist the watermark when entries arrive, an error clears, or the
        // stored value is old enough that a restart would re-read too much.
        let changed = !fresh.is_empty()
            || previous_error.is_some()
            || previous_since.is_none_or(|at| started.saturating_sub(at) >= TRIGGER_OVERLAP_MS);
        let accounts = if fresh.iter().any(|(_, matched)| matched.is_some()) {
            match cycle.get(host, &self.accounts).await {
                Ok(accounts) => Some(accounts),
                Err(e) => {
                    // Leave the entries unseen so the next poll retries them.
                    self.control.error_trigger.since = previous_since;
                    self.control.error_trigger.error = Some(format!("读取账户失败：{}", e.message));
                    self.save(host).await?;
                    return Ok(());
                }
            }
        } else {
            None
        };
        let cooldown = u64::from(self.control.config.trigger_cooldown_minutes) * 60_000;
        let unavailable: BTreeSet<_> = self
            .jobs
            .iter()
            .filter(|(j, _)| {
                j.active()
                    || (j.source == "error_code" && started.saturating_sub(j.created_at) < cooldown)
            })
            .map(|(j, _)| j.account_id.as_str())
            .chain(
                self.history
                    .items
                    .values()
                    .filter(|r| {
                        r.source() == "error_code" && started.saturating_sub(r.created()) < cooldown
                    })
                    .map(|r| r.account()),
            )
            .collect();
        let mut candidates =
            std::collections::BTreeMap::<String, (host::RequestLog, TriggerCode, String)>::new();
        let mut seen = Vec::new();
        for (record, matched) in fresh {
            seen.push(record.key.clone());
            let Some(code) = matched else { continue };
            let Some(accounts) = accounts else { continue };
            let account = record
                .account_id
                .as_deref()
                .and_then(|id| accounts.get(id))
                .or_else(|| {
                    [
                        record.account_email.as_deref(),
                        record.account_name.as_deref(),
                    ]
                    .into_iter()
                    .flatten()
                    .find_map(|name| accounts.alias(name))
                });
            let config = &self.control.config;
            let Some(account) = account.filter(|a| {
                a.enabled
                    && a.supported
                    && !a.schedule_blocked()
                    && a.matches_scope(&config.trigger_plans, &config.trigger_groups)
            }) else {
                continue;
            };
            if self.protection.active(&account.id).is_some() {
                continue;
            }
            // One check per account: skip while any detection runs, and for
            // the cooldown after the previous log-triggered check started.
            if unavailable.contains(account.id.as_str()) {
                continue;
            }
            let label = account
                .email
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| account.name.clone());
            candidates
                .entry(account.id.clone())
                .or_insert((record, code, label));
        }
        let mut batch = BTreeMap::new();
        let mut labels = BTreeMap::new();
        for (id, (r, code, label)) in candidates {
            labels.insert(id.clone(), label);
            batch.insert(
                id,
                (
                    r.key,
                    TriggerSource {
                        code,
                        request_id: r.request_id,
                        message: r.message,
                        observed_at: started,
                    },
                ),
            );
        }
        let ids: Vec<_> = batch.keys().cloned().collect();
        for group in ids.chunks(500) {
            match self
                .enqueue(
                    host,
                    group.to_vec(),
                    "log",
                    "error_code",
                    cycle,
                    Some(&batch),
                )
                .await
            {
                Ok(jobs) => {
                    if let Some(id) = group.last() {
                        let status = &mut self.control.error_trigger;
                        status.matched_at = Some(now());
                        status.matched_account = labels.get(id).cloned();
                        status.matched_code = Some(batch[id].1.code.clone());
                        status.matched_total += jobs.len() as u64;
                    }
                }
                Err(e) => {
                    if !self.loaded {
                        return Err(e);
                    }
                    self.control.error_trigger.error =
                        Some(format!("日志触发检测失败：{}", e.message));
                }
            }
        }
        self.control.error_trigger.since = Some(started);
        self.control.error_trigger_seen.extend(seen);
        if self.control.error_trigger_seen.len() > TRIGGER_SEEN_LIMIT {
            let keep_from = self.control.error_trigger_seen.len() - TRIGGER_SEEN_LIMIT;
            self.control.error_trigger_seen.drain(..keep_from);
        }
        if changed || self.control.error_trigger.error != previous_error {
            self.save(host).await?;
        } else {
            self.progress.set_trigger(self.trigger_status());
        }
        Ok(())
    }
    pub fn trigger_status(&self) -> Value {
        let mut status = serde_json::to_value(&self.control.error_trigger).unwrap();
        status["enabled"] = json!(!self.control.config.trigger_error_codes.is_empty());
        status["codes"] = json!(self.control.config.trigger_error_codes);
        status
    }
    fn remaining(&self) -> std::time::Duration {
        self.deadline
            .map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
            .unwrap_or_default()
    }
    fn concurrency(&self) -> usize {
        self.dispatch.limit(&self.control.config)
    }
    /// Leave room at the end of the callback to persist every result in a
    /// parallel wave before the host cancels the maintenance RPC. Larger waves
    /// need more time for validation and per-job state writes.
    fn finish_reserve(wave: usize) -> std::time::Duration {
        let extra = wave.saturating_sub(1).min(63) as u64 * 180;
        std::time::Duration::from_millis(300 + extra)
    }
    fn effective_reserve(&self, requested: std::time::Duration) -> std::time::Duration {
        requested.min(
            self.remaining()
                .saturating_sub(std::time::Duration::from_secs(1)),
        )
    }
    fn ready_queue(&self, visited: &BTreeSet<String>) -> Vec<usize> {
        // Alternate sources within a pass. Stable ties keep submission order.
        let mut queue: Vec<_> = self
            .jobs
            .iter()
            .enumerate()
            .filter(|(_, (j, _))| {
                !visited.contains(&j.id)
                    && j.active()
                    && (!j.pending_probe || j.pending_outcome.is_some())
                    && j.next_at <= now()
            })
            .map(|(i, (j, _))| {
                (
                    i,
                    (
                        self.control.config.fast_mode && j.waiting_for_retry(),
                        u8::from(j.samples.is_empty() && j.pending_outcome.is_none()),
                        u8::from(self.last_job_source.as_deref() == Some(j.source.as_str())),
                        u8::from(j.status != "running"),
                    ),
                )
            })
            .collect();
        queue.sort_by_key(|(_, key)| *key);
        queue.into_iter().map(|(i, _)| i).collect()
    }
}
impl Runner<'_> {
    /// Grades the stored sample of one job. Probes never run here: a job
    /// reaches this method only with a validated sample ready for scoring.
    async fn score_ready(&mut self, host: &HostClient, i: usize) -> Result<(), PluginFault> {
        if !self.jobs[i].0.config.probe_mode.uses_fingerprint() || !self.jobs[i].0.round_ready() {
            return Ok(());
        }
        // Scoring starts only when the callback still holds a safe share of
        // its budget; otherwise the validated sample waits for the next
        // dispatch instead of racing the callback deadline.
        if self.remaining() < std::time::Duration::from_millis(300) {
            self.progress
                .phase(&self.jobs[i].0.id, "waiting_score", json!({}));
            return Ok(());
        }
        self.progress
            .phase(&self.jobs[i].0.id, "scoring", json!({}));
        let deadline = self.deadline.unwrap() - std::time::Duration::from_millis(150);
        let id = self.jobs[i].0.id.clone();
        let version = self.jobs[i].1;
        let detector = match tokio::time::timeout_at(deadline, self.prepare_score(host, i)).await {
            Ok(result) => result?,
            Err(_) => {
                self.progress.phase(&id, "waiting_score", json!({}));
                return Ok(());
            }
        };
        let samples = self.jobs[i].0.samples.clone();
        let scoring =
            tokio::task::spawn_blocking(move || crate::engine::score(&detector, &samples));
        let outcome = self
            .unlocked(tokio::time::timeout_at(deadline, scoring))
            .await;
        if !self.loaded || self.reload_required.load(Ordering::SeqCst) {
            return Err(fault("状态需要重新载入"));
        }
        let Ok(i) = self.index(&id) else {
            return Ok(());
        };
        if self.jobs[i].1 != version || !self.jobs[i].0.active() {
            return Ok(());
        }
        if self.progress.is_cancelled(&id) {
            self.jobs[i]
                .0
                .finish("cancelled", "inconclusive", "管理员取消检测", now());
            return self.save_probe_job(host, i).await;
        }
        let score = match outcome {
            Ok(result) => result.map_err(|_| fault("指纹评分线程异常"))??,
            Err(_) => {
                self.progress
                    .phase(&self.jobs[i].0.id, "waiting_score", json!({}));
                return Ok(()); // The validated sample is already persisted.
            }
        };
        let verdict = self.jobs[i].0.classify(&score);
        self.complete_round(i, verdict, Some(score), None);
        self.save_probe_job(host, i).await
    }
}
impl Manager {
    /// Both modes share the existing schedule, group and protection transitions.
    fn complete_round(
        &mut self,
        i: usize,
        verdict: &str,
        score: Option<Score>,
        answer: Option<u32>,
    ) {
        let j = &mut self.jobs[i].0;
        let score_unranked = score.as_ref().is_some_and(|s| s.results.is_empty());
        j.rounds.push(Round {
            number: j.rounds.len() as u32 + 1,
            verdict: verdict.into(),
            score,
            answer,
            finished_at: now(),
        });
        j.samples.clear();
        j.challenges.clear();
        j.round_attempts = 0;
        match verdict {
            "degraded" => {
                j.finish("completed", "degraded", "已确认降智", now());
                if j.config.auto_disable {
                    j.disable_state = "pending".into();
                }
                if j.config.auto_move_group {
                    j.group_state = "pending".into();
                }
                j.action_message();
            }
            "suspected" | "low_confidence" => {
                let exhausted = j.rounds.len() as u32
                    >= j.config.confirmation_rounds + j.config.low_confidence_retries
                    || verdict == "low_confidence"
                        && j.low_retries_used >= j.config.low_confidence_retries;
                if exhausted {
                    j.finish(
                        "completed",
                        "inconclusive",
                        "复测预算已耗尽，证据不足，不关闭调度",
                        now(),
                    );
                } else {
                    if verdict == "low_confidence" {
                        j.low_retries_used += 1;
                    }
                    j.verdict = verdict.into();
                    j.message = if verdict == "low_confidence" && score_unranked {
                        "本轮未得到排名（回答不像模型输出），等待自动复测"
                    } else if verdict == "low_confidence" {
                        "所有模型概率均低于阈值，等待自动复测"
                    } else {
                        "疑似降智，等待连续复测确认"
                    }
                    .into();
                    j.next_at = now() + u64::from(j.config.retry_delay_seconds) * 1000;
                }
            }
            "no_match" => {
                j.finish("completed", "no_match", "未降智", now());
                if j.should_restore_group() {
                    j.group_state = "pending".into();
                    j.action_message();
                }
            }
            _ => j.finish(
                "completed",
                "inconclusive",
                "概率未达到降智判定阈值，证据不足",
                now(),
            ),
        }
        if j.active() {
            let job_id = j.id.clone();
            let at = j.next_at;
            self.progress
                .phase(&job_id, "waiting_retest", json!({"nextAt":at}));
        }
    }

    /// Prepares one account for a model probe and returns the request task.
    /// `Ok(None)` means nothing will be sent this callback: the request was
    /// cancelled, had been interrupted before, or must not start inside a
    /// shortened window. All bookkeeping up to `pending_probe` stays here so
    /// the spawned task only performs network work.
    async fn begin_probe(
        &mut self,
        host: &HostClient,
        i: usize,
        reserve: std::time::Duration,
    ) -> Result<Option<ProbeTask>, PluginFault> {
        if self.progress.is_cancelled(&self.jobs[i].0.id) {
            self.jobs[i]
                .0
                .finish("cancelled", "inconclusive", "管理员取消检测", now());
            return self.save_job(host, i).await.map(|()| None);
        }
        if self.jobs[i].0.pending_probe {
            self.jobs[i].0.finish(
                "interrupted",
                "inconclusive",
                "上一次探针执行被中断，请新建检测",
                now(),
            );
            return self.save_job(host, i).await.map(|()| None);
        }
        if let Some(generation) = &self.jobs[i].0.protection_generation
            && !self
                .protection
                .active(&self.jobs[i].0.account_id)
                .is_some_and(|r| r.last_job_id == *generation)
        {
            return Err(fault("暂停已解除、到期或版本已变化，不再复检"));
        }
        let job = &self.jobs[i].0;
        if job.audio_probe()
            && ((job.protection_generation.is_none()
                && self.protection.active(&job.account_id).is_some())
                || (job.is_audio() && job.config.request_model != crate::audio::MODEL)
                || job.round_attempts != 0)
        {
            return Err(fault("音频快检资格已变化，停止本次请求"));
        }
        // For quick checks there is no detector IO between validation and dispatch.
        // Persist the challenge together with pending_probe before any model IO.
        let compact = self.control.config.fast_mode && !job.config.probe_mode.uses_fingerprint();
        let queued = self.jobs[i].0.status == "queued";
        if queued {
            let ident = self.check_identity(host, i).await?;
            if self.jobs[i].0.source == "recovery"
                && !self
                    .protection
                    .active(&self.jobs[i].0.account_id)
                    .is_some_and(|r| r.same_identity(&ident))
            {
                return Err(fault("账户身份已变化，停止自动恢复"));
            }
            self.jobs[i].0.identity = Some(ident);
            if self.jobs[i].0.config.probe_mode.uses_fingerprint() {
                let bank = self.active_bank();
                self.jobs[i].0.bank_hash = Some(bank.hash);
                self.jobs[i].0.bank_commit = Some(bank.commit);
            }
            self.jobs[i].0.status = "running".into();
            self.jobs[i].0.message = "准备第一轮挑战".into();
            if !compact {
                self.save_job(host, i).await?;
            }
        }
        if self.jobs[i].0.challenges.is_empty() {
            self.progress
                .phase(&self.jobs[i].0.id, "preparing", json!({}));
            if self.jobs[i].0.audio_probe() {
                self.jobs[i].0.challenges = vec![Challenge {
                    id: crate::audio::ID.into(),
                    prompt: String::new(),
                    expected_count: 0,
                }];
            } else if self.jobs[i].0.is_candy() {
                self.jobs[i].0.challenges = vec![crate::engine::candy_challenge()];
            } else {
                self.jobs[i].0.challenges =
                    crate::engine::challenges(self.jobs[i].0.config.challenges_per_round)?;
                self.prepare_score(host, i).await?;
            }
            if !compact {
                self.save_job(host, i).await?;
            }
        }
        // 每一波都比较扣除收尾后的实际窗口，顺延不消耗采样尝试。
        let request_window = self.request_window.saturating_sub(reserve);
        let desired = if self.jobs[i].0.config.timeout_seconds == 0 {
            request_window
        } else {
            request_window.min(std::time::Duration::from_secs(
                self.jobs[i].0.config.timeout_seconds,
            ))
        };
        let available = self.remaining().saturating_sub(reserve);
        if available < desired.saturating_sub(std::time::Duration::from_millis(500)) {
            self.jobs[i].0.message = "准备完成，等待下一次调度发起请求".into();
            self.progress
                .phase(&self.jobs[i].0.id, "waiting_request", json!({}));
            self.save_probe_job(host, i).await?;
            return Ok(None);
        }
        let challenge = self.jobs[i].0.challenges[self.jobs[i].0.samples.len()].clone();
        if !compact || !queued {
            self.check_identity(host, i).await?;
        }
        self.jobs[i].0.pending_probe = true;
        self.jobs[i].0.round_attempts += 1;
        self.jobs[i].0.message = format!("第{}轮，正在检测", self.jobs[i].0.rounds.len() + 1);
        self.save_job(host, i).await?;
        self.progress.phase(&self.jobs[i].0.id,"requesting",json!({"round":self.jobs[i].0.rounds.len()+1,"attempt":self.jobs[i].0.round_attempts,"challenge":self.jobs[i].0.samples.len()+1,"challengeCount":self.jobs[i].0.challenges.len(),"expectedCount":challenge.expected_count}));
        // Override only the outbound A1 request, never the persisted fingerprint settings.
        let mut job = self.jobs[i].0.clone();
        if job.audio_probe() {
            job.config.probe_mode = ProbeMode::Audio;
            job.config.request_model = crate::audio::MODEL.into();
        }
        Ok(Some(ProbeTask {
            job,
            prompt: challenge.prompt,
            host: host.clone(),
            deadline: self.deadline.map(|d| d.checked_sub(reserve).unwrap_or(d)),
            target_window: desired,
            progress: self.progress.clone(),
        }))
    }
    /// 先保存可重放回执，避免校验进程或回调被取消时丢失已收到的回答。
    async fn record_probe(
        &mut self,
        host: &HostClient,
        i: usize,
        result: Result<ExecutionResult, Box<ExecutionError>>,
    ) -> Result<(), PluginFault> {
        let j = &mut self.jobs[i].0;
        let challenge = &j.challenges[j.samples.len()];
        let (request_id, text, error, permanent, diagnostics) = match result {
            Ok(result) => (
                Some(result.request_id),
                Some(result.text),
                None,
                false,
                result.diagnostics,
            ),
            Err(error) => (
                error.request_id,
                None,
                Some(error.message),
                error.permanent,
                error.diagnostics,
            ),
        };
        j.pending_outcome = Some(ProbeOutcome {
            challenge_id: challenge.id.clone(),
            expected_count: challenge.expected_count,
            attempt: j.round_attempts,
            at: now(),
            request_id,
            text,
            error,
            permanent,
            diagnostics,
        });
        j.pending_probe = false;
        j.message = "已保存回答，等待校验".into();
        // JSON 转义也计入 250KB 存储限制；超限是明确失败，不能静默截断样本。
        if j.pending_outcome
            .as_ref()
            .and_then(|o| o.text.as_ref())
            .is_some_and(|text| text.len() > 32768)
            || serde_json::to_vec(j).unwrap().len() > 240000
        {
            let outcome = j.pending_outcome.as_mut().unwrap();
            outcome.text = None;
            outcome.error =
                Some("模型回答或任务记录超过可持久化样本上限，请减少输出长度或重试次数".into());
            outcome.permanent = true;
            // 本地存储上限不属于请求拒绝，不能继续重试或触发账户停用。
            outcome.diagnostics.kind = "persistence_limit".into();
            outcome.diagnostics.failure = None;
        }
        self.progress.phase(&j.id, "waiting_validation", json!({}));
        self.save_probe_job(host, i).await
    }
    /// 只消费已持久化回执；尝试记录、样本与回执消费通过同一次 CAS 保存。
    async fn validate_probe(&mut self, host: &HostClient, i: usize) -> Result<bool, PluginFault> {
        let Some(outcome) = self.jobs[i].0.pending_outcome.clone() else {
            return Ok(false);
        };
        let blocked = outcome.diagnostics.kind == "schedule_blocked";
        if blocked || self.progress.is_cancelled(&self.jobs[i].0.id) {
            let reason = if blocked {
                "非当班或班次额度达限，已跳过本轮检测"
            } else {
                "管理员取消检测"
            };
            let j = &mut self.jobs[i].0;
            j.attempts.push(Attempt {
                request_id: outcome.request_id,
                at: outcome.at,
                error: Some(reason.into()),
                diagnostics: Some(outcome.diagnostics),
            });
            j.finish("cancelled", "inconclusive", reason, now());
            return self.save_probe_job(host, i).await.map(|()| false);
        }
        let j = &self.jobs[i].0;
        if outcome.attempt != j.round_attempts
            || j.audio_probe() != (outcome.challenge_id == crate::audio::ID)
            || j.is_candy() != (outcome.challenge_id == crate::engine::CANDY_ID)
            || j.challenges.get(j.samples.len()).is_none_or(|c| {
                c.id != outcome.challenge_id || c.expected_count != outcome.expected_count
            })
        {
            return Err(fault("探针回执与任务轮次不一致"));
        }
        if j.audio_probe() {
            if (j.global_audio || !j.is_audio())
                && outcome.diagnostics.kind != crate::audio::UNSUPPORTED
            {
                let cfg = self.control.config.clone();
                self.dispatch
                    .observe(&cfg, &outcome.diagnostics, outcome.error.is_none(), now());
                self.progress.set_dispatch_limit(self.concurrency());
            }
            let j = &mut self.jobs[i].0;
            if let Some(verdict) = crate::audio::record(j, outcome) {
                self.complete_round(i, verdict, None, None);
            }
            return self.save_probe_job(host, i).await.map(|()| false);
        }
        if outcome.text.is_some() && self.remaining() < std::time::Duration::from_millis(350) {
            self.progress.phase(&j.id, "waiting_validation", json!({}));
            return Ok(false);
        }
        self.progress
            .phase(&self.jobs[i].0.id, "validating", json!({}));
        let mut answer = None;
        let (numbers, error) = if let Some(text) = &outcome.text
            && j.is_candy()
        {
            if !outcome.diagnostics.partial && outcome.diagnostics.kind == "completed" {
                answer = crate::engine::candy_answer(text);
            }
            (
                None,
                answer
                    .is_none()
                    .then(|| "糖果题未返回完整的单个数字".to_owned()),
            )
        } else if let Some(text) = &outcome.text {
            match crate::engine::sample(text, outcome.expected_count, outcome.diagnostics.partial) {
                Ok(numbers) => (Some(numbers), None),
                Err(error) => (
                    None,
                    Some(if outcome.diagnostics.partial {
                        format!("部分结果未通过样本校验：{}", error.message)
                    } else {
                        error.message
                    }),
                ),
            }
        } else {
            (None, outcome.error)
        };
        let live = &self.control.config;
        self.dispatch
            .observe(live, &outcome.diagnostics, error.is_none(), now());
        self.progress.set_dispatch_limit(self.concurrency());
        let j = &mut self.jobs[i].0;
        let fast = j.config.fast_mode;
        let retry_limit = j.retry_limit();
        let delay = if fast {
            crate::fast::retry_ms(&outcome.diagnostics, j.config.retry_delay_seconds, &j.id)
        } else {
            u64::from(j.config.retry_delay_seconds) * 1000
        };
        // Fast mode terminates a definite rejection; transport failures are never wrong answers.
        let permanent =
            outcome.permanent && (fast || outcome.diagnostics.kind != "request_rejected");
        j.pending_probe = false;
        j.pending_outcome = None;
        j.attempts.push(Attempt {
            request_id: outcome.request_id,
            at: outcome.at,
            error: error.clone(),
            diagnostics: Some(outcome.diagnostics),
        });
        let sampled;
        if let Some(answer) = answer {
            // Atomically persist the attempt and round without any fingerprint sampling.
            let verdict = j.confirm(answer != crate::engine::CANDY_ANSWER);
            self.complete_round(i, verdict, None, Some(answer));
            sampled = false;
        } else if let Some(numbers) = numbers {
            j.samples.push(Sample {
                numbers,
                expected_count: outcome.expected_count,
            });
            if !j.round_ready() {
                // More challenges in this round: each challenge has its own failure-retry budget.
                j.round_attempts = 0;
                j.message = format!(
                    "第{}轮已获得 {}/{} 个有效样本，继续采样",
                    j.rounds.len() + 1,
                    j.samples.len(),
                    j.challenges.len()
                );
                j.next_at = now();
                self.progress.phase(&j.id, "next_challenge", json!({}));
                self.save_probe_job(host, i).await?;
                return Ok(false);
            }
            j.message = if j
                .attempts
                .last()
                .and_then(|a| a.diagnostics.as_ref())
                .is_some_and(|d| d.partial)
            {
                "已接纳本轮部分结果，样本校验通过，等待评分"
            } else {
                "已获得本轮有效样本，等待评分"
            }
            .into();
            sampled = true;
        } else if permanent || j.round_attempts > retry_limit {
            j.finish(
                "failed",
                "inconclusive",
                error.unwrap_or_else(|| "采样失败".into()),
                now(),
            );
            if j.can_disable() {
                j.disable_state = "pending".into();
                j.action_message();
            } else if j
                .attempts
                .last()
                .and_then(|a| a.diagnostics.as_ref())
                .is_some_and(|d| d.kind == "request_rejected")
            {
                j.message.push_str("；保留账户调度，等待下次自动检测");
            }
            sampled = false;
        } else {
            j.message = format!(
                "{}；等待重试（{}/{}）",
                error.unwrap_or_default(),
                j.round_attempts,
                retry_limit
            );
            j.next_at = now().saturating_add(delay);
            self.progress
                .phase(&j.id, "waiting_retry", json!({"nextAt":j.next_at}));
            sampled = false;
        }
        self.save_probe_job(host, i).await?;
        Ok(sampled)
    }
}

/// One in-flight model probe. The task owns only network work: it never
/// touches jobs, host state or the scoring worker, so several of them can run
/// at the same time inside a single maintenance callback.
struct ProbeTask {
    job: crate::domain::Job,
    prompt: String,
    host: HostClient,
    deadline: Option<tokio::time::Instant>,
    target_window: std::time::Duration,
    progress: Arc<Progress>,
}
impl ProbeTask {
    async fn run(self) -> (String, Result<ExecutionResult, Box<ExecutionError>>) {
        let outcome = host::execute(
            &self.host,
            &self.job,
            &self.prompt,
            self.deadline,
            self.target_window,
            self.progress,
        )
        .await;
        (self.job.id.clone(), outcome)
    }
}
