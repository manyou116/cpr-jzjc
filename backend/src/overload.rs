//! Account avoidance is independent of the detection engine and its async lock.
use crate::{
    domain::{Config, TriggerCode},
    host::{self, RequestLog},
};
use gateway_plugin_sdk::{
    PluginFault,
    call::policy::{AccountScheduleDecision, AccountScheduleRequest},
    client::HostClient,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};

const KEY: &str = "overload-v1";
#[derive(Clone, Copy)]
struct Rules {
    enabled: bool,
    detection: bool,
    replay: (bool, bool, bool),
    attempt_rewrite: bool,
    minutes: [u32; 4],
    reset: u64,
}
impl From<&Config> for Rules {
    fn from(c: &Config) -> Self {
        Self {
            enabled: c.overload_enabled,
            attempt_rewrite: c.replay_enabled && c.attempt_rewrite,
            replay: (c.replay_enabled, c.replay_guard, c.replay_rewrite),
            detection: !c.trigger_error_codes.is_empty(),
            minutes: c.overload_minutes,
            reset: u64::from(c.overload_reset_minutes) * 60000,
        }
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Entry {
    level: usize,
    until: u64,
    last_at: u64,
    request: String,
    success: bool,
}
impl Entry {
    fn stable(&self, now: u64, rules: Rules) -> bool {
        self.success && now >= self.until.saturating_add(rules.reset)
    }
}
#[derive(Default)]
struct State {
    rules: Option<Rules>,
    entries: BTreeMap<String, Entry>,
    generation: u64,
    saved: u64,
    error: Option<String>,
}
impl State {
    fn rules(&self) -> Rules {
        self.rules
            .unwrap_or_else(|| Rules::from(&Config::default()))
    }
    fn hit(&mut self, id: &str, request: &str, now: u64) {
        let rules = self.rules();
        if !rules.enabled {
            return;
        }
        let row = self.entries.entry(id.into()).or_default();
        if now < row.until || row.request == request {
            return;
        }
        let level = if row.stable(now, rules) {
            1
        } else {
            row.level.saturating_add(1).min(4)
        };
        *row = Entry {
            level,
            until: now + u64::from(rules.minutes[level - 1]) * 60000,
            last_at: now,
            request: request.into(),
            success: false,
        };
        self.generation += 1;
    }
    fn success(&mut self, id: &str, at: u64) {
        if let Some(row) = self.entries.get_mut(id)
            && at >= row.until
            && !row.success
        {
            row.success = true;
            self.generation += 1;
        }
    }
    fn prune(&mut self, now: u64) {
        let rules = self.rules();
        let count = self.entries.len();
        self.entries.retain(|_, r| !r.stable(now, rules));
        if count != self.entries.len() {
            self.generation += 1;
        }
    }
    fn decide(&self, req: &AccountScheduleRequest, now: u64) -> AccountScheduleDecision {
        if req.provider != "openai" || self.entries.is_empty() || !self.rules().enabled {
            return AccountScheduleDecision::Delegate;
        }
        let exclude_account_ids: Vec<_> = req
            .candidates
            .iter()
            .filter(|c| {
                self.entries
                    .get(&c.account_id)
                    .is_some_and(|row| row.until > now)
            })
            .map(|c| c.account_id.clone())
            .collect();
        if exclude_account_ids.is_empty() {
            AccountScheduleDecision::Delegate
        } else {
            AccountScheduleDecision::DelegateFiltered {
                exclude_account_ids,
            }
        }
    }
}
#[derive(Default)]
pub struct Overload {
    state: Mutex<State>,
    ready: OnceCell<()>,
    writer: AsyncMutex<()>,
}
impl Overload {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn configure(&self, c: &Config) {
        let mut s = self.lock();
        s.rules = Some(c.into());
        if !c.overload_enabled && !s.entries.is_empty() {
            s.entries.clear();
            s.generation += 1;
        }
    }
    async fn restore(&self, h: &HostClient) -> Result<(), PluginFault> {
        self.ready
            .get_or_try_init(|| async {
                let missing = self.lock().rules.is_none();
                if missing {
                    let config = match host::state_get(h, "control", "main").await? {
                        Some(v) => serde_json::from_value::<Config>(v.value["config"].clone())
                            .map_err(|_| host::fault("回避配置读取失败"))?,
                        None => Config::default(),
                    };
                    self.lock().rules.get_or_insert(Rules::from(&config));
                }
                let rows = match host::state_get(h, "control", KEY).await? {
                    Some(v) => serde_json::from_value::<BTreeMap<String, Entry>>(
                        v.value["accounts"].clone(),
                    )
                    .map_err(|_| host::fault("回避状态读取失败"))?,
                    None => BTreeMap::new(),
                };
                let mut s = self.lock();
                if s.rules().enabled {
                    for (id, row) in rows {
                        s.entries.entry(id).or_insert(row);
                    }
                    s.prune(host::now());
                } else if !rows.is_empty() {
                    s.generation += 1;
                }
                s.error = None;
                Ok::<(), PluginFault>(())
            })
            .await
            .map(|_| ())
    }
    pub async fn init(&self, h: &HostClient) {
        if self.ready.get().is_some() {
            return;
        }
        let result = tokio::time::timeout(Duration::from_millis(300), self.restore(h)).await;
        if !matches!(result, Ok(Ok(()))) {
            self.lock().error = Some("回避状态尚未恢复，正在使用本进程记录".into());
        }
    }
    pub async fn schedule(
        &self,
        h: &HostClient,
        req: &AccountScheduleRequest,
    ) -> AccountScheduleDecision {
        if req.provider != "openai" {
            return AccountScheduleDecision::Delegate;
        }
        self.init(h).await;
        self.lock().decide(req, host::now())
    }
    pub fn replay_options(&self) -> (bool, bool, bool) {
        self.lock().rules().replay
    }
    pub fn attempt_rewrite(&self) -> bool {
        self.lock().rules().attempt_rewrite
    }
    pub fn listening(&self) -> bool {
        let rules = self.lock().rules();
        rules.enabled || rules.detection
    }
    pub fn detection_enabled(&self) -> bool {
        self.lock().rules().detection
    }
    pub fn observe(&self, r: &RequestLog) {
        if r.codes
            .iter()
            .any(|c| matches!(c,TriggerCode::Upstream(v) if v=="server_is_overloaded"))
            && let (Some(id), Some(req)) = (&r.account_id, &r.request_id)
        {
            self.lock().hit(id, req, host::now());
        }
    }
    pub fn success(&self, id: &str, at: u64) {
        self.lock().success(id, at);
    }
    pub fn dirty(&self) -> bool {
        let s = self.lock();
        s.saved != s.generation
    }
    async fn save(&self, h: &HostClient) -> Result<(), PluginFault> {
        let _guard = self.writer.lock().await;
        let (generation, rows) = {
            let mut s = self.lock();
            s.prune(host::now());
            if s.saved == s.generation {
                return Ok(());
            }
            (s.generation, s.entries.clone())
        };
        // Refresh CAS after an interrupted write. A concurrent hit keeps the next generation dirty.
        let version = host::state_get(h, "control", KEY).await?.map(|v| v.version);
        host::state_put(h, "control", KEY, &json!({"accounts":rows}), version).await?;
        let mut s = self.lock();
        s.saved = generation;
        s.error = None;
        Ok(())
    }
    pub async fn flush(&self, h: &HostClient) {
        if self.ready.get().is_none() || !self.dirty() {
            return;
        }
        if !matches!(
            tokio::time::timeout(Duration::from_millis(150), self.save(h)).await,
            Ok(Ok(()))
        ) {
            self.lock().error = Some("回避状态未写入，内存回避仍有效，稍后重试".into());
        }
    }
    pub async fn manage(
        &self,
        h: &HostClient,
        action: Option<&Value>,
    ) -> Result<Value, PluginFault> {
        self.restore(h).await?;
        {
            let now = host::now();
            let mut s = self.lock();
            s.prune(now);
            if let Some(a) = action {
                let id = a["accountId"]
                    .as_str()
                    .ok_or_else(|| host::fault("缺少账户 ID"))?;
                match a["action"].as_str() {
                    Some("release") => {
                        if let Some(row) = s.entries.get_mut(id) {
                            row.until = row.until.min(now);
                        }
                    }
                    Some("reset") => {
                        s.entries.remove(id);
                    }
                    _ => return Err(host::fault("无效回避操作")),
                }
                s.generation += 1;
            }
        }
        self.flush(h).await;
        let s = self.lock();
        let accounts:Vec<_>=s.entries.iter().map(|(id,r)|json!({"accountId":id,"level":r.level,"until":r.until,"lastAt":r.last_at})).collect();
        Ok(json!({"accounts":accounts,"error":s.error}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn levels_expire_and_reset_after_success() {
        let mut s = State::default();
        let mut now = 10;
        for (i, mins) in [1, 5, 15, 30, 30].iter().enumerate() {
            s.hit("a", &format!("r{i}"), now);
            let end = now + mins * 60000;
            s.hit("a", "concurrent", now + 1);
            assert_eq!(s.entries["a"].until, end);
            s.success("a", end - 1);
            assert!(!s.entries["a"].success);
            s.hit("a", &format!("r{i}"), end);
            assert_eq!(s.entries["a"].until, end);
            now = end;
        }
        s.success("a", now + 1);
        s.prune(now + 1_799_999);
        assert!(s.entries.contains_key("a"));
        s.prune(now + 1_800_000);
        assert!(s.entries.is_empty());
        s.hit("a", "new", now + 1_800_001);
        assert_eq!(s.entries["a"].level, 1);
    }
}
