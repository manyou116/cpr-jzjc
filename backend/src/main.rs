mod accounts;
mod audio;
mod banks;
mod domain;
mod engine;
mod fast;
mod history;
mod host;
mod lanes;
mod lmfpd;
mod management;
mod manager;
mod progress;
mod protection;
mod timeline;
use gateway_plugin_sdk::{
    CallBudgets, Manifest, PluginFault, Stage,
    call::management::*,
    client::{
        Empty, HostClient, PluginBuilder, PluginSession, SessionConfig, TypedCall, TypedReply,
        methods,
    },
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::Mutex;

/// Marks persisted state as authoritative when the host cancels a maintenance
/// callback before the tick future can run its own error handling.
struct ReloadOnCancel {
    flag: Arc<AtomicBool>,
    armed: bool,
}
impl Drop for ReloadOnCancel {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, Ordering::SeqCst);
        }
    }
}

fn cancel_source(body: &Value) -> Result<Option<&str>, PluginFault> {
    match body.get("source").filter(|value| !value.is_null()) {
        None => Ok(None),
        Some(value) => match value.as_str() {
            Some(source @ ("manual" | "schedule" | "error_code" | "recovery")) => Ok(Some(source)),
            _ => Err(host::fault(
                "检测来源必须为 manual、schedule、error_code 或 recovery",
            )),
        },
    }
}

fn registration() -> ManagementRegistration {
    let routes = [
        ("GET", "api/bootstrap"),
        ("GET", "api/accounts"),
        ("GET", "api/protection"),
        ("GET", "api/protection/status"),
        ("POST", "api/protection/release"),
        ("POST", "api/protection/recheck"),
        ("GET", "api/models"),
        ("GET", "api/jobs"),
        ("GET", "api/progress"),
        ("GET", "api/report"),
        ("GET", "api/timeline"),
        ("GET", "api/trends"),
        ("POST", "api/config"),
        ("POST", "api/config/preview"),
        ("POST", "api/submit"),
        ("POST", "api/submit-audio"),
        ("POST", "api/dispatch"),
        ("POST", "api/cancel"),
        ("POST", "api/delete"),
        ("POST", "api/retry-disable"),
        ("POST", "api/retry-group"),
        ("GET", "api/groups"),
        ("POST", "api/move-group"),
        ("POST", "api/move-normal"),
        ("POST", "api/move-degraded"),
        ("POST", "api/banks/check"),
        ("POST", "api/banks/apply"),
        ("POST", "api/banks/rollback"),
        ("POST", "api/banks/builtin"),
    ]
    .into_iter()
    .map(|(m, p)| ManagementRoute {
        method: m.into(),
        path: p.into(),
        request_content_types: if m == "GET" {
            vec![]
        } else {
            vec!["application/json".into()]
        },
        response_content_types: vec!["application/json".into()],
    })
    .collect();
    ManagementRegistration {
        routes,
        resources: ["web/index.html", "web/app.js", "web/app.css"]
            .into_iter()
            .map(|p| ManagementResource {
                path: p.into(),
                public: false,
            })
            .collect(),
        pages: vec![ManagementPage {
            id: "modeltrace-health".into(),
            title: "账号降智检测".into(),
            description: Some("lm-detector 指纹检测与定时检查".into()),
            entry: "web/index.html".into(),
            icon: None,
        }],
        callbacks: vec![],
    }
}
async fn archived_report(h: &HostClient, id: &str) -> Result<Value, PluginFault> {
    let record = host::state_get(h, "jobs", id)
        .await?
        .ok_or_else(|| host::fault("报告不存在"))?;
    let j = domain::Job::from_stored(record.value, host::now())
        .map_err(|_| host::fault("历史任务格式错误"))?;
    Ok(history::report(&j))
}
async fn handle(
    m: &mut manager::Manager,
    call: TypedCall<ManagementRequest>,
) -> Result<Value, PluginFault> {
    let h = &call.host;
    m.load(h).await?;
    let query = |key: &str| {
        url::form_urlencoded::parse(call.request.query.as_bytes())
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default()
    };
    let body: Value = if call.payload.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&call.payload).map_err(|_| host::fault("请求JSON格式无效"))?
    };
    match (call.request.method.as_str(), call.request.path.as_str()) {
        ("GET", "api/bootstrap") => {
            let mut data = json!({"config":m.control.config,"configRevision":m.control.config_revision,"banks":m.bank_status(),"keys":host::keys(h).await?,"groups":host::groups(h).await?,"nextDue":m.control.next_due,"scheduleError":m.control.schedule_error,"lastScheduleAt":m.control.last_schedule_at,"errorTrigger":m.trigger_status()});
            // Pair summaries and revision from the same read, never a later revision.
            // For multi-part replies keep the original stable summaries (no live phase ticks).
            if query("progress") == "1"
                && query("pageSnapshot").is_empty()
                && let Some(mut snapshot) = m.progress.read(None, true)
            {
                data["jobs"] = snapshot["jobs"].take();
                data["revision"] = snapshot["revision"].take();
                if serde_json::to_vec(&data).is_ok_and(|body| body.len() <= management::PAGE_BYTES)
                {
                    return Ok(data);
                }
                data.as_object_mut().unwrap().remove("revision");
            }
            data["jobs"] = Value::Array(m.summaries());
            Ok(data)
        }
        ("GET", "api/protection") => m
            .protection
            .filter
            .list(query("brief") == "1", &query("accountId"))
            .ok_or_else(|| host::fault("保护名单尚未加载")),
        ("POST", "api/protection/release") => {
            let expected = serde_json::from_value(body["expected"].clone())
                .map_err(|_| host::fault("缺少保护版本"))?;
            let count = m.protection.release(h, expected).await?;
            Ok(json!({"released":count}))
        }
        ("POST", "api/protection/recheck") => {
            let ids = serde_json::from_value(body["accountIds"].clone())
                .map_err(|_| host::fault("账户列表格式错误"))?;
            let request = body["requestId"]
                .as_str()
                .ok_or_else(|| host::fault("缺少提交ID"))?;
            Ok(json!({"submitted":m.submit(h,ids,request,"recovery").await?}))
        }
        ("GET", "api/models") => {
            let models:gateway_plugin_sdk::call::host::ModelListResult=host::meta(h,"host.models.list",json!({"client_key_id":query("keyId"),"protocol":"openai","client_version":concat!("modeltrace-health/", env!("CARGO_PKG_VERSION"))})).await?;
            Ok(json!({"models":models.models}))
        }
        ("GET", "api/progress") => m
            .progress
            .read(Some(query("since").as_str()), true)
            .ok_or_else(|| host::fault("进度尚未准备")),
        ("GET", "api/jobs") => Ok(
            json!({"jobs":m.summaries(),"banks":m.bank_status(),"nextDue":m.control.next_due,"scheduleError":m.control.schedule_error,"errorTrigger":m.trigger_status()}),
        ),
        ("GET", "api/timeline") => {
            let account = query("accountId");
            if account.is_empty() || account.len() > 128 {
                return Err(host::fault("账户ID无效"));
            }
            let rows = m.timeline(h, &account).await?;
            Ok(json!({"rows":rows}))
        }
        ("GET", "api/report") => {
            let id = query("id");
            if let Some(report) = m.progress.report(&id) {
                Ok(report)
            } else if m.progress.archived(&id) {
                archived_report(h, &id).await
            } else {
                Err(host::fault("报告不存在"))
            }
        }
        ("POST", "api/config") => {
            let mut config = body["config"].clone();
            if let Some(fields) = config.as_object_mut() {
                fields.remove("cacheMinutes");
            }
            let cfg =
                serde_json::from_value(config).map_err(|_| host::fault("配置字段格式无效"))?;
            m.set_config(
                h,
                cfg,
                body["revision"]
                    .as_u64()
                    .ok_or_else(|| host::fault("缺少配置版本"))?,
            )
            .await?;
            Ok(json!({"revision":m.control.config_revision,"config":m.control.config}))
        }
        ("POST", "api/config/preview") => {
            let mut config = body["config"].clone();
            domain::Config::strip_legacy_mode(&mut config);
            let cfg: domain::Config =
                serde_json::from_value(config).map_err(|_| host::fault("配置字段格式无效"))?;
            cfg.validate(
                &m.active_bank()
                    .models
                    .iter()
                    .map(|model| model.id.clone())
                    .collect::<Vec<_>>(),
            )
            .map_err(host::fault)?;
            Ok(json!({"config":cfg}))
        }
        ("POST", path @ ("api/submit" | "api/submit-audio")) => {
            let ids: Vec<String> = serde_json::from_value(body["accountIds"].clone())
                .map_err(|_| host::fault("账户列表格式错误"))?;
            let id = body["requestId"]
                .as_str()
                .ok_or_else(|| host::fault("缺少提交ID"))?;
            let source = if path == "api/submit-audio" {
                "audio"
            } else {
                "manual"
            };
            Ok(json!({"submitted":m.submit(h,ids,id,source).await?}))
        }
        ("POST", "api/cancel") => {
            m.cancel(h, body["id"].as_str(), cancel_source(&body)?)
                .await?;
            Ok(json!({"ok":true}))
        }
        ("POST", "api/delete") => {
            if body.get("ids").is_some_and(|ids| !ids.is_null()) {
                let ids: Vec<String> = serde_json::from_value(body["ids"].clone())
                    .map_err(|_| host::fault("任务ID列表格式错误"))?;
                Ok(m.delete_jobs(h, &ids).await?)
            } else {
                m.delete_job(
                    h,
                    body["id"]
                        .as_str()
                        .ok_or_else(|| host::fault("缺少任务ID"))?,
                )
                .await?;
                Ok(json!({"ok":true,"deleted":1,"skipped":0}))
            }
        }
        ("POST", "api/retry-disable") => {
            let id = body["id"].as_str().unwrap_or("");
            let i = m
                .jobs
                .iter()
                .position(|(j, _)| j.id == id && j.disable_state == "failed")
                .ok_or_else(|| host::fault("没有可重试的停用操作"))?;
            m.disable(h, i).await?;
            Ok(json!({"ok":true}))
        }
        ("POST", "api/retry-group") => {
            let id = body["id"].as_str().unwrap_or("");
            let i = m
                .jobs
                .iter()
                .position(|(j, _)| j.id == id && j.group_state == "failed")
                .ok_or_else(|| host::fault("没有可重试的移组操作"))?;
            m.move_group(h, i).await?;
            Ok(json!({"ok":true}))
        }
        ("POST", "api/move-group") => {
            let ids: Vec<String> = serde_json::from_value(body["accountIds"].clone())
                .map_err(|_| host::fault("账户列表格式错误"))?;
            let group = body["groupId"]
                .as_str()
                .ok_or_else(|| host::fault("请选择目标分组"))?;
            m.move_selected_accounts(h, &ids, group).await
        }
        ("POST", path @ ("api/move-normal" | "api/move-degraded")) => {
            let id = body["accountId"].as_str().unwrap_or("");
            if id.is_empty() || id.len() > 128 {
                return Err(host::fault("账户ID无效"));
            }
            let moved = m
                .move_account_group(h, id, path == "api/move-degraded")
                .await?;
            Ok(json!({"moved":moved}))
        }
        ("POST", "api/banks/check") => {
            m.check_update(h).await?;
            Ok(m.bank_status())
        }
        ("POST", "api/banks/apply") => {
            m.apply_update(h).await?;
            Ok(m.bank_status())
        }
        ("POST", "api/banks/rollback") => {
            m.switch_bank(h, false).await?;
            Ok(m.bank_status())
        }
        ("POST", "api/banks/builtin") => {
            m.switch_bank(h, true).await?;
            Ok(m.bank_status())
        }
        _ => Err(host::fault("管理接口不存在")),
    }
}
/// All model calls stay inside the owning RPC. New submissions are durable
/// before the UI requests dispatch. Overlapping callers share one queue.
async fn run_queue(
    manager: &Mutex<manager::Manager>,
    host: &HostClient,
    instance_id: &str,
    maintenance: bool,
) -> Result<(), PluginFault> {
    let remaining = || {
        host.remaining_budget()
            .ok_or_else(|| host::fault("调用预算不可用"))
    };
    let window = remaining()?;
    let execution = if maintenance {
        tokio::time::timeout(
            window.saturating_sub(Duration::from_secs(6)),
            manager.lock(),
        )
        .await
        .map_err(|_| host::fault("队列仍在处理其他请求"))?
        .execution
        .clone()
    } else {
        let Ok(m) = manager.try_lock() else {
            return Ok(());
        };
        m.execution.clone()
    };
    let mut first = true;
    loop {
        let permit = if maintenance {
            tokio::time::timeout(
                remaining()?.saturating_sub(Duration::from_secs(6)),
                execution.lock(),
            )
            .await
            .map_err(|_| host::fault("队列仍在执行"))?
        } else {
            let Ok(guard) = execution.try_lock() else {
                return Ok(());
            };
            guard
        };
        let mut m = if maintenance {
            // Queue behind brief management calls instead of silently losing
            // an entire maintenance interval. A fault asks CPR to retry.
            let wait = remaining()?.saturating_sub(Duration::from_secs(6));
            tokio::time::timeout(wait, manager.lock())
                .await
                .map_err(|_| host::fault("队列仍在处理其他请求，请稍后重试"))?
        } else {
            let Ok(m) = manager.try_lock() else {
                return Ok(());
            };
            m
        };
        let budget = remaining()?;
        if budget < Duration::from_secs(6) {
            return Ok(());
        }
        let mut guard = ReloadOnCancel {
            flag: m.reload_flag(),
            armed: true,
        };
        m.instance_id = instance_id.to_owned();
        let owner = m.lanes.start(host, m.control.config.max_concurrency);
        let mut m = manager::Runner::new(manager, m);
        let result = m.tick(host, budget, window, maintenance && first).await;
        drop(owner);
        m.protection.sync_display(host).await;
        first = false;
        guard.armed = false;
        let delay = match result {
            Ok(Some(delay)) => delay,
            Ok(None) => return Ok(()),
            Err(err) => {
                m.loaded = false;
                return Err(err);
            }
        };
        // Cancellation, new submissions and other management operations
        // must be able to take the lock throughout a retry countdown.
        let progress = m.progress.clone();
        drop(m);
        drop(permit);
        if delay.is_zero() {
            tokio::task::yield_now().await;
        } else {
            progress.wait_for_queue_change(delay).await;
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut session = PluginSession::accept(
        tokio::io::stdin(),
        tokio::io::stdout(),
        SessionConfig::default(),
    )
    .await?;
    let manifest = Manifest::from_author_slice(include_bytes!("../../plugin.json"))?;
    if session.handshake().plugin_id != manifest.plugin_id()?
        || session.handshake().contributes != manifest.contributes
    {
        return Err("插件握手身份不匹配".into());
    }
    // 默认模型请求需要完整的 120 秒，另留准备、并行结果保存和评分时间。
    // CPR 的管理页面在 180 秒超时，给响应传输留出余量。
    session.set_call_budgets(CallBudgets::from([
        (Stage::Maintenance, 180_000),
        (Stage::Management, 170_000),
    ]))?;
    let progress = Arc::new(progress::Progress::new());
    let manager = manager::Manager::new(progress.clone());
    let accounts = manager.accounts.clone();
    let lanes = manager.lanes.clone();
    let management_reload = manager.reload_flag();
    let scheduler = manager.protection.filter.clone();
    let monitor = scheduler.clone();
    let manager = Arc::new(Mutex::new(manager));
    let background = manager.clone();
    let shutdown = manager.clone();
    let cold = manager.clone();
    let plugin = PluginBuilder::from_json(include_bytes!("../../plugin.json"))?
        .on(methods::SCHEDULE_ACCOUNT, move |call| {
            let scheduler = scheduler.clone();
            let cold = cold.clone();
            async move {
                // Only the very first OpenAI selection needs storage; never wait on a model call.
                if call.request.provider == "openai" && !scheduler.ready() {
                    let mut m = cold.lock().await;
                    if !scheduler.ready() {
                        let pending = host::state_get(&call.host, "control", "main")
                            .await?
                            .and_then(|r| r.value["promoteAt"].as_u64());
                        m.protection.load(&call.host, pending).await?;
                    }
                }
                Ok(TypedReply::new(scheduler.decide(&call.request)))
            }
        })?
        .management(registration(), move |call| {
            let monitor = monitor.clone();
            let accounts = accounts.clone();
            let lanes = lanes.clone();
            let manager = manager.clone();
            let progress = progress.clone();
            let reload_signal = management_reload.clone();
            async move {
                let method = call.request.method.clone();
                let request_query = call.request.query.clone();
                let query = |key: &str| {
                    url::form_urlencoded::parse(call.request.query.as_bytes())
                        .find(|(k, _)| k == key)
                        .map(|(_, v)| v.into_owned())
                        .unwrap_or_default()
                };
                let cached = if call.request.method == "GET" {
                    match call.request.path.as_str() {
                        "api/protection/status" => Some(monitor.status()),
                        "api/protection" if !reload_signal.load(Ordering::SeqCst) => {
                            monitor.list(query("brief") == "1", &query("accountId"))
                        }
                        "api/progress" => progress
                            .read_mode(Some(query("since").as_str()), true, query("delta") == "1")
                            .map(|mut value| {
                                // Active and unchanged polls need no separate status call.
                                if value["jobs"].as_array().is_none_or(|jobs| jobs.len() < 100) {
                                    value["filterStatus"] = monitor.status();
                                }
                                // Computed on every poll, even if only time changed.
                                let (workers, room) = lanes.status();
                                value["dispatchWorkers"] = json!(workers);
                                value["dispatchReady"] = json!(
                                    room || manager.try_lock().is_ok_and(|m| {
                                        m.execution.try_lock().is_ok() && m.has_due_jobs()
                                    })
                                );
                                value
                            }),
                        "api/jobs" => progress.read(None, false),
                        "api/report" => progress.report(&query("id")),
                        _ => None,
                    }
                } else {
                    None
                };
                let result = if let Some(value) = cached {
                    Ok(value)
                } else if method == "GET"
                    && call.request.path == "api/report"
                    && progress.archived(&query("id"))
                {
                    archived_report(&call.host, &query("id")).await
                } else if method == "GET" && call.request.path == "api/trends" {
                    timeline::trends(&call.host, &query("ids")).await
                } else if method == "GET" && call.request.path == "api/groups" {
                    host::groups(&call.host)
                        .await
                        .map(|groups| json!({"groups":groups}))
                } else if method == "GET" && call.request.path == "api/accounts" {
                    let offset = query("offset").parse::<usize>().unwrap_or(0);
                    accounts
                        .window(
                            &call.host,
                            offset,
                            &query("limit"),
                            &query("sync"),
                            query("refresh") == "1",
                        )
                        .await
                } else if method == "POST" && call.request.path == "api/dispatch" {
                    if let Some(done) = lanes.join(&call.host) {
                        // Keep this parent alive until all its model streams have drained.
                        let _ = done.await;
                        Ok(json!({"ok":true}))
                    } else {
                        run_queue(&manager, &call.host, &call.context.instance_id, false)
                            .await
                            .map(|()| json!({"ok":true}))
                    }
                } else if call.request.method == "POST" && call.request.path == "api/cancel" {
                    match serde_json::from_slice::<Value>(&call.payload) {
                        Ok(body) => match cancel_source(&body).and_then(|source| {
                            progress.cancel(body["id"].as_str(), source)?;
                            Ok(source)
                        }) {
                            Ok(source) => {
                                if let Ok(mut m) = manager.try_lock() {
                                    let mut guard = ReloadOnCancel {
                                        flag: reload_signal.clone(),
                                        armed: true,
                                    };
                                    let result = m
                                        .cancel(&call.host, body["id"].as_str(), source)
                                        .await
                                        .map(|()| json!({"ok":true}));
                                    guard.armed = false;
                                    if result.is_err() {
                                        m.loaded = false;
                                    }
                                    result
                                } else {
                                    Ok(json!({"ok":true}))
                                }
                            }
                            Err(error) => Err(error),
                        },
                        Err(_) => Err(host::fault("请求JSON格式无效")),
                    }
                } else {
                    let mut m = manager.lock().await;
                    let mut guard = ReloadOnCancel {
                        flag: reload_signal.clone(),
                        armed: true,
                    };
                    let host = call.host.clone();
                    let result = handle(&mut m, call).await;
                    m.protection.sync_display(&host).await;
                    guard.armed = false;
                    if result.is_err() && m.execution.try_lock().is_ok() {
                        m.loaded = false;
                    }
                    result
                };
                management::reply(result, &method, &request_query)
            }
        })?
        .on(methods::RECONCILE, move |call| {
            let manager = background.clone();
            async move {
                run_queue(&manager, &call.host, &call.context.instance_id, true).await?;
                Ok(TypedReply::new(Empty {}))
            }
        })?
        .build()?;
    let result = session.run(plugin).await;
    shutdown
        .lock()
        .await
        .engine
        .cleanup()
        .map_err(|e| std::io::Error::other(e.message))?;
    result?;
    Ok(())
}
