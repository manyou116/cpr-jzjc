mod account_pages;
mod banks;
mod domain;
mod engine;
mod host;
mod lmfpd;
mod management;
mod manager;
mod overload;
mod progress;
mod realtime;
mod replay;
use gateway_plugin_sdk::{
    CallBudgets, Manifest, PluginFault, Stage,
    call::management::*,
    client::{Empty, PluginBuilder, PluginSession, SessionConfig, TypedCall, TypedReply, methods},
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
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
            Some(source @ ("manual" | "schedule" | "error_code")) => Ok(Some(source)),
            _ => Err(host::fault("检测来源必须为 manual、schedule 或 error_code")),
        },
    }
}

fn registration() -> ManagementRegistration {
    let routes = [
        ("GET", "api/bootstrap"),
        ("GET", "api/accounts"),
        ("GET", "api/models"),
        ("GET", "api/jobs"),
        ("GET", "api/overload"),
        ("GET", "api/replay"),
        ("POST", "api/overload"),
        ("GET", "api/progress"),
        ("GET", "api/report"),
        ("POST", "api/config"),
        ("POST", "api/config/preview"),
        ("POST", "api/submit"),
        ("POST", "api/cancel"),
        ("POST", "api/delete"),
        ("POST", "api/retry-disable"),
        ("POST", "api/retry-group"),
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
        ("GET", "api/progress") => m
            .progress
            .read(Some(query("since").as_str()), true)
            .ok_or_else(|| host::fault("进度尚未准备")),
        ("GET", "api/jobs") => Ok(
            json!({"jobs":m.summaries(),"banks":m.bank_status(),"nextDue":m.control.next_due,"scheduleError":m.control.schedule_error,"errorTrigger":m.trigger_status()}),
        ),
        ("GET", "api/report") => {
            let id = query("id");
            let j = &m
                .jobs
                .iter()
                .find(|(j, _)| j.id == id)
                .ok_or_else(|| host::fault("报告不存在"))?
                .0;
            let mut value = serde_json::to_value(j).unwrap();
            value.as_object_mut().unwrap().remove("samples");
            value.as_object_mut().unwrap().remove("challenges");
            value.as_object_mut().unwrap().remove("pendingOutcome");
            Ok(value)
        }
        ("POST", "api/config") => {
            let cfg = serde_json::from_value(body["config"].clone())
                .map_err(|_| host::fault("配置字段格式无效"))?;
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
            let cfg: domain::Config = serde_json::from_value(body["config"].clone())
                .map_err(|_| host::fault("配置字段格式无效"))?;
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
        ("POST", "api/submit") => {
            let ids: Vec<String> = serde_json::from_value(body["accountIds"].clone())
                .map_err(|_| host::fault("账户列表格式错误"))?;
            let id = body["requestId"]
                .as_str()
                .ok_or_else(|| host::fault("缺少提交ID"))?;
            Ok(json!({"submitted":m.submit(h,ids,id,"manual").await?}))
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
    session.set_call_budgets(CallBudgets::from([(Stage::Maintenance, 180_000)]))?;
    let progress = Arc::new(progress::Progress::new());
    let inbox = Arc::new(realtime::Inbox::default());
    let mut manager = manager::Manager::new(progress.clone());
    manager.realtime_inbox = Some(inbox.clone());
    let reload_signal = manager.reload_flag();
    let manager = Arc::new(Mutex::new(manager));
    let pages = Arc::new(account_pages::AccountPages::default());
    let background = manager.clone();
    let shutdown = manager.clone();
    let management_reload = reload_signal.clone();
    let avoidance = inbox.clone();
    let plugin = realtime::register(
        PluginBuilder::from_json(include_bytes!("../../plugin.json"))?,
        manager.clone(),
        inbox,
    )?
        .management(registration(), move |call| {
            let manager = manager.clone();
            let pages = pages.clone();
            let avoidance = avoidance.clone();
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
                // Display-only host queries do not touch the detection engine.
                let h = &call.host;
                if method == "GET" && call.request.path == "api/replay" {
                    return management::reply(Ok(avoidance.replay.status()), &method, &request_query);
                }
                if call.request.path == "api/overload" {
                    let action = if method == "POST" {Some(serde_json::from_slice::<Value>(&call.payload).unwrap_or_default())} else {None};
                    return management::reply(avoidance.overload.manage(h,action.as_ref()).await,&method,&request_query);
                }
                if method == "GET" {
                    match call.request.path.as_str() {
                        "api/accounts" => {
                            let result = pages.read(h, query("offset").parse().unwrap_or(0)).await;
                            return management::reply(result, &method, &request_query);
                        }
                        "api/models" => {
                            let params = json!({
                                "client_key_id": query("keyId"),
                                "protocol": "openai",
                                "client_version": concat!("modeltrace-health/", env!("CARGO_PKG_VERSION")),
                            });
                            let result = host::meta(h, "host.models.list", params).await
                                .map(|models: gateway_plugin_sdk::call::host::ModelListResult| json!({"models":models.models}));
                            return management::reply(result, &method, &request_query);
                        }
                        "api/bootstrap" => {
                            // Query live catalogs outside Manager, then read a complete snapshot
                            // without another await between the readiness check and the read.
                            let catalog = match tokio::try_join!(host::keys(h), host::groups(h)) {
                                Ok((keys, groups)) => json!({"keys":keys,"groups":groups}),
                                Err(e) => return management::reply(Err(e), &method, &request_query),
                            };
                            let mut ready = progress.bootstrap_ready.subscribe();
                            while !*ready.borrow_and_update() || reload_signal.load(Ordering::SeqCst) {
                                tokio::select! {
                                    _ = ready.changed() => continue,
                                    mut m = manager.lock() => {
                                        let mut guard = ReloadOnCancel { flag: reload_signal.clone(), armed: true };
                                        if let Err(e) = m.load(h).await {
                                            return management::reply(Err(e), &method, &request_query);
                                        }
                                        guard.armed = false;
                                    }
                                }
                            }
                            return progress.bootstrap(catalog, &request_query);
                        }
                        _ => {}
                    }
                }
                let cached = if call.request.method == "GET" {
                    match call.request.path.as_str() {
                        "api/progress" => progress.read(Some(query("since").as_str()), true),
                        "api/jobs" => progress.read(None, false),
                        "api/report" => progress.report(&query("id")),
                        _ => None,
                    }
                } else {
                    None
                };
                let result = if let Some(value) = cached {
                    Ok(value)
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
                                    guard.armed = result.is_err();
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
                    let result = handle(&mut m, call).await;
                    guard.armed = result.is_err();
                    if result.is_err() {
                        m.loaded = false;
                    }
                    result
                };
                management::reply(result, &method, &request_query)
            }
        })?
        .on(methods::RECONCILE, move |call| {
            let manager = background.clone();
            let reload_signal = reload_signal.clone();
            async move {
                if let Ok(mut m) = manager.try_lock() {
                    let mut guard = ReloadOnCancel {
                        flag: reload_signal,
                        armed: true,
                    };
                    let budget = call
                        .host
                        .remaining_budget()
                        .ok_or_else(|| host::fault("维护预算不可用"))?;
                    m.instance_id.clone_from(&call.context.instance_id);
                    let result = m.tick(&call.host, budget).await;
                    guard.armed = result.is_err();
                    if let Err(e) = result {
                        m.loaded = false;
                        return Err(e);
                    }
                }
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
