//! Account-local history, independent from the live queue and rebuildable report index.
use crate::{
    banks,
    host::{self, fault},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use gateway_plugin_sdk::{PluginFault, client::HostClient};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    io::{Read, Write},
};

const NS: &str = "timeline";
fn compact(mut row: Value) -> Value {
    if let Some(fields) = row.as_object_mut() {
        fields.retain(|k, v| {
            !v.is_null()
                && matches!(
                    k.as_str(),
                    "id" | "createdAt"
                        | "finishedAt"
                        | "source"
                        | "probeMode"
                        | "status"
                        | "verdict"
                        | "requestMs"
                        | "cachedAt"
                        | "prediction"
                        | "probability"
                        | "answer"
                        | "protectionAction"
                        | "failure"
                        | "triggerCode"
                        | "groupState"
                        | "disableState"
                        | "attemptCount"
                        | "roundCount"
                        | "message"
                )
        });
        if let Some(Value::String(msg)) = fields.get_mut("message") {
            msg.truncate(msg.floor_char_boundary(240));
        }
        fields.insert("summaryOnly".into(), json!(true));
    }
    row
}
fn merge(mut recent: Vec<Value>, older: Vec<Value>, limit: usize) -> Vec<Value> {
    recent.extend(older);
    let mut seen = HashSet::new();
    recent.retain(|v| seen.insert(v["id"].as_str().unwrap_or_default().to_owned()));
    recent.sort_by_key(|v| std::cmp::Reverse((v["createdAt"].as_u64(), v["finishedAt"].as_u64())));
    recent.truncate(limit.min(100));
    recent
}
fn encode(rows: &[Value]) -> Result<String, PluginFault> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    let bytes = serde_json::to_vec(rows).map_err(|_| fault("历史编码失败"))?;
    if bytes.len() > 512 * 1024 {
        return Err(fault("历史摘要过大，保留原报告"));
    }
    encoder
        .write_all(&bytes)
        .map_err(|_| fault("历史压缩失败"))?;
    Ok(STANDARD.encode(encoder.finish().map_err(|_| fault("历史压缩失败"))?))
}
fn decode(value: &Value) -> Result<Vec<Value>, PluginFault> {
    let bad = || fault("账户历史损坏，未覆盖原记录");
    let bytes = STANDARD
        .decode(value.as_str().ok_or_else(bad)?)
        .map_err(|_| bad())?;
    let mut data = vec![];
    ZlibDecoder::new(bytes.as_slice())
        .take(512 * 1024 + 1)
        .read_to_end(&mut data)
        .map_err(|_| bad())?;
    let rows: Vec<Value> = serde_json::from_slice(&data).map_err(|_| bad())?;
    if rows.len() > 100
        || rows
            .iter()
            .any(|r| !r["id"].is_string() || !r["createdAt"].is_u64() || r["summaryOnly"] != true)
    {
        return Err(bad());
    }
    Ok(rows)
}
async fn load(h: &HostClient, key: &str) -> Result<(Vec<Value>, Option<u64>), PluginFault> {
    match host::state_get(h, NS, key).await? {
        None => Ok((vec![], None)),
        Some(r) => Ok((decode(&r.value)?, Some(r.version))),
    }
}
pub async fn append(
    h: &HostClient,
    account: &str,
    rows: Vec<Value>,
    limit: usize,
) -> Result<(), PluginFault> {
    let key = banks::hash(account.as_bytes());
    let (old, version) = load(h, &key).await?;
    if rows.is_empty() && old.len() <= limit || limit == 0 && version.is_none() {
        return Ok(());
    }
    let merged = merge(rows.into_iter().map(compact).collect(), old, limit);
    host::state_put(h, NS, &key, &encode(&merged)?, version).await?;
    Ok(())
}
pub async fn read(
    h: &HostClient,
    account: &str,
    recent: Vec<Value>,
    limit: usize,
) -> Result<Vec<Value>, PluginFault> {
    let (old, _) = load(h, &banks::hash(account.as_bytes())).await?;
    let mut rows = merge(recent, old, limit);
    for row in &mut rows {
        row["accountId"] = json!(account);
    }
    Ok(rows)
}

// Read only the visible page's archived tail, without locking the queue manager.
pub async fn trends(h: &HostClient, ids: &str) -> Result<Value, PluginFault> {
    let accounts: Vec<String> = serde_json::from_str(ids).map_err(|_| fault("账户列表无效"))?;
    if accounts.is_empty()
        || accounts.len() > 20
        || accounts.iter().any(|a| a.is_empty() || a.len() > 128)
    {
        return Err(fault("趋势查询每批最多 20 个账户"));
    }
    let mut result = serde_json::Map::new();
    for account in accounts {
        let (mut rows, _) = load(h, &banks::hash(account.as_bytes())).await?;
        rows.truncate(10);
        for row in &mut rows {
            if let Some(fields) = row.as_object_mut() {
                fields.retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "id" | "createdAt"
                            | "finishedAt"
                            | "source"
                            | "probeMode"
                            | "status"
                            | "verdict"
                            | "requestMs"
                            | "summaryOnly"
                            | "cachedAt"
                            | "prediction"
                            | "probability"
                            | "answer"
                    )
                });
            }
        }
        result.insert(account, Value::Array(rows));
    }
    Ok(json!({"trends":result}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capacity_and_round_trip() {
        let mut total = 0;
        for a in 0..526 {
            let rows:Vec<_>=(0..100).map(|i|compact(json!({
                "id":format!("j-{}",&banks::hash(format!("{a}-{i}").as_bytes())[..32]),
                "createdAt":1800000000000u64+i*3600000u64,"finishedAt":1800000002700u64+i*3600000u64,
                "source":"schedule","probeMode":"fingerprint","requestMs":i*101,"status":"completed",
                "verdict":"degraded","prediction":format!("model-{}",i%83),"probability":0.91827+i as f64/10000.,
                "protectionAction":"paused","message":"已确认降智","disableState":"none","groupState":"none",
                "roundCount":1,"attemptCount":1,"accountName":"not stored","failure":{"classification":"upstream_failure","httpStatus":503}
            }))).collect();
            let blob = encode(&rows).unwrap();
            total += blob.len() + 66;
            if a == 0 {
                let restored = decode(&json!(blob)).unwrap();
                assert_eq!(restored.len(), rows.len());
                for (mut got, mut original) in restored.into_iter().zip(rows.clone()) {
                    assert!(
                        (got["probability"].as_f64().unwrap()
                            - original["probability"].as_f64().unwrap())
                        .abs()
                            < 1e-14
                    );
                    got["probability"] = Value::Null;
                    original["probability"] = Value::Null;
                    assert_eq!(got, original);
                }
                assert!(rows[0].get("accountName").is_none());
            }
        }
        eprintln!("526 x 100 compact rows: {total} bytes");
        assert!(total < 16 * 1024 * 1024);
    }
}
