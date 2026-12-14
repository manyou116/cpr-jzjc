//! Display-only account pages. Never use this snapshot to authorize an action.
use crate::{domain::Account, host};
use gateway_plugin_sdk::{PluginFault, client::HostClient};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::OnceCell, time::Instant};

const PAGE_SIZE: usize = 500;
const TTL: Duration = Duration::from_secs(15);

struct Snapshot {
    rows: Vec<Account>,
    loaded_at: Instant,
}

type Flight = OnceCell<Result<Snapshot, PluginFault>>;

/// One per plugin instance. Each overlapping reader holds its own reference
/// to the flight, so a later refresh cannot replace its result mid-read.
#[derive(Default)]
pub struct AccountPages {
    current: Mutex<Arc<Flight>>,
}

impl AccountPages {
    fn flight(&self, offset: usize) -> Arc<Flight> {
        let mut current = self.current.lock().unwrap_or_else(|e| e.into_inner());
        let refresh = match current.get() {
            None => false, // Uninitialized or in flight: join the same load.
            Some(Err(_)) => true,
            Some(Ok(snapshot)) => offset == 0 || snapshot.loaded_at.elapsed() >= TTL,
        };
        if refresh {
            *current = Arc::new(OnceCell::new());
        }
        Arc::clone(&current)
    }

    pub async fn read(&self, h: &HostClient, offset: usize) -> Result<Value, PluginFault> {
        let flight = self.flight(offset);
        // No mutex across I/O. If the initializer is cancelled, another reader
        // can retry with its own live host call instead of waiting forever.
        let snapshot = flight
            .get_or_init(|| async {
                let rows = host::accounts(h).await?;
                Ok(Snapshot {
                    rows,
                    loaded_at: Instant::now(),
                })
            })
            .await
            .as_ref()
            .map_err(Clone::clone)?;
        let rows = &snapshot.rows;
        if offset > rows.len() {
            return Err(host::fault("账户分页位置无效，请刷新"));
        }
        let end = (offset + PAGE_SIZE).min(rows.len());
        Ok(json!({
            "accounts": &rows[offset..end],
            "nextOffset": (end < rows.len()).then_some(end),
        }))
    }
}
