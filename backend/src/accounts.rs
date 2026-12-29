//! Only UI reads use completed snapshots. Background work shares in-flight pages only.
use crate::{
    domain::Account,
    host::{self, fault},
};
use gateway_plugin_sdk::{PluginFault, client::HostClient};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::OnceCell;

pub const BACKGROUND_SIZE: usize = 100;
type Page = OnceCell<(Vec<Account>, bool)>;
type PageMap = HashMap<(usize, usize), Weak<Page>>;
#[derive(Default)]
struct UiSnapshot {
    complete: Option<Arc<Value>>,
    pending: Option<(String, Vec<Account>)>,
}
#[derive(Default)]
pub struct Pages(Mutex<PageMap>, Mutex<UiSnapshot>);
impl Pages {
    async fn page(&self, h: &HostClient, n: usize, size: usize) -> Result<Arc<Page>, PluginFault> {
        if !(1..=100_000 / size).contains(&n) {
            return Err(fault("账户分页位置无效或超过100000个账户"));
        }
        let cell = {
            let mut pages = self.0.lock().unwrap();
            let slot = pages.entry((size, n)).or_default();
            if let Some(page) = slot.upgrade() {
                page
            } else {
                let page = Arc::new(Page::new());
                *slot = Arc::downgrade(&page);
                page
            }
        };
        cell.get_or_try_init(|| host::account_page(h, n, size))
            .await?;
        Ok(cell)
    }
    pub async fn window(
        &self,
        h: &HostClient,
        offset: usize,
        limit: &str,
        sync: &str,
        refresh: bool,
    ) -> Result<Value, PluginFault> {
        // Keep the legacy window for clients without a limit. Never expose the background retry path.
        let size = match limit {
            "" | "25" => 25,
            "50" => 50,
            "10" => 10,
            _ => return Err(fault("账户分页大小无效")),
        };
        if offset >= 100_000 {
            return Err(fault("账户分页位置无效，请刷新"));
        }
        let tracked = !sync.is_empty() && sync.len() <= 80;
        if tracked && offset == 0 {
            let mut ui = self.1.lock().unwrap();
            if !refresh && let Some(snapshot) = ui.complete.clone() {
                drop(ui);
                return Ok((*snapshot).clone());
            }
            ui.pending = Some((sync.to_owned(), Vec::new()));
        }
        // Return the first available host page; the UI follows nextOffset.
        let page = 1 + offset / size;
        let chunk = self.page(h, page, size).await?;
        let (list, last) = chunk.get().unwrap();
        let rows = list
            .get(offset % size..)
            .ok_or_else(|| fault("账户分页位置无效，请刷新"))?;
        let end = offset + rows.len();
        let mut reply = json!({"accounts":rows,"nextOffset":(!*last).then_some(end)});
        if tracked {
            let mut ui = self.1.lock().unwrap();
            if let Some((id, collected)) = &mut ui.pending
                && id == sync
                && collected.len() == offset
            {
                collected.extend_from_slice(rows);
                if *last {
                    let mut ids = HashSet::new();
                    if !collected.iter().all(|row| ids.insert(&row.id)) {
                        ui.pending = None;
                        return Err(fault("账户列表发生变化，请刷新后重试"));
                    }
                    let synced = host::now();
                    reply["syncedAt"] = json!(synced);
                    let snapshot = json!({"accounts":collected,"nextOffset":null,"syncedAt":synced,"cached":true});
                    ui.complete = Some(Arc::new(snapshot));
                    ui.pending = None;
                }
            }
        }
        Ok(reply)
    }
}

/// An immutable view used only while creating jobs in one maintenance pass.
/// The actual probe and group/disable actions still re-read live identities.
#[derive(Default)]
pub struct Cycle(OnceCell<Directory>);
pub struct Directory {
    pub rows: Vec<Account>,
    by_id: HashMap<String, usize>,
    aliases: HashMap<String, usize>,
}
impl Directory {
    pub fn get(&self, id: &str) -> Option<&Account> {
        self.by_id.get(id).map(|i| &self.rows[*i])
    }
    pub fn alias(&self, id: &str) -> Option<&Account> {
        self.aliases.get(id).map(|i| &self.rows[*i])
    }
}
impl Cycle {
    pub async fn get(&self, h: &HostClient, pages: &Pages) -> Result<&Directory, PluginFault> {
        self.0
            .get_or_try_init(|| async {
                let mut d = Directory {
                    rows: vec![],
                    by_id: HashMap::new(),
                    aliases: HashMap::new(),
                };
                for n in 1..=1000 {
                    let page = pages.page(h, n, BACKGROUND_SIZE).await?;
                    let (rows, last) = page.get().unwrap();
                    for a in rows {
                        let i = d.rows.len();
                        if d.by_id.insert(a.id.clone(), i).is_some() {
                            return Err(fault("宿主账户分页重复"));
                        }
                        for name in [Some(&a.id), a.email.as_ref(), Some(&a.name)]
                            .into_iter()
                            .flatten()
                        {
                            d.aliases.entry(name.clone()).or_insert(i);
                        }
                        d.rows.push(a.clone());
                    }
                    if *last {
                        return Ok(d);
                    }
                }
                Err(fault("账户数量超过100000"))
            })
            .await
    }
}
