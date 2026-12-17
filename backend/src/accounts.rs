//! The only shared cache across RPCs is an *in-flight* page. No stale account
//! authorisation, no background use of the first caller's HostClient.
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

type Page = OnceCell<(Vec<Account>, bool)>;
#[derive(Default)]
pub struct Pages(Mutex<HashMap<usize, Weak<Page>>>);
impl Pages {
    async fn page(&self, h: &HostClient, n: usize) -> Result<Arc<Page>, PluginFault> {
        if !(1..=1000).contains(&n) {
            return Err(fault("账户分页位置无效或超过100000个账户"));
        }
        let cell = {
            let mut pages = self.0.lock().unwrap();
            let slot = pages.entry(n).or_default();
            if let Some(page) = slot.upgrade() {
                page
            } else {
                let page = Arc::new(Page::new());
                *slot = Arc::downgrade(&page);
                page
            }
        };
        cell.get_or_try_init(|| host::account_page(h, n)).await?;
        Ok(cell)
    }
    pub async fn window(&self, h: &HostClient, offset: usize) -> Result<Value, PluginFault> {
        if offset >= 100_000 {
            return Err(fault("账户分页位置无效，请刷新"));
        }
        let mut page = 1 + offset / 100;
        let mut skip = offset % 100;
        let mut rows = Vec::new();
        let mut seen = HashSet::new();
        loop {
            let chunk = self.page(h, page).await?;
            let (list, last) = chunk.get().unwrap();
            if skip > list.len() {
                return Err(fault("账户分页位置无效，请刷新"));
            }
            for a in list.iter().skip(skip) {
                if !seen.insert(a.id.clone()) {
                    return Err(fault("宿主账户分页重复"));
                }
                rows.push(a.clone());
                if rows.len() == 500 {
                    break;
                }
            }
            let end = offset + rows.len();
            if *last || rows.len() == 500 {
                let more = !*last || (page - 1) * 100 + list.len() > end;
                return Ok(json!({"accounts":rows,"nextOffset":more.then_some(end)}));
            }
            page += 1;
            skip = 0;
        }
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
                    let page = pages.page(h, n).await?;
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
