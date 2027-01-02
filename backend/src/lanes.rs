//! Only the queue owner prepares jobs and writes receipts. Other live management
//! calls contribute model-stream capacity for the duration of this pass only.
use gateway_plugin_sdk::client::HostClient;
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

pub const PER_CALL: usize = 16;
pub const MAX_TOTAL: u32 = 64;

struct Lane {
    host: HostClient,
    slots: Arc<Semaphore>,
    // Closing the receiver on RPC cancellation immediately stops admission.
    finished: Option<oneshot::Sender<()>>,
}
impl Lane {
    fn new(host: &HostClient, finished: Option<oneshot::Sender<()>>) -> Self {
        Self {
            host: host.clone(),
            slots: Arc::new(Semaphore::new(PER_CALL)),
            finished,
        }
    }
    fn live(&self) -> bool {
        self.finished.as_ref().is_none_or(|tx| !tx.is_closed())
    }
}
struct Pass {
    lanes: Vec<Lane>,
    maximum: usize,
}
#[derive(Default)]
pub struct Pool {
    pass: Mutex<Option<Pass>>,
    pub joined: tokio::sync::Notify,
}
pub struct Owner(Arc<Pool>);
impl Drop for Owner {
    fn drop(&mut self) {
        // Also runs if the leader is cancelled or exits on a storage error.
        self.0.pass.lock().unwrap().take();
    }
}
impl Pool {
    // Serialized by Manager::execution; never hold this mutex across an await.
    pub fn start(self: &Arc<Self>, host: &HostClient, ceiling: u32) -> Owner {
        let maximum = (ceiling.clamp(1, MAX_TOTAL) as usize).div_ceil(PER_CALL);
        *self.pass.lock().unwrap() = Some(Pass {
            lanes: vec![Lane::new(host, None)],
            maximum,
        });
        Owner(self.clone())
    }
    pub fn join(&self, host: &HostClient) -> Option<oneshot::Receiver<()>> {
        let mut guard = self.pass.lock().unwrap();
        let pass = guard.as_mut()?;
        pass.lanes.retain(Lane::live);
        if pass.lanes.len() >= pass.maximum {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        pass.lanes.push(Lane::new(host, Some(tx)));
        self.joined.notify_one();
        Some(rx)
    }
    pub fn status(&self) -> (usize, bool) {
        let guard = self.pass.lock().unwrap();
        let Some(pass) = guard.as_ref() else {
            return (0, false);
        };
        let live = pass.lanes.iter().filter(|lane| lane.live()).count();
        (live, live < pass.maximum)
    }
    pub fn acquire(&self) -> Option<(HostClient, OwnedSemaphorePermit)> {
        let guard = self.pass.lock().unwrap();
        guard
            .as_ref()?
            .lanes
            .iter()
            .filter(|lane| lane.live())
            .find_map(|lane| {
                let permit = lane.slots.clone().try_acquire_owned().ok()?;
                Some((lane.host.clone(), permit))
            })
    }
}
