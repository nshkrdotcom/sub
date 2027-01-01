//! Finite process-generation admission. Transport loss is not native cessation.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::OwnedSemaphorePermit;

pub(crate) const CONNECTION_BYTES: u32 = 1024 * 1024;
pub(crate) struct Budgets {
    pub control: Arc<Semaphore>,
    pub data: Arc<Semaphore>,
    pub control_handshakes: Arc<Semaphore>,
    pub progress_handshakes: Arc<Semaphore>,
    pub data_handshakes: Arc<Semaphore>,
    pub control_bytes: Arc<Semaphore>,
    pub progress_bytes: Arc<Semaphore>,
    pub data_bytes: Arc<Semaphore>,
    routes: Arc<Semaphore>,
    principals: BTreeMap<String, Arc<Semaphore>>,
}
impl Budgets {
    pub fn new(clients: &BTreeMap<String, Access>) -> Self {
        Self {
            control: Arc::new(Semaphore::new(64)),
            data: Arc::new(Semaphore::new(64)),
            control_handshakes: Arc::new(Semaphore::new(16)),
            progress_handshakes: Arc::new(Semaphore::new(8)),
            data_handshakes: Arc::new(Semaphore::new(16)),
            control_bytes: Arc::new(Semaphore::new(24 * CONNECTION_BYTES as usize)),
            progress_bytes: Arc::new(Semaphore::new(8 * CONNECTION_BYTES as usize)),
            data_bytes: Arc::new(Semaphore::new(32 * CONNECTION_BYTES as usize)),
            routes: Arc::new(Semaphore::new(64)),
            principals: clients
                .values()
                .map(|a| (a.principal.clone(), Arc::new(Semaphore::new(16))))
                .collect(),
        }
    }
    pub fn route(&self, principal: &str, direct: bool) -> io::Result<RouteCharge> {
        let all = self
            .routes
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        let local = self
            .principals
            .get(principal)
            .ok_or_else(denied)?
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        Ok(RouteCharge(Arc::new(RouteInner {
            all: Some(all),
            local: Some(local),
            direct,
            released: AtomicBool::new(false),
        })))
    }
}

/// A failed Direct route occupies its original slot until sufficient native
/// scope evidence AND actual helper wait are observed. Forgetting these permits
/// deliberately retains the finite charge in this agent generation; there is
/// no unbounded uncharged list of old helpers and no cross-generation promise.
#[derive(Clone)]
pub(crate) struct RouteCharge(Arc<RouteInner>);
struct RouteInner {
    all: Option<OwnedSemaphorePermit>,
    local: Option<OwnedSemaphorePermit>,
    direct: bool,
    released: AtomicBool,
}
impl RouteCharge {
    pub fn release_unstarted(&mut self) {
        self.0.released.store(true, Ordering::Release);
    }
    pub fn release_direct(&mut self, native_ceased: bool, helper_waited: bool) {
        self.0
            .released
            .store(native_ceased && helper_waited, Ordering::Release);
    }
}
impl Drop for RouteInner {
    fn drop(&mut self) {
        if self.direct && !self.released.load(Ordering::Acquire) {
            if let Some(permit) = self.all.take() {
                permit.forget();
            }
            if let Some(permit) = self.local.take() {
                permit.forget();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn budgets() -> Budgets {
        Budgets::new(&BTreeMap::from([(
            "pin".into(),
            Access {
                principal: "p".into(),
                rights: vec![],
                profiles: vec![],
                namespaces: vec![],
            },
        )]))
    }
    #[test]
    fn unresolved_direct_routes_remain_charged_with_replacements() {
        let budgets = budgets();
        for _ in 0..16 {
            drop(budgets.route("p", true).unwrap());
        }
        assert!(budgets.route("p", true).is_err());
        assert_eq!(budgets.routes.available_permits(), 48);
    }
    #[test]
    fn helper_exit_without_original_scope_evidence_cannot_release() {
        let budgets = budgets();
        let mut route = budgets.route("p", true).unwrap();
        route.release_direct(false, true);
        drop(route);
        assert_eq!(budgets.principals["p"].available_permits(), 15);
        let mut route = budgets.route("p", true).unwrap();
        route.release_direct(true, true);
        drop(route);
        assert_eq!(budgets.principals["p"].available_permits(), 15);
    }
    #[test]
    fn retiring_data_keeps_the_original_route_and_principal_capacity() {
        let budgets = budgets();
        let control = budgets.route("p", false).unwrap();
        let retiring_data = control.clone();
        drop(control);
        assert_eq!(budgets.principals["p"].available_permits(), 15);
        assert_eq!(budgets.routes.available_permits(), 63);
        drop(retiring_data);
        assert_eq!(budgets.principals["p"].available_permits(), 16);
        assert_eq!(budgets.routes.available_permits(), 64);
    }
    #[test]
    fn data_exhaustion_cannot_spend_control_or_progress() {
        let budgets = budgets();
        let _data = budgets.data.clone().try_acquire_many_owned(64).unwrap();
        let _bytes = budgets
            .data_bytes
            .clone()
            .try_acquire_many_owned(32 * CONNECTION_BYTES)
            .unwrap();
        let _handshakes = budgets
            .data_handshakes
            .clone()
            .try_acquire_many_owned(16)
            .unwrap();
        assert!(budgets.control.clone().try_acquire_owned().is_ok());
        assert!(
            budgets
                .progress_handshakes
                .clone()
                .try_acquire_owned()
                .is_ok()
        );
        assert!(
            budgets
                .progress_bytes
                .clone()
                .try_acquire_many_owned(CONNECTION_BYTES)
                .is_ok()
        );
    }
}
