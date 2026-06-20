// Copyright (C) 2026 The Android Open Source Project
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use binder::BinderFeatures;
use binder::ExceptionCode;
use binder::Interface;
use binder::Status;
use binder::Strong;
use binder_tokio::Tokio;
use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateClientApi::BpPowerStateClientApi;
use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateClientApi::IPowerStateClientApi;
use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateClientApi::IPowerStateClientApiAsync;
use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateReportListener::BnPowerStateReportListener;
use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateReportListener::IPowerStateReportListener;
use google_sdv_vpm::aidl::google::sdv::vpm::PowerStateReport::PowerStateReport;
use log::{error, info};
use mockall::automock;
use persistent_binder_async::{BinderConnectionManagerAsync, PersistentBinderAsync};
use sdv_status_rs::derive;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PowerState {
    Uninitialized,
    Suspended,
    Running,
    ShuttingDown,
}

#[derive(Clone, Copy)]
pub struct PowerStateInfo {
    pub stage: PowerState,
    pub last_resume_time: Option<SystemTime>,
}
impl Default for PowerStateInfo {
    fn default() -> Self {
        Self { stage: PowerState::Uninitialized, last_resume_time: None }
    }
}

pub struct PowerStateReceiverFactoryImpl {
    rx: watch::Receiver<PowerStateInfo>,
    connection_task:
        tokio::task::JoinHandle<Arc<PersistentBinderAsync<dyn IPowerStateClientApiAsync<Tokio>>>>,
}

impl Drop for PowerStateReceiverFactoryImpl {
    fn drop(&mut self) {
        self.connection_task.abort();
    }
}

async fn get_vpm_binder_service() -> Strong<dyn IPowerStateClientApiAsync<Tokio>> {
    let descriptor =
        <BpPowerStateClientApi as IPowerStateClientApi>::get_descriptor().to_owned() + "/default";
    loop {
        match binder_tokio::wait_for_interface::<dyn IPowerStateClientApiAsync<Tokio>>(&descriptor)
            .await
        {
            Ok(vpm_binder) => return vpm_binder,
            Err(e) => {
                error!("Failed to get IPowerStateClientApi interface, retrying: {e:?}");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
}

async fn subscribe_to_power_state_report(
    power_state_client_service: &Strong<dyn IPowerStateClientApiAsync<Tokio>>,
    power_state_report_listener: &Strong<dyn IPowerStateReportListener>,
) {
    let result = power_state_client_service
        .subscribeToPowerStateReport(power_state_report_listener)
        .await
        .and_then(|power_state_report| {
            power_state_report_listener.onPowerStateReportChanged(power_state_report)
        });

    if let Err(e) = result {
        error!("Error subscribing to PowerStateReports: {e}");
    }
}

impl PowerStateReceiverFactoryImpl {
    async fn connect_persistently_to_vpm(
        vpm_connection: &dyn BinderConnectionManagerAsync<dyn IPowerStateClientApiAsync<Tokio>>,
        tx: watch::Sender<PowerStateInfo>,
    ) {
        let power_state_report_listener = BnPowerStateReportListener::new_binder(
            PowerStateUpdater::new(tx),
            BinderFeatures::default(),
        );

        // Subscribe initially
        {
            let binder_mutex = vpm_connection.get_binder();
            let vpm_binder_guard = binder_mutex.lock().await;
            if let Some(vpm_binder) = vpm_binder_guard.as_ref() {
                subscribe_to_power_state_report(vpm_binder, &power_state_report_listener).await;
            }
        }

        vpm_connection
            .set_reconnect_listener(Box::new(move |vpm_binder| {
                info!("Re-subscribing to PowerStateReports");
                let vpm_binder = Strong::clone(vpm_binder);
                let power_state_report_listener = Strong::clone(&power_state_report_listener);
                Box::pin(async move {
                    subscribe_to_power_state_report(&vpm_binder, &power_state_report_listener)
                        .await;
                })
            }))
            .await;
    }

    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(PowerStateInfo::default());
        let connection_task = tokio::spawn(async move {
            let vpm_connection = PersistentBinderAsync::new(|| {
                Box::pin(async { Ok(get_vpm_binder_service().await) })
            })
            .await
            .expect("Binder fetcher wrapped in Ok(), never fails");

            Self::connect_persistently_to_vpm(vpm_connection.as_ref(), tx).await;
            vpm_connection
        });

        Self { rx, connection_task }
    }
}

#[automock]
pub trait PowerStateReceiverFactory: Send + Sync {
    fn create_receiver(&self) -> watch::Receiver<PowerStateInfo>;
}

impl PowerStateReceiverFactory for PowerStateReceiverFactoryImpl {
    fn create_receiver(&self) -> watch::Receiver<PowerStateInfo> {
        watch::Receiver::clone(&self.rx) // smart pointer clone, cheap
    }
}

struct PowerStateUpdater {
    tx: watch::Sender<PowerStateInfo>,
}

impl PowerStateUpdater {
    fn new(tx: watch::Sender<PowerStateInfo>) -> Self {
        Self { tx }
    }

    fn update(&self, power_event: &PowerStateReport) -> Result<(), &str> {
        let mut res = Ok(());
        info!("Received VPM report: {power_event:?}");
        self.tx.send_modify(|state| match power_event {
            &PowerStateReport::SUSPEND_TO_RAM_POST_FINISH
            | &PowerStateReport::SUSPEND_TO_DISK_POST_FINISH => {
                state.stage = PowerState::Suspended;
            }
            &PowerStateReport::SUSPEND_TO_RAM_EXIT | &PowerStateReport::SUSPEND_TO_DISK_EXIT => {
                state.last_resume_time = Some(SystemTime::now());
                state.stage = PowerState::Running;
            }
            &PowerStateReport::POWER_OFF_POST_FINISH => {
                state.stage = PowerState::ShuttingDown;
            }
            &PowerStateReport::REPORT_UNSPECIFIED => {
                res = Err("Unexpected VPM State transition");
            }
            _ => {
                state.stage = PowerState::Running;
            }
        });
        res
    }
}

impl Interface for PowerStateUpdater {}

#[allow(non_snake_case)]
impl IPowerStateReportListener for PowerStateUpdater {
    fn onPowerStateReportChanged(
        &self,
        power_state_report: PowerStateReport,
    ) -> binder::Result<()> {
        self.update(&power_state_report)
            .map_err(|err| Status::new_exception_str(ExceptionCode::ILLEGAL_STATE, Some(err)))
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;
    use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateClientApi::IPowerStateClientApi;
    use google_sdv_vpm::aidl::google::sdv::vpm::IPowerStateReportListener::MockIPowerStateReportListener;
    use mockall::mock;
    use mockall::predicate;
    use persistent_binder_async::MockBinderConnectionManagerAsync;
    use std::sync::Arc;
    use tokio::sync::watch;

    const VPM_MOCK_POWER_STATE: PowerStateReport = PowerStateReport::ON;
    mock! {
        pub PowerStateClientApiInner {
            fn subscribeToPowerStateReport(&self) -> binder::Result<PowerStateReport>;
        }
    }

    pub struct MockPowerStateClientApi {
        pub inner: MockPowerStateClientApiInner,
    }

    impl MockPowerStateClientApi {
        pub fn new() -> Self {
            Self { inner: MockPowerStateClientApiInner::new() }
        }
    }

    impl binder::Interface for MockPowerStateClientApi {}

    impl IPowerStateClientApiAsync<Tokio> for MockPowerStateClientApi {
        fn subscribeToPowerStateReport(
            &self,
            _listener: &Strong<dyn IPowerStateReportListener>,
        ) -> binder::BoxFuture<'_, binder::Result<PowerStateReport>> {
            let res = self.inner.subscribeToPowerStateReport();
            Box::pin(async move { res })
        }
    }

    impl IPowerStateClientApi for MockPowerStateClientApi {
        fn subscribeToPowerStateReport(
            &self,
            _listener: &Strong<dyn IPowerStateReportListener>,
        ) -> binder::Result<PowerStateReport> {
            self.inner.subscribeToPowerStateReport()
        }
    }

    #[tokio::test]
    async fn test_subscribe_power_state_report_subscribes_and_also_reports_current_power_state_to_listener()
     {
        let mut mock_power_state_client = MockPowerStateClientApi::new();
        mock_power_state_client
            .inner
            .expect_subscribeToPowerStateReport()
            .times(1)
            .returning(|| Ok(PowerStateReport::ON));
        let mock_power_state_client = Strong::new(
            Box::new(mock_power_state_client) as Box<dyn IPowerStateClientApiAsync<Tokio>>
        );

        let mut mock_listener = MockIPowerStateReportListener::new();
        mock_listener
            .expect_onPowerStateReportChanged()
            .with(predicate::eq(VPM_MOCK_POWER_STATE))
            .times(1)
            .returning(|_| Ok(()));
        let mock_listener =
            Strong::new(Box::new(mock_listener) as Box<dyn IPowerStateReportListener>);

        subscribe_to_power_state_report(&mock_power_state_client, &mock_listener).await;
    }

    #[tokio::test]
    async fn coverage_test_connect_persistently_to_vpm() {
        let (tx, _rx) = watch::channel(PowerStateInfo::default());
        let mut mock_power_state_client = MockPowerStateClientApi::new();
        mock_power_state_client
            .inner
            .expect_subscribeToPowerStateReport()
            .times(1)
            .returning(|| Ok(PowerStateReport::ON));

        let mock_power_state_client_strong: Strong<dyn IPowerStateClientApiAsync<Tokio>> =
            Strong::new(
                Box::new(mock_power_state_client) as Box<dyn IPowerStateClientApiAsync<Tokio>>
            );

        let mut mock_connection = MockBinderConnectionManagerAsync::new();
        let binder_arc = Arc::new(tokio::sync::Mutex::new(Some(mock_power_state_client_strong)));

        mock_connection.expect_get_binder().return_const(binder_arc);
        mock_connection.expect_set_reconnect_listener().times(1).returning(|_| ());

        PowerStateReceiverFactoryImpl::connect_persistently_to_vpm(&mock_connection, tx).await;
    }

    #[test]
    fn test_power_state_updater_initial_state() {
        let (tx, rx) = watch::channel(PowerStateInfo::default());
        let _updater = PowerStateUpdater::new(tx);

        assert!(matches!(rx.borrow().stage, PowerState::Uninitialized));
    }

    #[test]
    fn test_power_state_updater_uninitialized_to_running() {
        let (tx, rx) = watch::channel(PowerStateInfo::default());
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::POWER_OFF_EXIT).unwrap();
        assert!(matches!(rx.borrow().stage, PowerState::Running));
    }

    #[test]
    fn test_power_state_updater_running_to_suspended() {
        let (tx, rx) = watch::channel(PowerStateInfo {
            stage: PowerState::Running,
            last_resume_time: Some(SystemTime::now()),
        });
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::SUSPEND_TO_RAM_POST_FINISH).unwrap();
        assert!(matches!(rx.borrow().stage, PowerState::Suspended));
    }

    #[test]
    fn test_power_state_updater_suspended_to_running() {
        let (tx, rx) =
            watch::channel(PowerStateInfo { stage: PowerState::Suspended, last_resume_time: None });
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::SUSPEND_TO_RAM_EXIT).unwrap();
        assert!(matches!(rx.borrow().stage, PowerState::Running));
    }

    #[test]
    fn test_power_state_updater_and_an_invalid_transition() {
        let (tx, rx) =
            watch::channel(PowerStateInfo { stage: PowerState::Suspended, last_resume_time: None });
        let updater = PowerStateUpdater::new(tx);

        let result = updater.update(&PowerStateReport::REPORT_UNSPECIFIED);
        assert!(result.is_err());
        assert!(matches!(rx.borrow().stage, PowerState::Suspended));
    }

    #[test]
    fn test_power_state_updater_running_no_change() {
        let (tx, rx) = watch::channel(PowerStateInfo {
            stage: PowerState::Running,
            last_resume_time: Some(SystemTime::now()),
        });
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::ON).unwrap();
        assert!(matches!(rx.borrow().stage, PowerState::Running));
    }

    #[test]
    fn test_power_state_updater_to_shutting_down() {
        let (tx, rx) = watch::channel(PowerStateInfo {
            stage: PowerState::Running,
            last_resume_time: Some(SystemTime::now()),
        });
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::POWER_OFF_POST_FINISH).unwrap();
        assert!(matches!(rx.borrow().stage, PowerState::ShuttingDown));
    }

    #[test]
    fn test_power_state_updater_shutting_down_to_running() {
        let (tx, rx) = watch::channel(PowerStateInfo {
            stage: PowerState::ShuttingDown,
            last_resume_time: None,
        });
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::ON).unwrap();
        assert!(matches!(rx.borrow().stage, PowerState::Running));
    }

    #[test]
    fn last_resume_time_get_updated_when_system_resumes() {
        let (tx, rx) = watch::channel(PowerStateInfo {
            stage: PowerState::ShuttingDown,
            last_resume_time: None,
        });
        let updater = PowerStateUpdater::new(tx);

        updater.update(&PowerStateReport::ON).unwrap();
        assert!(rx.borrow().last_resume_time.is_none());

        updater.update(&PowerStateReport::SUSPEND_TO_RAM_EXIT).unwrap();
        assert!(rx.borrow().last_resume_time.is_some());
    }
}
