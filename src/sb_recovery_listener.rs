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
use google_sdv_orchestration::aidl::google::sdv::orchestration::IOrchestrationAgent::BpOrchestrationAgent;
use google_sdv_orchestration::aidl::google::sdv::orchestration::IOrchestrationAgent::IOrchestrationAgent;
use google_sdv_orchestration::aidl::google::sdv::orchestration::IOrchestrationAgent::IOrchestrationAgentAsync;
use google_sdv_orchestration::aidl::google::sdv::orchestration::ServiceBundleInstanceRecoveryState::ServiceBundleInstanceRecoveryState;
use google_sdv_orchestration::aidl::google::sdv::orchestration::ServiceBundleInstanceLifecycleState::ServiceBundleInstanceLifecycleState;
use google_sdv_orchestration::aidl::google::sdv::orchestration::IServiceBundleInstanceStateChangeListener::BnServiceBundleInstanceStateChangeListener;
use google_sdv_orchestration::aidl::google::sdv::orchestration::IServiceBundleInstanceStateChangeListener::IServiceBundleInstanceStateChangeListener;
use google_sdv_identity::aidl::google::sdv::identity::ServiceFqin::ServiceFqin as AidlServiceFqin;
use log::{error, info};
use persistent_binder_async::{BinderConnectionManagerAsync, PersistentBinderAsync};
use sdv_comms::id::ServiceFqin;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use std::sync::Arc;

use crate::sb_recovery_monitor::SBLifecycleState;
use crate::sb_recovery_monitor::SBOrchestrationState;
use crate::sb_recovery_monitor::SBRecoveryState;

/// Represents a change in a service bundle's instance state.
#[derive(Debug, Clone)]
pub struct ServiceBundleRecoveryEvent {
    pub fqin: ServiceFqin,
    pub state: SBOrchestrationState,
}

pub struct SbRecoveryEventSourceImpl {
    setup_task: JoinHandle<Arc<PersistentBinderAsync<dyn IOrchestrationAgentAsync<Tokio>>>>,
}

impl Drop for SbRecoveryEventSourceImpl {
    fn drop(&mut self) {
        self.setup_task.abort();
    }
}

async fn get_orchestrator_binder_service() -> Strong<dyn IOrchestrationAgentAsync<Tokio>> {
    let descriptor =
        <BpOrchestrationAgent as IOrchestrationAgent>::get_descriptor().to_owned() + "/default";
    loop {
        match binder_tokio::wait_for_interface::<dyn IOrchestrationAgentAsync<Tokio>>(&descriptor)
            .await
        {
            Ok(orchestrator_agent) => return orchestrator_agent,
            Err(e) => {
                error!("Failed to get IOrchestrationAgent interface, retrying: {e:?}");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }
}

async fn subscribe_to_recovery_events(
    orchestrator_agent_service: &Strong<dyn IOrchestrationAgentAsync<Tokio>>,
    recovery_event_listener: &Strong<dyn IServiceBundleInstanceStateChangeListener>,
) {
    let result = orchestrator_agent_service
        .registerServiceBundleInstanceStateChangeListener(recovery_event_listener)
        .await;

    if let Err(e) = result {
        error!("Error subscribing to ServiceBundleInstanceRecoveryState changes: {e}");
    }
}

impl SbRecoveryEventSourceImpl {
    async fn connect_persistently_to_orchestrator(
        orchestrator_connection: &dyn BinderConnectionManagerAsync<
            dyn IOrchestrationAgentAsync<Tokio>,
        >,
        listener: Strong<dyn IServiceBundleInstanceStateChangeListener>,
    ) {
        let listener_clone = listener.clone();

        // Subscribe initially
        {
            let binder_mutex = orchestrator_connection.get_binder();
            let orchestrator_binder_guard = binder_mutex.lock().await;
            if let Some(orchestrator_binder) = orchestrator_binder_guard.as_ref() {
                subscribe_to_recovery_events(orchestrator_binder, &listener).await;
            }
        }

        orchestrator_connection
            .set_reconnect_listener(Box::new(move |orchestrator_binder| {
                info!("Re-subscribing to ServiceBundleInstanceRecoveryState changes");
                let orchestrator_binder = orchestrator_binder.clone();
                let listener = listener_clone.clone();
                Box::pin(async move {
                    subscribe_to_recovery_events(&orchestrator_binder, &listener).await;
                })
            }))
            .await;
    }

    // We expect less than 100 bundles changing state at instant in time:
    const SB_EVENTS_BUFFER_SIZE: usize = 100;

    pub fn setup(vm_name: &'static str) -> (Self, mpsc::Receiver<ServiceBundleRecoveryEvent>) {
        let (tx, rx) = mpsc::channel(Self::SB_EVENTS_BUFFER_SIZE);
        let setup_task = tokio::spawn(async move {
            let orchestrator_connection = PersistentBinderAsync::new(|| {
                Box::pin(async { Ok(get_orchestrator_binder_service().await) })
            })
            .await
            .expect("Binder fetcher wrapped in Ok(), never fails");

            let listener = BnServiceBundleInstanceStateChangeListener::new_binder(
                RecoveryEventCallback { tx, vm_name },
                BinderFeatures::default(),
            );

            Self::connect_persistently_to_orchestrator(orchestrator_connection.as_ref(), listener)
                .await;
            orchestrator_connection
        });

        (Self { setup_task }, rx)
    }
}

struct RecoveryEventCallback {
    tx: mpsc::Sender<ServiceBundleRecoveryEvent>,
    vm_name: &'static str,
}

impl Interface for RecoveryEventCallback {}

#[allow(non_snake_case)]
impl IServiceBundleInstanceStateChangeListener for RecoveryEventCallback {
    fn onServiceBundleInstanceStateChanged(
        &self,
        aidl_fqin: &AidlServiceFqin,
        new_recovery_state: ServiceBundleInstanceRecoveryState,
        expected_lifecycle_state: ServiceBundleInstanceLifecycleState,
    ) -> binder::Result<()> {
        let event = ServiceBundleRecoveryEvent {
            fqin: ServiceFqin::from_aidl(aidl_fqin, self.vm_name),
            state: SBOrchestrationState::from(&new_recovery_state, &expected_lifecycle_state)?,
        };
        self.tx.blocking_send(event).map_err(|err| {
            error!("Unexpected consumer of SB recovery events dropped! {err}");
            Status::new_exception_str(
                ExceptionCode::ILLEGAL_STATE,
                Some("mpsc processing SB events dropped!"),
            )
        })
    }
}

trait FromAidlFqin {
    fn from_aidl(aidl_fqin: &AidlServiceFqin, vm_name: &str) -> Self;
}

impl FromAidlFqin for ServiceFqin {
    fn from_aidl(aidl_fqin: &AidlServiceFqin, vm_name: &str) -> Self {
        ServiceFqin::builder()
            .sdv_vm_name(vm_name)
            .sdv_package_name(&aidl_fqin.sdvPackageName)
            .service_bundle_name(&aidl_fqin.serviceBundleName)
            .service_instance_name(&aidl_fqin.serviceInstanceName)
            .build()
            .expect("Converting validated AIDL fqin struct to ServiceFqin")
    }
}

impl SBOrchestrationState {
    fn from(
        aidl_recovery_state: &ServiceBundleInstanceRecoveryState,
        aidl_lifecycle_state: &ServiceBundleInstanceLifecycleState,
    ) -> Result<Self, binder::Status> {
        let recovery_state = match aidl_recovery_state {
            &ServiceBundleInstanceRecoveryState::OPERATIONAL => Ok(SBRecoveryState::Normal),
            &ServiceBundleInstanceRecoveryState::RETRYING => Ok(SBRecoveryState::Recovering),
            &ServiceBundleInstanceRecoveryState::RETRY_FAILED => {
                Ok(SBRecoveryState::FailedRecovery)
            }
            bad_value => Err(Status::new_exception_str(
                ExceptionCode::ILLEGAL_STATE,
                Some(format!("Illegal enum value received from orch binder: {:?}", bad_value)),
            )),
        }?;

        let lifecycle_state = match aidl_lifecycle_state {
            &ServiceBundleInstanceLifecycleState::CREATED => Ok(SBLifecycleState::Created),
            &ServiceBundleInstanceLifecycleState::STARTED => Ok(SBLifecycleState::Started),
            &ServiceBundleInstanceLifecycleState::DESTROYED => Ok(SBLifecycleState::Destroyed),
            bad_value => Err(Status::new_exception_str(
                ExceptionCode::ILLEGAL_STATE,
                Some(format!("Illegal enum value received from orch binder: {:?}", bad_value)),
            )),
        }?;

        Ok(SBOrchestrationState { recovery_state, lifecycle_state })
    }
}

#[cfg(test)]
#[allow(non_snake_case)]
mod tests {
    use super::*;
    use google_sdv_orchestration::aidl::google::sdv::orchestration::IOrchestrationAgent::{
        IOrchestrationAgent, IOrchestrationAgentAsyncServer,
    };
    use persistent_binder_async::MockBinderConnectionManagerAsync;
    use std::sync::Arc;
    use google_sdv_orchestration::aidl::google::sdv::orchestration::IServiceBundleInstanceStateChangeListener::MockIServiceBundleInstanceStateChangeListener;
    use mockall::mock;
    use binder::BinderFeatures;

    mock! {
        pub OrchestrationAgentInner {
            fn registerServiceBundleInstanceStateChangeListener(&self) -> binder::Result<()>;
            fn unregisterServiceBundleInstanceStateChangeListener(&self) -> binder::Result<()>;
        }
    }

    pub struct MockOrchestrationAgent {
        pub inner: MockOrchestrationAgentInner,
    }

    impl MockOrchestrationAgent {
        pub fn new() -> Self {
            Self { inner: MockOrchestrationAgentInner::new() }
        }
    }

    impl binder::Interface for MockOrchestrationAgent {}

    impl IOrchestrationAgentAsync<Tokio> for MockOrchestrationAgent {
        fn registerServiceBundleInstanceStateChangeListener(
            &self,
            _listener: &Strong<dyn IServiceBundleInstanceStateChangeListener>,
        ) -> binder::BoxFuture<'_, binder::Result<()>> {
            let res = self.inner.registerServiceBundleInstanceStateChangeListener();
            Box::pin(async move { res })
        }

        fn unregisterServiceBundleInstanceStateChangeListener(
            &self,
        ) -> binder::BoxFuture<'_, binder::Result<()>> {
            let res = self.inner.unregisterServiceBundleInstanceStateChangeListener();
            Box::pin(async move { res })
        }
    }

    impl IOrchestrationAgent for MockOrchestrationAgent {
        fn registerServiceBundleInstanceStateChangeListener(
            &self,
            _listener: &Strong<dyn IServiceBundleInstanceStateChangeListener>,
        ) -> binder::Result<()> {
            self.inner.registerServiceBundleInstanceStateChangeListener()
        }

        fn unregisterServiceBundleInstanceStateChangeListener(&self) -> binder::Result<()> {
            self.inner.unregisterServiceBundleInstanceStateChangeListener()
        }
    }

    #[async_trait::async_trait]
    impl IOrchestrationAgentAsyncServer for MockOrchestrationAgent {
        async fn registerServiceBundleInstanceStateChangeListener(
            &self,
            _listener: &Strong<dyn IServiceBundleInstanceStateChangeListener>,
        ) -> binder::Result<()> {
            self.inner.registerServiceBundleInstanceStateChangeListener()
        }

        async fn unregisterServiceBundleInstanceStateChangeListener(&self) -> binder::Result<()> {
            self.inner.unregisterServiceBundleInstanceStateChangeListener()
        }
    }

    #[tokio::test]
    async fn test_subscribe_to_recovery_events_registers_listener() {
        let mut mock_orchestrator_agent = MockOrchestrationAgent::new();
        mock_orchestrator_agent
            .inner
            .expect_registerServiceBundleInstanceStateChangeListener()
            .times(1)
            .returning(|| Ok(()));
        let mock_orchestrator_agent = Strong::new(
            Box::new(mock_orchestrator_agent) as Box<dyn IOrchestrationAgentAsync<Tokio>>
        );

        let mock_listener = MockIServiceBundleInstanceStateChangeListener::new();
        let mock_listener = Strong::new(
            Box::new(mock_listener) as Box<dyn IServiceBundleInstanceStateChangeListener>
        );

        subscribe_to_recovery_events(&mock_orchestrator_agent, &mock_listener).await;
    }

    #[tokio::test]
    async fn test_connection_to_orchestrator_is_persistent() {
        let mut mock_orchestrator_agent = MockOrchestrationAgent::new();
        mock_orchestrator_agent
            .inner
            .expect_registerServiceBundleInstanceStateChangeListener()
            .times(1)
            .returning(|| Ok(()));

        let mock_orchestrator_agent_strong: Strong<dyn IOrchestrationAgentAsync<Tokio>> =
            Strong::new(
                Box::new(mock_orchestrator_agent) as Box<dyn IOrchestrationAgentAsync<Tokio>>
            );

        let mut mock_connection = MockBinderConnectionManagerAsync::new();
        let binder_arc = Arc::new(tokio::sync::Mutex::new(Some(mock_orchestrator_agent_strong)));

        mock_connection.expect_get_binder().return_const(binder_arc);
        mock_connection.expect_set_reconnect_listener().times(1).returning(|_| ());

        let dummy_listener = BnServiceBundleInstanceStateChangeListener::new_binder(
            DummyListener,
            BinderFeatures::default(),
        );

        SbRecoveryEventSourceImpl::connect_persistently_to_orchestrator(
            &mock_connection,
            dummy_listener,
        )
        .await;
    }

    #[tokio::test]
    async fn test_recovery_event_callback_on_service_bundle_instance_state_changed() {
        let (tx, mut rx) = mpsc::channel(1);
        let expected_vm_name = "correct-vm";
        let callback = RecoveryEventCallback { tx, vm_name: expected_vm_name };

        let aidl_fqin = AidlServiceFqin {
            sdvVmName: "wrong-vm-from-binder".to_string(),
            sdvPackageName: "com.android.sdv.sample.oem.health.monitored".to_string(),
            serviceBundleName: "SampleHMBundle".to_string(),
            serviceInstanceName: "test1".to_string(),
        };

        {
            let aidl_fqin = aidl_fqin.clone();
            tokio::task::spawn_blocking(move || {
                callback
                    .onServiceBundleInstanceStateChanged(
                        &aidl_fqin,
                        ServiceBundleInstanceRecoveryState::OPERATIONAL,
                        ServiceBundleInstanceLifecycleState::CREATED,
                    )
                    .unwrap()
            });
        }

        let received_event = rx.recv().await.unwrap();
        assert_eq!(received_event.fqin.get_sdv_vm_name(), expected_vm_name);
        assert_ne!(received_event.fqin.get_sdv_vm_name(), aidl_fqin.sdvVmName);
        assert_eq!(received_event.state.recovery_state, SBRecoveryState::Normal);
    }

    #[test]
    fn test_sborchestrationstate_from_all_states() {
        // Test valid conversions
        let operational_created = SBOrchestrationState::from(
            &ServiceBundleInstanceRecoveryState::OPERATIONAL,
            &ServiceBundleInstanceLifecycleState::CREATED,
        )
        .unwrap();
        assert_eq!(operational_created.recovery_state, SBRecoveryState::Normal);
        assert_eq!(operational_created.lifecycle_state, SBLifecycleState::Created);

        let retrying_started = SBOrchestrationState::from(
            &ServiceBundleInstanceRecoveryState::RETRYING,
            &ServiceBundleInstanceLifecycleState::STARTED,
        )
        .unwrap();
        assert_eq!(retrying_started.recovery_state, SBRecoveryState::Recovering);
        assert_eq!(retrying_started.lifecycle_state, SBLifecycleState::Started);

        let failed_destroyed = SBOrchestrationState::from(
            &ServiceBundleInstanceRecoveryState::RETRY_FAILED,
            &ServiceBundleInstanceLifecycleState::DESTROYED,
        )
        .unwrap();
        assert_eq!(failed_destroyed.recovery_state, SBRecoveryState::FailedRecovery);
        assert_eq!(failed_destroyed.lifecycle_state, SBLifecycleState::Destroyed);

        // Test invalid recovery state
        assert!(SBOrchestrationState::from(
            &ServiceBundleInstanceRecoveryState::SERVICE_BUNDLE_INSTANCE_RECOVERY_STATE_UNSPECIFIED,
            &ServiceBundleInstanceLifecycleState::CREATED
        )
        .is_err());
        assert!(
            SBOrchestrationState::from(
                &ServiceBundleInstanceRecoveryState(99),
                &ServiceBundleInstanceLifecycleState::CREATED
            )
            .is_err()
        );

        // Test invalid lifecycle state
        assert!(SBOrchestrationState::from(
            &ServiceBundleInstanceRecoveryState::OPERATIONAL,
            &ServiceBundleInstanceLifecycleState::SERVICE_BUNDLE_INSTANCE_LIFECYCLE_STATE_UNSPECIFIED
        )
        .is_err());
        assert!(
            SBOrchestrationState::from(
                &ServiceBundleInstanceRecoveryState::OPERATIONAL,
                &ServiceBundleInstanceLifecycleState(99)
            )
            .is_err()
        );
    }

    struct DummyListener;
    impl binder::Interface for DummyListener {}
    impl IServiceBundleInstanceStateChangeListener for DummyListener {
        fn onServiceBundleInstanceStateChanged(
            &self,
            _aidl_fqin: &AidlServiceFqin,
            _new_recovery_state: ServiceBundleInstanceRecoveryState,
            _expected_lifecycle_state: ServiceBundleInstanceLifecycleState,
        ) -> binder::Result<()> {
            Ok(())
        }
    }
}
