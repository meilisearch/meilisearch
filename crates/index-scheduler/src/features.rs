use std::sync::{Arc, RwLock};

use meilisearch_types::features::{InstanceTogglableFeatures, RuntimeTogglableFeatures};
use meilisearch_types::heed::types::{SerdeJson, Str};
use meilisearch_types::heed::{Database, DatabaseOpener, RwTxn, WithoutTls};
use meilisearch_types::network::route::Status;
use meilisearch_types::network::{Network, RemoteAvailability};

use crate::error::FeatureNotEnabledError;
use crate::Result;

/// The number of database used by features
const NUMBER_OF_DATABASES: u32 = 1;
/// Database const names for the `FeatureData`.
mod db_name {
    pub const EXPERIMENTAL_FEATURES: &str = "experimental-features";
}

mod db_keys {
    pub const EXPERIMENTAL_FEATURES: &str = "experimental-features";
    pub const NETWORK: &str = "network";
}

#[derive(Clone)]
pub(crate) struct FeatureData<'e> {
    persisted: Database<'e, Str, SerdeJson<RuntimeTogglableFeatures>>,
    runtime: Arc<RwLock<RuntimeTogglableFeatures>>,
    network: Arc<RwLock<Network>>,
    remote_availability: Arc<RemoteAvailability>,
}

#[derive(Debug, Clone, Copy)]
pub struct RoFeatures {
    runtime: RuntimeTogglableFeatures,
}

impl RoFeatures {
    fn new(data: &FeatureData) -> Self {
        let runtime = data.runtime_features();
        Self { runtime }
    }

    pub fn from_runtime_features(features: RuntimeTogglableFeatures) -> Self {
        Self { runtime: features }
    }

    pub fn runtime_features(&self) -> RuntimeTogglableFeatures {
        self.runtime
    }

    pub fn legacy_search(&self) -> bool {
        self.runtime.legacy_search.unwrap_or(false)
    }

    pub fn queue_documents_fetch(&self) -> bool {
        !self.runtime.disable_documents_fetch_queue
    }

    pub fn check_metrics(&self) -> Result<()> {
        if self.runtime.metrics {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action: "Getting metrics",
                feature: "metrics",
                issue_link: "https://github.com/meilisearch/product/discussions/625",
            }
            .into())
        }
    }

    pub fn check_logs_route(&self) -> Result<()> {
        if self.runtime.logs_route {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action: "Modifying logs through the `/logs/*` routes",
                feature: "logs route",
                issue_link: "https://github.com/orgs/meilisearch/discussions/721",
            }
            .into())
        }
    }

    pub fn check_tasks_streaming_route(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.tasks_streaming_route {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "tasks_streaming_route",
                issue_link: "https://github.com/orgs/meilisearch/discussions/889",
            }
            .into())
        }
    }

    pub fn check_mcp_route(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.mcp_route {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "mcp_route",
                issue_link: "https://github.com/orgs/meilisearch/discussions/892",
            }
            .into())
        }
    }

    pub fn check_edit_documents_by_function(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.edit_documents_by_function {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "edit documents by function",
                issue_link: "https://github.com/orgs/meilisearch/discussions/762",
            }
            .into())
        }
    }

    pub fn check_contains_filter(&self) -> Result<()> {
        if self.runtime.contains_filter {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action: "Using `CONTAINS` in a filter",
                feature: "contains filter",
                issue_link: "https://github.com/orgs/meilisearch/discussions/763",
            }
            .into())
        }
    }

    pub fn check_dynamic_search_rules(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.dynamic_search_rules {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "dynamic search rules",
                issue_link: "https://github.com/orgs/meilisearch/discussions/884",
            }
            .into())
        }
    }

    pub fn check_personalization(&self, disabled_action: &'static str) -> Result<()> {
        wip::fixme!("add personalization feature");
        Ok(())
    }

    pub fn check_network(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.network {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "network",
                issue_link: "https://github.com/orgs/meilisearch/discussions/805",
            }
            .into())
        }
    }

    pub fn check_get_task_documents_route(&self) -> Result<()> {
        if self.runtime.get_task_documents_route {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action: "Getting the documents of an enqueued task",
                feature: "get task documents route",
                issue_link: "https://github.com/orgs/meilisearch/discussions/808",
            }
            .into())
        }
    }

    pub fn check_task_queue_compaction_route(&self) -> Result<()> {
        if self.runtime.task_queue_compaction_route {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action: "Using the /tasks/compact route",
                feature: "task queue compaction route",
                issue_link: "https://github.com/orgs/meilisearch/discussions/883",
            }
            .into())
        }
    }

    pub fn check_composite_embedders(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.composite_embedders {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "composite embedders",
                issue_link: "https://github.com/orgs/meilisearch/discussions/816",
            }
            .into())
        }
    }

    pub fn check_chat_completions(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.chat_completions {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "chat completions",
                issue_link: "https://github.com/orgs/meilisearch/discussions/835",
            }
            .into())
        }
    }

    pub fn check_multimodal(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.multimodal {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "multimodal",
                issue_link: "https://github.com/orgs/meilisearch/discussions/846",
            }
            .into())
        }
    }

    pub fn check_foreign_keys_setting(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.foreign_keys {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "foreign_keys",
                issue_link: "https://github.com/orgs/meilisearch/discussions/873",
            }
            .into())
        }
    }

    pub fn check_render_route(&self, disabled_action: &'static str) -> Result<()> {
        if self.runtime.render_route {
            Ok(())
        } else {
            Err(FeatureNotEnabledError {
                disabled_action,
                feature: "render_route",
                issue_link: "https://github.com/orgs/meilisearch/discussions/888",
            }
            .into())
        }
    }
}

impl<'e> FeatureData<'e> {
    pub(crate) const fn nb_db() -> u32 {
        NUMBER_OF_DATABASES
    }

    pub(crate) fn used_size(&self, rtxn: &meilisearch_types::heed::RoTxn) -> Result<u64> {
        Ok(self.persisted.stat(rtxn)?.non_free_page_size() as u64)
    }

    pub fn new(
        dbo: &DatabaseOpener<'e, WithoutTls>,
        wtxn: &mut RwTxn<'e>,
        instance_features: InstanceTogglableFeatures,
    ) -> Result<Self> {
        let runtime_features_db =
            dbo.create_database(wtxn, Some(db_name::EXPERIMENTAL_FEATURES))?;

        let persisted_features: RuntimeTogglableFeatures =
            runtime_features_db.get(wtxn, db_keys::EXPERIMENTAL_FEATURES)?.unwrap_or_default();
        let InstanceTogglableFeatures {
            metrics,
            logs_route,
            tasks_streaming_route,
            contains_filter,
            legacy_search_as_default: legacy_search,
        } = instance_features;
        let runtime = Arc::new(RwLock::new(RuntimeTogglableFeatures {
            metrics: metrics || persisted_features.metrics,
            logs_route: logs_route || persisted_features.logs_route,
            tasks_streaming_route: tasks_streaming_route
                || persisted_features.tasks_streaming_route,
            contains_filter: contains_filter || persisted_features.contains_filter,
            legacy_search: persisted_features.legacy_search.or(Some(legacy_search)),
            ..persisted_features
        }));

        // Once this is stabilized, network should be stored along with webhooks in index-scheduler's persisted database
        let network_db = runtime_features_db.remap_data_type::<SerdeJson<Network>>();
        let network: Network = network_db.get(wtxn, db_keys::NETWORK)?.unwrap_or_default();

        Ok(Self {
            persisted: runtime_features_db,
            runtime,
            network: Arc::new(RwLock::new(network)),
            remote_availability: Arc::new(RemoteAvailability::new()),
        })
    }

    pub fn put_runtime_features(
        &self,
        mut wtxn: RwTxn,
        features: RuntimeTogglableFeatures,
    ) -> Result<()> {
        self.persisted.put(&mut wtxn, db_keys::EXPERIMENTAL_FEATURES, &features)?;
        wtxn.commit()?;

        // safe to unwrap, the lock will only fail if:
        // 1. requested by the same thread concurrently -> it is called and released in methods that don't call each other
        // 2. there's a panic while the thread is held -> it is only used for an assignment here.
        let mut toggled_features = self.runtime.write().unwrap();
        *toggled_features = features;
        Ok(())
    }

    fn runtime_features(&self) -> RuntimeTogglableFeatures {
        // sound to unwrap, the lock will only fail if:
        // 1. requested by the same thread concurrently -> it is called and released in methods that don't call each other
        // 2. there's a panic while the thread is held -> it is only used for copying the data here
        *self.runtime.read().unwrap()
    }

    pub fn features(&self) -> RoFeatures {
        RoFeatures::new(self)
    }

    pub fn put_network(&self, mut wtxn: RwTxn, new_network: Network) -> Result<()> {
        self.persisted.remap_data_type::<SerdeJson<Network>>().put(
            &mut wtxn,
            db_keys::NETWORK,
            &new_network,
        )?;
        wtxn.commit()?;

        let mut network = self.network.write().unwrap();
        *network = new_network;
        Ok(())
    }

    pub fn network(&self) -> Network {
        let mut network = Network::clone(&*self.network.read().unwrap());
        for (remote_name, remote) in network.remotes.iter_mut() {
            remote.status = if self.remote_availability.is_available(remote_name) {
                Status::Available
            } else {
                Status::Unavailable
            };
        }
        network
    }

    pub fn remote_availability(&self) -> &RemoteAvailability {
        &self.remote_availability
    }
}

impl meilisearch_types::heed::OnCommit for FeatureData<'_> {
    type Committed = FeatureData<'static>;

    fn on_commit(self, token: &meilisearch_types::heed::CommitToken) -> Self::Committed {
        let Self { persisted, runtime, network, remote_availability } = self;
        FeatureData { persisted: persisted.on_commit(token), runtime, network, remote_availability }
    }
}
