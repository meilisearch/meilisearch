// The main Error type is large and boxing the large variant make the pattern matching fails
#![allow(clippy::result_large_err)]

/*!
This crate defines the index scheduler, which is responsible for:
1. Keeping references to meilisearch's indexes and mapping them to their
   user-defined names.
2. Scheduling tasks given by the user and executing them, in batch if possible.

When an `IndexScheduler` is created, a new thread containing a reference to the
scheduler is created. This thread runs the scheduler's run loop, where the
scheduler waits to be woken up to process new tasks. It wakes up when:

1. it is launched for the first time
2. a new task is registered
3. a batch of tasks has been processed

It is only within this thread that the scheduler is allowed to process tasks.
On the other hand, the publicly accessible methods of the scheduler can be
called asynchronously from any thread. These methods can either query the
content of the scheduler or enqueue new tasks.
*/

mod dump;
mod dynamic_search_rules;
pub mod error;
mod features;
pub mod filter;
mod index_mapper;
#[cfg(test)]
mod insta_snapshot;
mod lru;
mod processing;
mod queue;
mod scheduler;
#[cfg(test)]
mod test_utils;
pub mod timeouts;
pub mod upgrade;
mod utils;
pub mod uuid_codec;
pub mod versioning;

pub type Result<T, E = Error> = std::result::Result<T, E>;
pub type TaskId = u32;

use std::collections::{BTreeMap, HashMap};
use std::env::VarError;
use std::io::{self, BufReader, Read};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use byte_unit::Byte;
use dump::Dump;
pub use error::Error;
pub use features::RoFeatures;
use flate2::bufread::GzEncoder;
use flate2::Compression;
use meilisearch_auth::AuthFilter;
use meilisearch_types::batches::Batch;
use meilisearch_types::error::AuthenticationError;
use meilisearch_types::features::{
    ChatCompletionSettings, InstanceTogglableFeatures, RuntimeTogglableFeatures,
};
use meilisearch_types::heed::byteorder::BE;
use meilisearch_types::heed::types::{DecodeIgnore, SerdeJson, Str, I128};
use meilisearch_types::heed::{
    self, CommitOrAbort, Database, Env, OnCommit, RoTxn, RwTxn, Unspecified, WithoutTls,
};
use meilisearch_types::index_uid::UserIndex;
use meilisearch_types::milli::dynamic_search_rules::DsrFuel;
use meilisearch_types::milli::sharding::Shards;
use meilisearch_types::milli::update::{IndexerConfig, StaticIndexerConfig};
use meilisearch_types::milli::vector::json_template::JsonTemplate;
use meilisearch_types::milli::vector::{
    Embedder, EmbedderOptions, RuntimeEmbedder, RuntimeEmbedders, RuntimeFragment,
};
use meilisearch_types::milli::{self, Index};
use meilisearch_types::network::route::Status;
use meilisearch_types::network::{Network, RemoteAvailability};
use meilisearch_types::task_view::TaskView;
use meilisearch_types::tasks::network::{
    DbTaskNetwork, NetworkTopologyChange, Origin, TaskNetwork,
};
use meilisearch_types::tasks::{KindWithContent, Task};
use meilisearch_types::webhooks::{Webhook, WebhooksDumpView, WebhooksView};
use milli::vector::db::IndexEmbeddingConfig;
pub use queue::Query;
use queue::Queue;
use roaring::RoaringBitmap;
use scheduler::Scheduler;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokio::sync::broadcast::error::RecvError;
pub use utils::{ReqwestRequestWrapper, UreqRequestWrapper};
use uuid::Uuid;
use versioning::Versioning;

use crate::dynamic_search_rules::DynamicSearchRules;
use crate::error::{ErrorWithSchedulerHeedContext, HeedResultExt, IoResultExt};
use crate::index_mapper::IndexMapper;
use crate::processing::ProcessingTasks;
pub use crate::scheduler::ModifiedTasks;
use crate::utils::clamp_to_page_size;

pub(crate) type BEI128 = I128<BE>;

const TASK_SCHEDULER_SIZE_THRESHOLD_PERCENT_INT: u64 = 40;

mod db_name {
    pub const CHAT_SETTINGS: &str = "chat-settings";
    pub const PERSISTED: &str = "persisted";
    pub const DYNAMIC_SEARCH_RULES: &str = "dynamic-search-rules";
}

mod db_keys {
    pub const WEBHOOKS: &str = "webhooks";
}

#[derive(Debug)]
pub struct IndexSchedulerOptions {
    /// The path to the version file of Meilisearch.
    pub version_file_path: PathBuf,
    /// The path to the folder containing the auth LMDB env.
    pub auth_path: PathBuf,
    /// The path to the folder containing the task databases.
    pub tasks_path: PathBuf,
    /// The path to the file store containing the files associated to the tasks.
    pub update_file_path: PathBuf,
    /// The path to the folder containing meilisearch's indexes.
    pub indexes_path: PathBuf,
    /// The path to the folder containing the snapshots.
    pub snapshots_path: PathBuf,
    /// The path to the folder containing the dumps.
    pub dumps_path: PathBuf,
    /// The webhook url that was set by the CLI.
    pub cli_webhook_url: Option<String>,
    /// The Authorization header to send to the webhook URL that was set by the CLI.
    pub cli_webhook_authorization: Option<String>,
    /// The maximum size, in bytes, of the task index.
    pub task_db_size: usize,
    /// The size, in bytes, with which a meilisearch index is opened the first time of each meilisearch index.
    pub index_base_map_size: usize,
    /// Whether we open a meilisearch index with the MDB_WRITEMAP option or not.
    pub enable_mdb_writemap: bool,
    /// The size, in bytes, by which the map size of an index is increased when it resized due to being full.
    pub index_growth_amount: usize,
    /// The number of indexes that can be concurrently opened in memory.
    pub index_count: usize,
    /// Configuration used during indexing for each meilisearch index.
    pub indexer_config: Arc<StaticIndexerConfig>,
    /// Set to `true` iff the index scheduler is allowed to automatically
    /// batch tasks together, to process multiple tasks at once.
    pub autobatching_enabled: bool,
    /// The maximum number of tasks stored in the task queue before starting
    /// to auto schedule task deletions.
    pub max_number_of_tasks: usize,
    /// If the autobatcher is allowed to automatically batch tasks
    /// it will only batch this defined number of tasks at once.
    pub max_number_of_batched_tasks: usize,
    /// If the autobatcher is allowed to automatically batch tasks
    /// it will only batch this defined maximum size (in bytes) of tasks at once.
    pub batched_tasks_size_limit: u64,
    /// The maximum size of the default payload for exporting documents, in bytes
    pub export_default_payload_size_bytes: Byte,
    /// The experimental features enabled for this instance.
    pub instance_features: InstanceTogglableFeatures,
    /// The maximal number of entries in the search query cache of an embedder.
    ///
    /// 0 disables the cache.
    pub embedding_cache_cap: usize,
    /// IP policy for requests performed by the index scheduler.
    pub ip_policy: http_client::policy::IpPolicy,
    /// Fuel for Dynamic Search Rules
    pub dsr_fuel: DsrFuel,
}

/// Structure which holds meilisearch's indexes and schedules the tasks
/// to be performed on them.
pub struct IndexScheduler {
    /// The LMDB environment which the DBs are associated with.
    pub env: Env<WithoutTls>,

    /// The list of tasks currently processing
    pub(crate) processing_tasks: Arc<RwLock<ProcessingTasks>>,

    /// A database containing only the version of the index-scheduler
    pub version: versioning::Versioning<'static>,
    /// The queue containing both the tasks and the batches.
    pub queue: queue::Queue<'static>,
    /// In charge of creating, opening, storing and returning indexes.
    pub(crate) index_mapper: IndexMapper<'static>,
    /// In charge of fetching and setting the status of experimental features.
    features: features::FeatureData<'static>,

    /// Stores the custom chat prompts and other settings of the indexes.
    pub(crate) chat_settings: Database<'static, Str, SerdeJson<ChatCompletionSettings>>,

    /// Everything related to the processing of the tasks
    pub scheduler: scheduler::Scheduler,

    /// A database to store single-keyed data that is persisted across restarts.
    persisted: Database<'static, Str, Str>,

    /// A legacy database that used to store dynamic search rules before they became a dedicated index
    legacy_dsr: Database<'static, Unspecified, Unspecified>,

    /// Webhook, loaded and stored in the `persisted` database
    webhooks: Arc<Webhooks>,

    /// A map to retrieve the runtime representation of an embedder depending on its configuration.
    ///
    /// This map may return the same embedder object for two different indexes or embedder settings,
    /// but it will only do this if the embedder configuration options are the same, leading
    /// to the same embeddings for the same input text.
    embedders: Arc<RwLock<HashMap<EmbedderOptions, Arc<Embedder>>>>,

    /// The maximum size of the default payload for exporting documents, in bytes
    pub export_default_payload_size_bytes: Byte,

    // ================= test
    // The next entry is dedicated to the tests.
    /// Provide a way to set a breakpoint in multiple part of the scheduler.
    ///
    /// See [self.breakpoint()](`IndexScheduler::breakpoint`) for an explanation.
    #[cfg(test)]
    test_breakpoint_sdr: crossbeam_channel::Sender<(test_utils::Breakpoint, bool)>,

    /// A list of planned failures within the [`tick`](IndexScheduler::tick) method of the index scheduler.
    ///
    /// The first field is the iteration index and the second field identifies a location in the code.
    #[cfg(test)]
    planned_failures: Vec<(usize, test_utils::FailureLocation)>,

    /// A counter that is incremented before every call to [`tick`](IndexScheduler::tick)
    #[cfg(test)]
    run_loop_iteration: Arc<RwLock<usize>>,

    /// The tokio runtime used for asynchronous tasks.
    runtime: Option<tokio::runtime::Handle>,

    web_client: http_client::reqwest::Client,

    /// Fuel for dynamic search rules
    dsr_fuel: DsrFuel,
}

impl IndexScheduler {
    fn private_clone(&self) -> IndexScheduler {
        IndexScheduler {
            env: self.env.clone(),
            processing_tasks: self.processing_tasks.clone(),
            version: self.version.clone(),
            queue: self.queue.private_clone(),
            scheduler: self.scheduler.private_clone(),

            index_mapper: self.index_mapper.clone(),
            persisted: self.persisted,
            legacy_dsr: self.legacy_dsr,

            export_default_payload_size_bytes: self.export_default_payload_size_bytes,

            webhooks: self.webhooks.clone(),
            embedders: self.embedders.clone(),
            #[cfg(test)]
            test_breakpoint_sdr: self.test_breakpoint_sdr.clone(),
            #[cfg(test)]
            planned_failures: self.planned_failures.clone(),
            #[cfg(test)]
            run_loop_iteration: self.run_loop_iteration.clone(),
            features: self.features.clone(),
            chat_settings: self.chat_settings,
            runtime: self.runtime.clone(),
            web_client: self.web_client.clone(),
            dsr_fuel: self.dsr_fuel,
        }
    }

    pub(crate) const fn nb_db() -> u32 {
        Versioning::nb_db()
            + Queue::nb_db()
            + IndexMapper::nb_db()
            + features::FeatureData::nb_db()
            + 1 // chat-prompts
            + 1 // persisted
            + 1 // legacy dynamic search rules
    }

    /// Return the used database size (i.e.: The size **without** the free pages)
    pub fn used_size(&self) -> Result<u64> {
        let rtxn = self.read_txn()?;
        self.used_size_with_txn(&rtxn)
    }

    /// Return the used database size (i.e.: The size **without** the free pages)
    fn used_size_with_txn(&self, rtxn: &RoTxn) -> Result<u64> {
        let Self {
            env,
            processing_tasks: _,
            version,
            queue,
            index_mapper,
            features,
            chat_settings,
            scheduler: _,
            persisted,
            legacy_dsr,
            webhooks: _,
            embedders: _,
            export_default_payload_size_bytes: _,
            runtime: _,
            web_client: _,
            dsr_fuel: _,

            #[cfg(test)]
                test_breakpoint_sdr: _,
            #[cfg(test)]
                planned_failures: _,
            #[cfg(test)]
                run_loop_iteration: _,
        } = self;

        let total_size = env.unnamed_database_stat().non_free_page_size()
            + chat_settings.stat(rtxn).scheduler_context()?.non_free_page_size()
            + persisted.stat(rtxn).scheduler_context()?.non_free_page_size()
            + legacy_dsr.stat(rtxn).scheduler_context()?.non_free_page_size();

        let total_size = total_size as u64
            + version.used_size(rtxn)?
            + queue.used_size(rtxn)?
            + features.used_size(rtxn)?
            + index_mapper.used_size(rtxn)?;

        Ok(total_size)
    }

    /// Create an index scheduler and start its run loop.
    pub fn new(
        options: IndexSchedulerOptions,
        auth_env: Env<WithoutTls>,
        from_db_version: (u32, u32, u32),
        runtime: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        let mut this = Self::new_without_run(options, auth_env, from_db_version, runtime)?;
        this.run();
        Ok(this)
    }

    fn new_without_run(
        options: IndexSchedulerOptions,
        auth_env: Env<WithoutTls>,
        from_db_version: (u32, u32, u32),
        runtime: Option<tokio::runtime::Handle>,
    ) -> Result<Self> {
        std::fs::create_dir_all(&options.tasks_path)
            .path_context(&options.tasks_path, "creating task queue directory")?;
        std::fs::create_dir_all(&options.update_file_path)
            .path_context(&options.update_file_path, "creating update file directory")?;
        std::fs::create_dir_all(&options.indexes_path)
            .path_context(&options.indexes_path, "creating index directory")?;
        std::fs::create_dir_all(&options.dumps_path)
            .path_context(&options.dumps_path, "creating dump directory")?;

        if cfg!(windows) && options.enable_mdb_writemap {
            // programmer error if this happens: in normal use passing the option on Windows is an error in main
            panic!("Windows doesn't support the MDB_WRITEMAP LMDB option");
        }

        let task_db_size = clamp_to_page_size(options.task_db_size);
        let budget = if options.indexer_config.skip_index_budget {
            IndexBudget {
                map_size: options.index_base_map_size,
                index_count: options.index_count,
                task_db_size,
            }
        } else {
            Self::index_budget(
                &options.tasks_path,
                options.index_base_map_size,
                task_db_size,
                options.index_count,
            )
        };

        let env = unsafe {
            let env_options = heed::EnvOpenOptions::new();
            let mut env_options = env_options.read_txn_without_tls();

            // You can find more details about this experimental
            // environment variable on the following GitHub discussion:
            // <https://github.com/orgs/meilisearch/discussions/806>
            let max_readers = match std::env::var("MEILI_EXPERIMENTAL_TASK_QUEUE_MAX_READERS") {
                Ok(value) => u32::from_str(&value).unwrap(),
                Err(VarError::NotPresent) => 1024,
                Err(VarError::NotUnicode(value)) => panic!(
                    "Invalid unicode for the `MEILI_EXPERIMENTAL_TASK_QUEUE_MAX_READERS` env var: {value:?}"
                ),
            };
            env_options.max_readers(max_readers);

            env_options
                .max_dbs(Self::nb_db())
                .map_size(budget.task_db_size)
                .open(&options.tasks_path)
        }.scheduler_context()?;

        // We **must** start by upgrading the version because it'll also upgrade the required database before we can open them

        struct Databases<'e> {
            version: versioning::Versioning<'e>,
            queue: Queue<'e>,
            index_mapper: IndexMapper<'e>,
            persisted: Database<'e, Str, Str>,
            legacy_dsr: Database<'e, Unspecified, Unspecified>,
            features: features::FeatureData<'e>,
            chat_settings: Database<'e, Str, SerdeJson<ChatCompletionSettings>>,
            webhooks: Webhooks,
        }

        impl<'e> OnCommit for Databases<'e> {
            type Committed = Databases<'static>;

            fn on_commit(self, token: &heed::CommitToken) -> Self::Committed {
                let Self {
                    version,
                    queue,
                    index_mapper,
                    persisted,
                    legacy_dsr,
                    features,
                    chat_settings,
                    webhooks,
                } = self;

                Databases {
                    version: version.on_commit(token),
                    queue: queue.on_commit(token),
                    index_mapper: index_mapper.on_commit(token),
                    persisted: persisted.on_commit(token),
                    legacy_dsr: legacy_dsr.on_commit(token),
                    features: features.on_commit(token),
                    chat_settings: chat_settings.on_commit(token),
                    webhooks,
                }
            }
        }

        let wtxn = env.write_txn().scheduler_context()?;
        let databases = env
            .create_databases_and_commit(
                wtxn,
                |dbo, wtxn| -> Result<_, ErrorWithSchedulerHeedContext> {
                    let version = versioning::Versioning::new(dbo, wtxn, from_db_version)?;
                    let features =
                        features::FeatureData::new(dbo, wtxn, options.instance_features)?;
                    let queue = Queue::new(dbo, wtxn, &options)?;
                    let index_mapper = IndexMapper::new(dbo, wtxn, &options, budget)?;
                    let chat_settings = dbo
                        .create_database(wtxn, Some(db_name::CHAT_SETTINGS))
                        .scheduler_context()?;

                    let persisted =
                        dbo.create_database(wtxn, Some(db_name::PERSISTED)).scheduler_context()?;
                    let legacy_dsr = dbo
                        .create_database(wtxn, Some(db_name::DYNAMIC_SEARCH_RULES))
                        .scheduler_context()?;

                    let webhooks_db = persisted.remap_data_type::<SerdeJson<Webhooks>>();
                    let mut webhooks = webhooks_db
                        .get(wtxn, db_keys::WEBHOOKS)
                        .scheduler_context()?
                        .unwrap_or_default();
                    webhooks.with_cli(
                        options.cli_webhook_url.clone(),
                        options.cli_webhook_authorization.clone(),
                    );

                    Ok(CommitOrAbort::<_, ()>::Commit(Databases {
                        version,
                        queue,
                        index_mapper,
                        persisted,
                        legacy_dsr,
                        features,
                        chat_settings,
                        webhooks,
                    }))
                },
            )?
            .unwrap_commit();

        let Databases {
            version,
            queue,
            index_mapper,
            persisted,
            legacy_dsr,
            features,
            chat_settings,
            webhooks,
        } = databases;

        let scheduler = Scheduler::new(&options, auth_env);

        let web_client = http_client::reqwest::ClientBuilder::new()
            .prepare(|build| {
                build.connect_timeout(std::time::Duration::from_secs(*timeouts::CONNECT_SECONDS))
            })
            .build_with_policies(scheduler.ip_policy.clone(), Default::default())
            .unwrap();

        Ok(Self {
            processing_tasks: Arc::new(RwLock::new(ProcessingTasks::new())),
            version,
            queue,
            scheduler,
            index_mapper,
            env,
            persisted,
            legacy_dsr,
            webhooks: Arc::new(webhooks),
            embedders: Default::default(),
            export_default_payload_size_bytes: options.export_default_payload_size_bytes,

            #[cfg(test)] // Will be replaced in `new_tests` in test environments
            test_breakpoint_sdr: crossbeam_channel::bounded(0).0,
            #[cfg(test)] // Will be replaced in `new_tests` in test environments
            planned_failures: Default::default(),
            #[cfg(test)]
            run_loop_iteration: Arc::new(RwLock::new(0)),
            features,
            chat_settings,
            runtime,
            web_client,
            dsr_fuel: options.dsr_fuel,
        })
    }

    /// Create an index scheduler and start its run loop.
    #[cfg(test)]
    fn new_test(
        options: IndexSchedulerOptions,
        auth_env: Env<WithoutTls>,
        from_db_version: (u32, u32, u32),
        runtime: Option<tokio::runtime::Handle>,
        test_breakpoint_sdr: crossbeam_channel::Sender<(test_utils::Breakpoint, bool)>,
        planned_failures: Vec<(usize, test_utils::FailureLocation)>,
    ) -> Result<Self> {
        let mut this = Self::new_without_run(options, auth_env, from_db_version, runtime)?;

        this.test_breakpoint_sdr = test_breakpoint_sdr;
        this.planned_failures = planned_failures;

        this.run();
        Ok(this)
    }

    fn read_txn(&self) -> Result<RoTxn<'_, WithoutTls>> {
        self.env.read_txn().scheduler_context()
    }

    /// Return `Ok(())` if the index scheduler is able to access one of its database.
    pub fn health(&self) -> Result<()> {
        let rtxn = self.read_txn()?;
        self.queue.batch_to_tasks_mapping.first(&rtxn).scheduler_context()?;
        Ok(())
    }

    fn index_budget(
        tasks_path: &Path,
        base_map_size: usize,
        mut task_db_size: usize,
        max_index_count: usize,
    ) -> IndexBudget {
        #[cfg(windows)]
        const DEFAULT_BUDGET: usize = 6 * 1024 * 1024 * 1024 * 1024; // 6 TiB, 1 index
        #[cfg(not(windows))]
        const DEFAULT_BUDGET: usize = 80 * 1024 * 1024 * 1024 * 1024; // 80 TiB, 18 indexes

        let budget = if Self::is_good_heed(tasks_path, DEFAULT_BUDGET) {
            DEFAULT_BUDGET
        } else {
            tracing::debug!("determining budget with dichotomic search");
            utils::dichotomic_search(DEFAULT_BUDGET / 2, |map_size| {
                Self::is_good_heed(tasks_path, map_size)
            })
        };

        tracing::debug!("memmap budget: {budget}B");
        let mut budget = budget / 2;
        if task_db_size > (budget / 2) {
            task_db_size = clamp_to_page_size(budget * 2 / 5);
            tracing::debug!(
                "Decreasing max size of task DB to {task_db_size}B due to constrained memory space"
            );
        }
        budget -= task_db_size;

        // won't be mutated again
        let budget = budget;
        let task_db_size = task_db_size;

        tracing::debug!("index budget: {budget}B");
        let mut index_count = budget / base_map_size;
        if index_count < 2 {
            // take a bit less than half than the budget to make sure we can always afford to open an index
            // clamp to the page size like the other budget paths: heed rejects an
            // unaligned map_size on platforms with a larger page size (e.g. Windows, 4096B).
            let map_size = clamp_to_page_size((budget * 2) / 5);
            // single index of max budget
            tracing::debug!("1 index of {map_size}B can be opened simultaneously.");
            return IndexBudget { map_size, index_count: 1, task_db_size };
        }
        // give us some space for an additional index when the cache is already full
        // decrement is OK because index_count >= 2.
        index_count -= 1;
        if index_count > max_index_count {
            index_count = max_index_count;
        }
        tracing::debug!("Up to {index_count} indexes of {base_map_size}B opened simultaneously.");
        IndexBudget { map_size: base_map_size, index_count, task_db_size }
    }

    fn is_good_heed(tasks_path: &Path, map_size: usize) -> bool {
        if let Ok(env) = unsafe {
            heed::EnvOpenOptions::new().map_size(clamp_to_page_size(map_size)).open(tasks_path)
        } {
            env.prepare_for_closing().wait();
            true
        } else {
            // We're treating all errors equally here, not only allocation errors.
            // This means there's a possiblity for the budget to lower due to errors different from allocation errors.
            // For persistent errors, this is OK as long as the task db is then reopened normally without ignoring the error this time.
            // For transient errors, this could lead to an instance with too low a budget.
            // However transient errors are: 1) less likely than persistent errors 2) likely to cause other issues down the line anyway.
            false
        }
    }

    /// Start the run loop for the given index scheduler.
    ///
    /// This function will execute in a different thread and must be called
    /// only once per index scheduler.
    fn run(&mut self) {
        // If the number of batched tasks is 0, we don't need to run the scheduler at all.
        // It will never be able to process any tasks.
        if self.scheduler.max_number_of_batched_tasks == 0 {
            return;
        }
        let mut run = self.private_clone();
        std::thread::Builder::new()
            .name(String::from("scheduler"))
            .spawn(move || {
                #[cfg(test)]
                run.breakpoint(test_utils::Breakpoint::Init);

                loop {
                    match catch_unwind(AssertUnwindSafe(|| run.tick())) {
                        Ok(Ok(TickOutcome::TickAgain(_))) => (),
                        Ok(Ok(TickOutcome::WaitForSignal)) => {
                            // no panic: this function is called in a freshly spawned thread and so
                            // is not within an asynchronous execution context.
                            match run.scheduler.wake_up.blocking_recv() {
                                Ok(_) => (),
                                Err(RecvError::Closed) => break,
                                // The receiver lost messages as it was lagging behind the senders. We definitely
                                // received a message in this case, so we will tick again. As the tick will catch
                                // up with any newly received tasks, it is fair to skip older messages.
                                Err(RecvError::Lagged(_)) => continue,
                            }
                        },
                        Ok(Ok(TickOutcome::StopProcessingForever)) => break,
                        Ok(Err(e)) => {
                            tracing::error!("{e}");
                            // Wait when an irrecoverable error occurs.
                            if !e.is_recoverable() {
                                std::thread::sleep(Duration::from_secs(10));
                            }
                        }
                        Err(_panic) => {
                            tracing::error!("Internal error: Unexpected panic in the `IndexScheduler::run` method.");
                        }
                    }
                }
            })
            .unwrap();
    }

    pub fn indexer_config(&self) -> IndexerConfig<'_> {
        self.index_mapper.indexer_config(self.features().runtime_features())
    }

    /// Return the real database size (i.e.: The size **with** the free pages)
    pub fn size(&self) -> Result<u64> {
        Ok(self.env.real_disk_size().scheduler_context()?)
    }

    /// Return the maximum possible database size
    pub fn max_size(&self) -> Result<u64> {
        Ok(self.env.info().map_size as u64)
    }

    /// Return the max size of task allowed until the task queue stop receiving.
    pub fn remaining_size_until_task_queue_stop(&self) -> Result<u64> {
        Ok((self.env.info().map_size as u64 * TASK_SCHEDULER_SIZE_THRESHOLD_PERCENT_INT / 100)
            .saturating_sub(self.used_size()?))
    }

    /// Return the user index corresponding to the name.
    ///
    /// * If the index wasn't opened before, the index will be opened.
    /// * If the index doesn't exist on disk, the `IndexNotFoundError` is thrown.
    ///
    /// ### Note
    ///
    /// As an `Index` requires a large swath of the virtual memory address space, correct usage of an `Index` does not
    /// keep its handle for too long.
    ///
    /// Some configurations also can't reasonably open multiple indexes at once.
    /// If you need to fetch information from or perform an action on all indexes,
    /// see the `try_for_each_index` function.
    pub fn user_index(&self, name: &str, auth_filter: &AuthFilter) -> Result<Index> {
        if !auth_filter.is_index_authorized(name) {
            return Err(Error::AuthenticationError(AuthenticationError::InvalidToken));
        }

        self.user_index_unsecured(name)
    }

    /// Same as `user_index` but without checking authorization.
    ///
    /// This function is not meant to be used outside of the index scheduler.
    pub(crate) fn user_index_unsecured(&self, name: &str) -> Result<Index> {
        let name = UserIndex::try_from_uid(name)?;
        let rtxn = self.env.read_txn().scheduler_context()?;
        self.index_mapper.index(&rtxn, name)
    }

    /// Return the boolean referring if index exists.
    pub fn user_index_exists(&self, name: &str) -> Result<bool> {
        let name = UserIndex::try_from_uid(name)?;
        let rtxn = self.env.read_txn().scheduler_context()?;
        self.index_mapper.index_exists(&rtxn, name)
    }

    /// Return the name of all indexes without opening them.
    pub fn user_index_names(&self) -> Result<Vec<String>> {
        let rtxn = self.env.read_txn().scheduler_context()?;
        let res = self
            .index_mapper
            .index_names::<UserIndex>(&rtxn)?
            .map(|i| i.map(|i| i.uid().to_string()))
            .collect();
        res
    }

    /// Attempts `f` for each index that exists known to the index scheduler.
    ///
    /// It is preferable to use this function rather than a loop that opens all indexes, as a way to avoid having all indexes opened,
    /// which is unsupported in general.
    ///
    /// Since `f` is allowed to return a result, and `Index` is cloneable, it is still possible to wrongly build e.g. a vector of
    /// all the indexes, but this function makes it harder and so less likely to do accidentally.
    ///
    /// If many indexes exist, this operation can take time to complete (in the order of seconds for a 1000 of indexes) as it needs to open
    /// all the indexes.
    pub fn try_for_each_user_index<U, V>(
        &self,
        f: impl FnMut(UserIndex, &Index) -> Result<U>,
    ) -> Result<V>
    where
        V: FromIterator<U>,
    {
        let rtxn = self.read_txn()?;
        self.index_mapper.try_for_each_index::<U, V, UserIndex>(&rtxn, f)
    }

    /// Returns the total number of indexes available for the specified filter.
    /// And a `Vec` of the index_uid + its stats
    pub fn paginated_user_indexes_stats(
        &self,
        filters: &meilisearch_auth::AuthFilter,
        from: usize,
        limit: usize,
    ) -> Result<(usize, Vec<(String, index_mapper::IndexStats)>)> {
        let rtxn = self.read_txn()?;

        let mut total = 0;
        let mut iter = self
            .index_mapper
            .index_names::<UserIndex>(&rtxn)?
            // in case of an error we want to keep the value to return it
            .filter(|ret| ret.as_ref().map_or(true, |name| filters.is_index_authorized(name.uid())))
            .inspect(|_| total += 1)
            .skip(from);
        let ret = iter
            .by_ref()
            .take(limit)
            .map(|ret| {
                ret.and_then(|name| {
                    let stats = self.index_mapper.stats_of(&rtxn, name)?;
                    Ok((name.uid().to_string(), stats))
                })
            })
            .collect::<Result<Vec<(String, index_mapper::IndexStats)>>>();

        // We must iterate on the rest of the indexes to compute the total
        iter.for_each(drop);

        ret.map(|ret| (total, ret))
    }

    /// Returns the total number of chat workspaces available ~~for the specified filter~~.
    /// And a `Vec` of the workspace_uids
    pub fn paginated_chat_workspace_uids(
        &self,
        from: usize,
        limit: usize,
    ) -> Result<(usize, Vec<String>)> {
        let rtxn = self.read_txn()?;
        let total = self.chat_settings.len(&rtxn).scheduler_context()?;
        let mut iter = self.chat_settings.iter(&rtxn).scheduler_context()?.skip(from);
        iter.by_ref()
            .take(limit)
            .map(|ret| ret.scheduler_context())
            .map(|ret| ret.map(|(uid, _)| uid.to_string()))
            .collect::<Result<Vec<_>, Error>>()
            .map(|ret| (total as usize, ret))
    }

    /// The returned structure contains:
    /// 1. The name of the property being observed can be `statuses`, `types`, or `indexes`.
    /// 2. The name of the specific data related to the property can be `enqueued` for the `statuses`, `settingsUpdate` for the `types`, or the name of the index for the `indexes`, for example.
    /// 3. The number of times the properties appeared.
    pub fn get_stats(&self) -> Result<BTreeMap<String, BTreeMap<String, u64>>> {
        let rtxn = self.read_txn()?;
        self.queue.get_stats(&rtxn, &self.processing_tasks.read().unwrap())
    }

    // Return true if there is at least one task that is processing.
    pub fn is_task_processing(&self) -> Result<bool> {
        Ok(!self.processing_tasks.read().unwrap().processing.is_empty())
    }

    /// Return true iff there is at least one task associated with this index
    /// that is processing.
    pub fn is_index_processing(&self, index: &str) -> Result<bool> {
        let rtxn = self.read_txn()?;
        let processing_tasks = self.processing_tasks.read().unwrap().processing.clone();
        let index_tasks = self.queue.tasks.index_tasks(&rtxn, index)?;
        let nbr_index_processing_tasks = processing_tasks.intersection_len(&index_tasks);
        Ok(nbr_index_processing_tasks > 0)
    }

    /// Return the tasks matching the query from the user's point of view along
    /// with the total number of tasks matching the query, ignoring from and limit.
    ///
    /// There are two differences between an internal query and a query executed by
    /// the user.
    ///
    /// 1. IndexSwap tasks are not publicly associated with any index, but they are associated
    ///    with many indexes internally.
    /// 2. The user may not have the rights to access the tasks (internally) associated with all indexes.
    pub fn get_tasks_from_authorized_indexes(
        &self,
        query: &Query,
        filters: &meilisearch_auth::AuthFilter,
    ) -> Result<(Vec<Task>, u64)> {
        let rtxn = self.read_txn()?;
        let processing = self.processing_tasks.read().unwrap();
        self.queue.get_tasks_from_authorized_indexes(&rtxn, query, filters, &processing)
    }

    /// Return the task ids matching the query along with the total number of tasks
    /// by ignoring the from and limit parameters from the user's point of view.
    ///
    /// There are two differences between an internal query and a query executed by
    /// the user.
    ///
    /// 1. IndexSwap tasks are not publicly associated with any index, but they are associated
    ///    with many indexes internally.
    /// 2. The user may not have the rights to access the tasks (internally) associated with all indexes.
    pub fn get_task_ids_from_authorized_indexes(
        &self,
        query: &Query,
        filters: &meilisearch_auth::AuthFilter,
    ) -> Result<(RoaringBitmap, u64)> {
        let rtxn = self.read_txn()?;
        let processing = self.processing_tasks.read().unwrap();
        self.queue.get_task_ids_from_authorized_indexes(&rtxn, query, filters, &processing)
    }

    pub fn set_task_network(&self, task_id: TaskId, network: DbTaskNetwork) -> Result<Task> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;
        let mut task =
            self.queue.tasks.get_task(&wtxn, task_id)?.ok_or(Error::TaskNotFound(task_id))?;
        task.network = Some(network);
        self.queue.tasks.all_tasks.put(&mut wtxn, &task_id, &task).scheduler_context()?;
        wtxn.commit().scheduler_context()?;
        Ok(task)
    }

    /// Return the batches matching the query from the user's point of view along
    /// with the total number of batches matching the query, ignoring from and limit.
    ///
    /// There are two differences between an internal query and a query executed by
    /// the user.
    ///
    /// 1. IndexSwap tasks are not publicly associated with any index, but they are associated
    ///    with many indexes internally.
    /// 2. The user may not have the rights to access the tasks (internally) associated with all indexes.
    pub fn get_batches_from_authorized_indexes(
        &self,
        query: &Query,
        filters: &meilisearch_auth::AuthFilter,
    ) -> Result<(Vec<Batch>, u64)> {
        let rtxn = self.read_txn()?;
        let processing = self.processing_tasks.read().unwrap();
        self.queue.get_batches_from_authorized_indexes(&rtxn, query, filters, &processing)
    }

    /// Return the batch ids matching the query along with the total number of batches
    /// by ignoring the from and limit parameters from the user's point of view.
    ///
    /// There are two differences between an internal query and a query executed by
    /// the user.
    ///
    /// 1. IndexSwap tasks are not publicly associated with any index, but they are associated
    ///    with many indexes internally.
    /// 2. The user may not have the rights to access the tasks (internally) associated with all indexes.
    pub fn get_batch_ids_from_authorized_indexes(
        &self,
        query: &Query,
        filters: &meilisearch_auth::AuthFilter,
    ) -> Result<(RoaringBitmap, u64)> {
        let rtxn = self.read_txn()?;
        let processing = self.processing_tasks.read().unwrap();
        self.queue.get_batch_ids_from_authorized_indexes(&rtxn, query, filters, &processing)
    }

    /// Register a new task in the scheduler.
    ///
    /// If it fails and data was associated with the task, it tries to delete the associated data.
    pub fn register(&self, kind: KindWithContent) -> Result<Task> {
        self.register_with_custom_metadata_and_network(kind, None, None, None)
    }

    pub fn register_with_custom_metadata(
        &self,
        kind: KindWithContent,
        custom_metadata: Option<String>,
        task_network: Option<TaskNetwork>,
    ) -> Result<Task> {
        self.register_with_custom_metadata_and_network(kind, custom_metadata, task_network, None)
    }

    /// Register a new task in the scheduler, with metadata.
    ///
    /// If it fails and data was associated with the task, it tries to delete the associated data.
    ///
    /// # Parameters
    ///
    /// - task_network: network of the task to check.
    ///
    /// If the task is an import task, only accept it if:
    ///
    /// 1. There is an ongoing network topology change task
    /// 2. The task to register matches the network version of the network topology change task
    ///
    /// Always accept the task if it is not an import task.
    pub fn register_with_custom_metadata_and_network(
        &self,
        kind: KindWithContent,
        custom_metadata: Option<String>,
        task_network: Option<TaskNetwork>,
        new_network: Option<Network>,
    ) -> Result<Task> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;

        // if the task doesn't delete or cancel anything and 40% of the task queue is full, we must refuse to enqueue the incoming task
        if !matches!(&kind, KindWithContent::TaskDeletion { tasks, .. } | KindWithContent::TaskCancelation { tasks, .. } if !tasks.is_empty())
            && (self.used_size_with_txn(&wtxn)? * 100) / self.env.info().map_size as u64
                > TASK_SCHEDULER_SIZE_THRESHOLD_PERCENT_INT
        {
            return Err(Error::NoSpaceLeftInTaskQueue);
        }

        if let Some(TaskNetwork::Import { import_from, network_change, metadata }) = &task_network {
            self.update_network_task(&mut wtxn, network_change, |network_topology_change| {
                Ok(network_topology_change.receive_remote_task(
                    &import_from.remote_name,
                    import_from.index_name.as_deref(),
                    metadata.task_key,
                    import_from.document_count,
                    metadata.index_count,
                    metadata.total_index_documents,
                )?)
            })?;
        }

        let task = self.queue.register(
            &mut wtxn,
            &kind,
            custom_metadata,
            task_network.map(DbTaskNetwork::from),
        )?;

        // If the registered task is a task cancelation
        // we inform the processing tasks to stop (if necessary).
        if let KindWithContent::TaskCancelation { tasks, .. } = kind {
            if self.processing_tasks.read().unwrap().must_cancel_processing_tasks(&tasks) {
                self.scheduler.must_stop_processing.must_stop();
            }
        }

        let result = match new_network {
            Some(new_network) => self.put_network(wtxn, new_network),
            None => wtxn.commit().scheduler_context(),
        };

        if let Err(e) = result {
            self.queue.delete_persisted_task_data(&task)?;
            return Err(e);
        }

        // notify the scheduler loop to execute a new tick
        self.scheduler
            .waker
            .send(ModifiedTasks::Some { ids: RoaringBitmap::from([task.uid]) })
            .unwrap();

        Ok(task)
    }

    pub fn network_no_index_for_remote(
        &self,
        remote_name: String,
        origin: Origin,
    ) -> Result<(), Error> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;

        let (task_uid, _) =
            self.update_network_task(&mut wtxn, &origin, |network_topology_change| {
                Ok(network_topology_change.receive_remote_task(
                    &remote_name,
                    None,
                    None,
                    0,
                    0,
                    0,
                )?)
            })?;

        wtxn.commit().scheduler_context()?;

        // wake up the scheduler as the task state has changed
        self.scheduler
            .waker
            .send(ModifiedTasks::Some { ids: RoaringBitmap::from([task_uid]) })
            .unwrap();

        Ok(())
    }

    pub fn network_import_finished_for_remote(
        &self,
        remote_name: String,
        successful: bool,
        origin: Origin,
    ) -> Result<(), Error> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;
        let (task_uid, has_changed) =
            self.update_network_task(&mut wtxn, &origin, |network_topology_change| {
                Ok(network_topology_change.receive_import_finished(&remote_name, successful)?)
            })?;

        wtxn.commit().scheduler_context()?;

        if has_changed {
            self.scheduler
                .waker
                .send(ModifiedTasks::Some { ids: RoaringBitmap::from([task_uid]) })
                .unwrap();
        }
        Ok(())
    }

    pub fn network_status_change_for_remote(
        &self,
        remote_name: String,
        status: Status,
    ) -> Result<(), Error> {
        match status {
            Status::Available => self.mark_remote_available(&remote_name),
            Status::Unavailable => self.mark_remote_unavailable_indefinitely(remote_name),
        }
    }

    /// Updates the first processing network task and returns it's ID.
    fn update_network_task<F, O>(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        network_change: &Origin,
        update_fn: F,
    ) -> Result<(TaskId, O), Error>
    where
        F: FnOnce(&mut NetworkTopologyChange) -> Result<O, Error>,
    {
        let mut network_tasks = self
            .queue
            .tasks
            .get_kind(&*wtxn, meilisearch_types::tasks::Kind::NetworkTopologyChange)?;
        if network_tasks.is_empty() {
            return Err(Error::ImportTaskWithoutNetworkTask);
        }
        let network_task = {
            let processing = self.processing_tasks.read().unwrap().processing.clone();
            if processing.is_disjoint(&network_tasks) {
                let enqueued = self
                    .queue
                    .tasks
                    .get_status(&*wtxn, meilisearch_types::tasks::Status::Enqueued)?;

                network_tasks &= enqueued;
                if let Some(network_task) = network_tasks.into_iter().next() {
                    network_task
                } else {
                    return Err(Error::ImportTaskWithoutNetworkTask);
                }
            } else {
                network_tasks &= &*processing;
                network_tasks.into_iter().next().unwrap()
            }
        };
        let mut network_task = self.queue.tasks.get_task(&*wtxn, network_task)?.unwrap();
        let network_task_version = network_task
            .network
            .as_ref()
            .map(|network| network.network_version())
            .unwrap_or_default();
        if network_task_version != network_change.network_version {
            return Err(Error::NetworkVersionMismatch {
                network_task: network_task_version,
                import_task: network_change.network_version,
            });
        }
        let KindWithContent::NetworkTopologyChange(network_topology_change) =
            &mut network_task.kind
        else {
            tracing::error!("unexpected network kind for network task while registering task");
            return Err(Error::CorruptedTaskQueue {
                file: file!(),
                message: "Unexpected network kind for network task while registering task"
                    .to_string(),
            });
        };

        let o = update_fn(network_topology_change)?;

        self.queue.tasks.update_task(wtxn, &mut network_task)?;

        Ok((network_task.uid, o))
    }

    /// Register a new task coming from a dump in the scheduler.
    /// By taking a mutable ref we're pretty sure no one will ever import a dump while actix is running.
    pub fn register_dumped_task(&mut self) -> Result<Dump<'_>> {
        Dump::new(self)
    }

    /// Create a new index without any associated task.
    pub fn create_raw_index<'a>(
        &self,
        name: impl IndexUid<'a>,
        date: Option<(OffsetDateTime, OffsetDateTime)>,
        shards: Option<Shards>,
    ) -> Result<Index> {
        let wtxn = self.env.write_txn().scheduler_context()?;
        let index = self.index_mapper.create_index(wtxn, name, date, shards)?;
        Ok(index)
    }

    pub fn refresh_index_stats<'a>(&self, name: impl IndexUid<'a>) -> Result<()> {
        let mut mapper_wtxn = self.env.write_txn().scheduler_context()?;
        let index = self.index_mapper.index(&mapper_wtxn, name)?;
        let index_rtxn = index.read_txn().index_context(name)?;

        let stats = crate::index_mapper::IndexStats::new(&index, &index_rtxn)
            .map_err(|e| Error::from_milli(e, Some(name.uid().to_string())))?;

        self.index_mapper.store_stats_of(&mut mapper_wtxn, name, &stats)?;
        mapper_wtxn.commit().scheduler_context()?;
        Ok(())
    }

    /// Once the tasks changes have been committed we must send all the tasks that were updated to our webhooks
    fn notify_webhooks(&self, updated: RoaringBitmap) {
        struct TaskReader<'a, 'b> {
            rtxn: &'a RoTxn<'a>,
            index_scheduler: &'a IndexScheduler,
            tasks: &'b mut roaring::bitmap::Iter<'b>,
            buffer: Vec<u8>,
            written: usize,
        }

        impl Read for TaskReader<'_, '_> {
            fn read(&mut self, mut buf: &mut [u8]) -> std::io::Result<usize> {
                if self.buffer.is_empty() {
                    match self.tasks.next() {
                        None => return Ok(0),
                        Some(task_id) => {
                            let task = self
                                .index_scheduler
                                .queue
                                .tasks
                                .get_task(self.rtxn, task_id)
                                .map_err(io::Error::other)?
                                .ok_or_else(|| {
                                    io::Error::other(Error::CorruptedTaskQueue {
                                        file: file!(),
                                        message: format!(
                                            "Task content not found for uid `{}` when notifying webhooks",
                                            task_id
                                        ),
                                    })
                                })?;

                            serde_json::to_writer(&mut self.buffer, &TaskView::from_task(&task))?;
                            self.buffer.push(b'\n');
                        }
                    }
                }

                let mut to_write = &self.buffer[self.written..];
                let wrote = io::copy(&mut to_write, &mut buf)?;
                self.written += wrote as usize;

                // we wrote everything and must refresh our buffer on the next call
                if self.written == self.buffer.len() {
                    self.written = 0;
                    self.buffer.clear();
                }

                Ok(wrote as usize)
            }
        }

        let webhooks = self.webhooks.get_all();
        if webhooks.is_empty() {
            return;
        }
        let this = self.private_clone();
        // We must take the RoTxn before entering the thread::spawn otherwise another batch may be
        // processed before we had the time to take our txn.
        let rtxn = match self.env.clone().static_read_txn() {
            Ok(rtxn) => rtxn,
            Err(e) => {
                tracing::error!("Couldn't get an rtxn to notify the webhook: {e}");
                return;
            }
        };
        let config = http_client::ureq::config::Config::builder()
            .prepare(|config| config.timeout_global(Some(Duration::from_secs(30))))
            .build();
        let client =
            http_client::ureq::Agent::new_with_config(config, self.scheduler.ip_policy.clone());

        std::thread::spawn(move || {
            for (uuid, Webhook { url, headers }) in webhooks.iter() {
                let task_reader = TaskReader {
                    rtxn: &rtxn,
                    index_scheduler: &this,
                    tasks: &mut updated.iter(),
                    buffer: Vec::with_capacity(page_size::get()),
                    written: 0,
                };

                let mut reader =
                    GzEncoder::new(BufReader::new(task_reader), Compression::default());

                let mut request = client
                    .post(url)
                    .header("Content-Encoding", "gzip")
                    .header("Content-Type", "application/x-ndjson");
                for (header_name, header_value) in headers.iter() {
                    request = request.header(header_name, header_value);
                }
                if let Err(e) = request.send(http_client::ureq::SendBody::from_reader(&mut reader))
                {
                    tracing::error!("While sending data to the webhook {uuid}: {e}");
                }
            }
        });
    }

    pub fn user_index_stats(&self, index_uid: &str) -> Result<IndexStats> {
        let index_uid = UserIndex::try_from_uid(index_uid)?;

        let is_indexing = self.is_index_processing(index_uid.uid())?;
        let rtxn = self.read_txn()?;
        let index_stats = self.index_mapper.stats_of(&rtxn, index_uid)?;

        Ok(IndexStats { is_indexing, inner_stats: index_stats })
    }

    pub fn ip_policy(&self) -> &http_client::policy::IpPolicy {
        &self.scheduler.ip_policy
    }

    pub fn web_client(&self) -> &http_client::reqwest::Client {
        &self.web_client
    }

    pub fn features(&self) -> RoFeatures {
        self.features.features()
    }

    pub fn remote_availability(&self) -> &RemoteAvailability {
        self.features.remote_availability()
    }

    pub fn put_runtime_features(&self, features: RuntimeTogglableFeatures) -> Result<()> {
        let wtxn = self.env.write_txn().scheduler_context()?;
        self.features.put_runtime_features(wtxn, features)?;
        Ok(())
    }

    pub fn put_network(&self, wtxn: RwTxn, network: Network) -> Result<()> {
        self.features.put_network(wtxn, network)
    }

    pub fn network(&self) -> Network {
        self.features.network()
    }

    pub fn dynamic_search_rules(
        &self,
        features: RoFeatures,
        disabled_action: &'static str,
    ) -> Result<DynamicSearchRules<'_>> {
        features.check_dynamic_search_rules(disabled_action)?;

        Ok(DynamicSearchRules::new(self))
    }

    pub fn dsr_fuel(&self) -> DsrFuel {
        self.dsr_fuel
    }

    pub fn update_runtime_webhooks(&self, runtime: RuntimeWebhooks) -> Result<()> {
        let webhooks = Webhooks::from_runtime(runtime);
        let mut wtxn = self.env.write_txn().scheduler_context()?;
        let webhooks_db = self.persisted.remap_data_type::<SerdeJson<Webhooks>>();
        webhooks_db.put(&mut wtxn, db_keys::WEBHOOKS, &webhooks).scheduler_context()?;
        wtxn.commit().scheduler_context()?;
        self.webhooks.update_runtime(webhooks.into_runtime());
        Ok(())
    }

    pub fn webhooks_dump_view(&self) -> WebhooksDumpView {
        // We must not dump the cli api key
        WebhooksDumpView { webhooks: self.webhooks.get_runtime() }
    }

    pub fn webhooks_view(&self) -> WebhooksView {
        WebhooksView { webhooks: self.webhooks.get_all() }
    }

    pub fn retrieve_runtime_webhooks(&self) -> RuntimeWebhooks {
        self.webhooks.get_runtime()
    }

    pub fn embedders(
        &self,
        index_uid: String,
        embedding_configs: Vec<IndexEmbeddingConfig>,
    ) -> Result<RuntimeEmbedders> {
        let res: Result<_> = embedding_configs
            .into_iter()
            .map(
                |IndexEmbeddingConfig {
                     name,
                     config: milli::vector::EmbeddingConfig { embedder_options, prompt, quantized },
                     fragments,
                 }|
                 -> Result<(String, Arc<RuntimeEmbedder>)> {
                    let document_template = prompt
                        .try_into()
                        .map_err(meilisearch_types::milli::Error::from)
                        .map_err(|err| Error::from_milli(err, Some(index_uid.clone())))?;

                    let fragments = fragments
                        .into_inner()
                        .into_iter()
                        .map(|fragment| {
                            let value = embedder_options.indexing_fragment(&fragment.name).unwrap();
                            let template = JsonTemplate::new(value.clone()).unwrap();
                            RuntimeFragment { name: fragment.name, id: fragment.id, template }
                        })
                        .collect();
                    // optimistically return existing embedder
                    {
                        let embedders = self.embedders.read().unwrap();
                        if let Some(embedder) = embedders.get(&embedder_options) {
                            let runtime = Arc::new(RuntimeEmbedder::new(
                                embedder.clone(),
                                document_template,
                                fragments,
                                quantized.unwrap_or_default(),
                            ));

                            return Ok((name, runtime));
                        }
                    }

                    // add missing embedder
                    let embedder = Arc::new(
                        Embedder::new(
                            embedder_options.clone(),
                            self.scheduler.embedding_cache_cap,
                            self.ip_policy().clone(),
                        )
                        .map_err(meilisearch_types::milli::vector::Error::from)
                        .map_err(|err| Error::from_milli(err.into(), Some(index_uid.clone())))?,
                    );
                    {
                        let mut embedders = self.embedders.write().unwrap();
                        embedders.insert(embedder_options, embedder.clone());
                    }

                    let runtime = Arc::new(RuntimeEmbedder::new(
                        embedder.clone(),
                        document_template,
                        fragments,
                        quantized.unwrap_or_default(),
                    ));

                    Ok((name, runtime))
                },
            )
            .collect();
        res.map(RuntimeEmbedders::new)
    }

    pub fn chat_settings(&self, uid: &str) -> Result<Option<ChatCompletionSettings>> {
        let rtxn = self.read_txn()?;
        self.chat_settings.get(&rtxn, uid).scheduler_context()
    }

    /// Return true if chat workspace exists.
    pub fn chat_workspace_exists(&self, name: &str) -> Result<bool> {
        let rtxn = self.read_txn()?;
        Ok(self
            .chat_settings
            .remap_data_type::<DecodeIgnore>()
            .get(&rtxn, name)
            .scheduler_context()?
            .is_some())
    }

    pub fn put_chat_settings(&self, uid: &str, settings: &ChatCompletionSettings) -> Result<()> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;
        self.chat_settings.put(&mut wtxn, uid, settings).scheduler_context()?;
        wtxn.commit().scheduler_context()?;
        Ok(())
    }

    pub fn delete_chat_settings(&self, uid: &str) -> Result<bool> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;
        let deleted = self.chat_settings.delete(&mut wtxn, uid).scheduler_context()?;
        wtxn.commit().scheduler_context()?;
        Ok(deleted)
    }
}

/// The outcome of calling the [`IndexScheduler::tick`] function.
pub enum TickOutcome {
    /// The scheduler should immediately attempt another `tick`.
    ///
    /// The `usize` field contains the number of processed tasks.
    TickAgain(u64),
    /// The scheduler should wait for an external signal before attempting another `tick`.
    WaitForSignal,
    /// The scheduler exits the run-loop and will never process tasks again
    StopProcessingForever,
}

/// How many indexes we can afford to have open simultaneously.
struct IndexBudget {
    /// Map size of an index.
    map_size: usize,
    /// Maximum number of simultaneously opened indexes.
    index_count: usize,
    /// For very constrained systems we might need to reduce the base task_db_size so we can accept at least one index.
    task_db_size: usize,
}

/// The statistics that can be computed from an `Index` object and the scheduler.
///
/// Compared with `index_mapper::IndexStats`, it adds the scheduling status.
#[derive(Debug)]
pub struct IndexStats {
    /// Whether this index is currently performing indexation, according to the scheduler.
    pub is_indexing: bool,
    /// Internal stats computed from the index.
    pub inner_stats: InnerIndexStats,
}

pub use index_mapper::{IndexStats as InnerIndexStats, IndexUid};

/// These structure are not meant to be exposed to the end user, if needed, use the meilisearch-types::webhooks structure instead.
/// /!\ Everytime you deserialize this structure you should fill the cli_webhook later on with the `with_cli` method. /!\
#[derive(Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct Webhooks {
    // The cli webhook should *never* be stored in a database.
    // It represent a state that only exists for this execution of meilisearch
    #[serde(skip)]
    pub cli: Option<CliWebhook>,

    #[serde(default)]
    pub runtime: RwLock<RuntimeWebhooks>,
}

type RuntimeWebhooks = BTreeMap<Uuid, Webhook>;

impl Webhooks {
    pub fn with_cli(&mut self, url: Option<String>, auth: Option<String>) {
        if let Some(url) = url {
            let webhook = CliWebhook { url, auth };
            self.cli = Some(webhook);
        }
    }

    pub fn from_runtime(webhooks: RuntimeWebhooks) -> Self {
        Self { cli: None, runtime: RwLock::new(webhooks) }
    }

    pub fn into_runtime(self) -> RuntimeWebhooks {
        // safe because we own self and it cannot be cloned
        self.runtime.into_inner().unwrap()
    }

    pub fn update_runtime(&self, webhooks: RuntimeWebhooks) {
        *self.runtime.write().unwrap() = webhooks;
    }

    /// Returns all the webhooks in an unified view. The cli webhook is represented with an uuid set to 0
    pub fn get_all(&self) -> BTreeMap<Uuid, Webhook> {
        self.cli
            .as_ref()
            .map(|wh| (Uuid::nil(), Webhook::from(wh)))
            .into_iter()
            .chain(self.runtime.read().unwrap().iter().map(|(uuid, wh)| (*uuid, wh.clone())))
            .collect()
    }

    /// Returns all the runtime webhooks.
    pub fn get_runtime(&self) -> BTreeMap<Uuid, Webhook> {
        self.runtime.read().unwrap().iter().map(|(uuid, wh)| (*uuid, wh.clone())).collect()
    }
}

#[derive(Debug, Serialize, Deserialize, Default, Clone, PartialEq)]
struct CliWebhook {
    pub url: String,
    pub auth: Option<String>,
}

impl From<&CliWebhook> for Webhook {
    fn from(webhook: &CliWebhook) -> Self {
        let mut headers = BTreeMap::new();
        if let Some(ref auth) = webhook.auth {
            headers.insert("Authorization".to_string(), auth.to_string());
        }
        Self { url: webhook.url.to_string(), headers }
    }
}
