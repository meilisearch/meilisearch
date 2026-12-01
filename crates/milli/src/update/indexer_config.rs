use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use either::Either;
use grenad::CompressionType;
use serde::{Deserialize, Serialize};

use super::GrenadParameters;
use crate::thread_pool_no_abort::ThreadPoolNoAbort;
use crate::{EmbedderFailureModes, ThreadPoolNoAbortBuilder};

#[derive(Debug)]
pub struct StaticIndexerConfig {
    pub log_every_n: Option<usize>,
    pub max_nb_chunks: Option<usize>,
    pub documents_chunk_size: Option<usize>,
    pub max_memory: Option<usize>,
    pub max_threads: Option<usize>,
    pub chunk_compression_type: CompressionType,
    pub chunk_compression_level: Option<u32>,
    pub thread_pool: ThreadPoolNoAbort,
    pub max_positions_per_attributes: Option<u32>,
    pub skip_index_budget: bool,
    pub experimental_no_edition_2024_for_settings: bool,
    pub s3_snapshot_options: Option<S3SnapshotOptions>,
    pub embedder_failure_modes: EmbedderFailureModes,
}

impl StaticIndexerConfig {
    pub fn grenad_parameters(&self) -> GrenadParameters {
        GrenadParameters {
            chunk_compression_type: self.chunk_compression_type,
            chunk_compression_level: self.chunk_compression_level,
            max_memory: self.max_memory,
            max_nb_chunks: self.max_nb_chunks,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct RuntimeTogglableFeatures {
    pub metrics: bool,
    pub logs_route: bool,
    pub tasks_streaming_route: bool,
    pub edit_documents_by_function: bool,
    pub contains_filter: bool,
    pub dynamic_search_rules: bool,
    pub network: bool,
    pub get_task_documents_route: bool,
    pub task_queue_compaction_route: bool,
    pub composite_embedders: bool,
    pub chat_completions: bool,
    pub multimodal: bool,
    pub foreign_keys: bool,
    pub disable_documents_fetch_queue: bool,
    pub legacy_search: Option<bool>,
    pub render_route: bool,
    pub mcp_route: bool,
    pub ignore_embedder_failure: Option<bool>,
}

#[derive(Debug, Clone, Copy)]
pub struct IndexerConfig<'a> {
    static_indexer_config: &'a StaticIndexerConfig,
    runtime_features: RuntimeTogglableFeatures,
}

impl<'a> IndexerConfig<'a> {
    pub fn new(
        static_indexer_config: &'a StaticIndexerConfig,
        runtime_features: RuntimeTogglableFeatures,
    ) -> Self {
        Self { static_indexer_config, runtime_features }
    }

    pub fn grenad_parameters(&self) -> GrenadParameters {
        self.static_indexer_config.grenad_parameters()
    }

    pub fn thread_pool(&self) -> &ThreadPoolNoAbort {
        &self.static_indexer_config.thread_pool
    }

    pub fn embedder_failure_modes(&self) -> EmbedderFailureModes {
        match self.runtime_features.ignore_embedder_failure {
            Some(true) => EmbedderFailureModes::ignore_all(),
            Some(false) => EmbedderFailureModes::default(),
            None => self.static_indexer_config.embedder_failure_modes,
        }
    }

    pub fn log_every_n(&self) -> Option<usize> {
        self.static_indexer_config.log_every_n
    }

    pub fn documents_chunk_size(&self) -> Option<usize> {
        self.static_indexer_config.documents_chunk_size
    }

    pub fn max_positions_per_attributes(&self) -> Option<u32> {
        self.static_indexer_config.max_positions_per_attributes
    }

    pub fn skip_index_budget(&self) -> bool {
        self.static_indexer_config.skip_index_budget
    }

    pub fn experimental_no_edition_2024_for_settings(&self) -> bool {
        self.static_indexer_config.experimental_no_edition_2024_for_settings
    }

    pub fn max_memory(&self) -> Option<usize> {
        self.static_indexer_config.max_memory
    }

    pub fn dump_import_static_config(self) -> Either<StaticIndexerConfig, &'a StaticIndexerConfig> {
        // Use all cpus to process dump if `max_indexing_threads` not configured
        if self.static_indexer_config.max_threads.is_none() {
            let (thread_pool, _) = default_thread_pool_and_threads();
            Either::Left(StaticIndexerConfig {
                thread_pool,
                s3_snapshot_options: self.static_indexer_config.s3_snapshot_options.clone(),
                ..*self.static_indexer_config
            })
        } else {
            Either::Right(self.static_indexer_config)
        }
    }
}

#[derive(Debug, Clone)]
pub struct S3SnapshotOptions {
    pub s3_bucket_url: String,
    pub s3_bucket_region: String,
    pub s3_bucket_name: String,
    pub s3_snapshot_prefix: String,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    pub s3_role_arn: Option<String>,
    pub s3_web_identity_token_file: Option<PathBuf>,
    pub s3_max_in_flight_parts: NonZeroUsize,
    pub s3_compression_level: u32,
    pub s3_signature_duration: Duration,
    pub s3_multipart_part_size: u64,
}

/// By default use only 1 thread for indexing in tests
#[cfg(test)]
pub fn default_thread_pool_and_threads() -> (ThreadPoolNoAbort, Option<usize>) {
    let pool = ThreadPoolNoAbortBuilder::new_for_indexing()
        .num_threads(1)
        .build()
        .expect("failed to build default rayon thread pool");

    (pool, Some(1))
}

#[cfg(not(test))]
pub fn default_thread_pool_and_threads() -> (ThreadPoolNoAbort, Option<usize>) {
    let pool = ThreadPoolNoAbortBuilder::new_for_indexing()
        .build()
        .expect("failed to build default rayon thread pool");

    (pool, None)
}

impl Default for StaticIndexerConfig {
    fn default() -> Self {
        let (thread_pool, max_threads) = default_thread_pool_and_threads();

        Self {
            max_threads,
            thread_pool,
            log_every_n: None,
            max_nb_chunks: None,
            documents_chunk_size: None,
            max_memory: None,
            chunk_compression_type: CompressionType::None,
            chunk_compression_level: None,
            max_positions_per_attributes: None,
            skip_index_budget: false,
            experimental_no_edition_2024_for_settings: false,
            s3_snapshot_options: None,
            embedder_failure_modes: EmbedderFailureModes::default(),
        }
    }
}
