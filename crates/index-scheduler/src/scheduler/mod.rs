mod autobatcher;
#[cfg(test)]
mod autobatcher_test;
#[cfg(not(feature = "enterprise"))]
pub mod community_edition;
mod create_batch;
#[cfg(feature = "enterprise")]
pub mod enterprise_edition;

mod process_batch;
mod process_dump_creation;
mod process_export;
mod process_index_operation;
mod process_snapshot_creation;
mod process_upgrade;
#[cfg(test)]
mod test;
#[cfg(test)]
mod test_document_addition;
#[cfg(test)]
mod test_embedders;
#[cfg(test)]
mod test_failure;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use meilisearch_types::error::ResponseError;
use meilisearch_types::heed::{Env, WithoutTls};
use meilisearch_types::index_uid::AnyIndex;
use meilisearch_types::milli::update::S3SnapshotOptions;
use meilisearch_types::milli::{self, MustStopProcessing};
use meilisearch_types::tasks::Status;
use process_batch::ProcessBatchInfo;
use rayon::current_num_threads;
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use roaring::RoaringBitmap;

use crate::processing::{AtomicTaskStep, BatchProgress};
use crate::{Error, IndexScheduler, IndexSchedulerOptions, Result, TickOutcome};

pub struct Scheduler {
    /// A boolean that can be set to true to stop the currently processing tasks.
    pub must_stop_processing: MustStopProcessing,

    /// Receive signals for when to process tasks or when anything changes in the tasks queue.
    pub wake_up: tokio::sync::broadcast::Receiver<ModifiedTasks>,

    /// Send signals to wake up the listening part and react to tasks changes.
    pub waker: tokio::sync::broadcast::Sender<ModifiedTasks>,

    event_notifier: std::sync::Arc<tokio::sync::Notify>,

    /// Whether auto-batching is enabled or not.
    pub(crate) autobatching_enabled: bool,

    /// The maximum number of tasks that will be batched together.
    pub(crate) max_number_of_batched_tasks: usize,

    /// The maximum size, in bytes, of tasks in a batch.
    pub(crate) batched_tasks_size_limit: u64,

    /// The path used to create the dumps.
    pub(crate) dumps_path: PathBuf,

    /// The path used to create the snapshots.
    pub(crate) snapshots_path: PathBuf,

    /// The path to the folder containing the auth LMDB env.
    pub(crate) auth_env: Env<WithoutTls>,

    /// The path to the version file of Meilisearch.
    pub(crate) version_file_path: PathBuf,

    /// The maximal number of entries in the search query cache of an embedder.
    ///
    /// 0 disables the cache.
    pub(crate) embedding_cache_cap: usize,

    /// IP policy for requests performed by the index scheduler.
    pub(crate) ip_policy: http_client::policy::IpPolicy,

    /// S3 Snapshot options.
    pub(crate) s3_snapshot_options: Option<S3SnapshotOptions>,
}

impl Scheduler {
    pub(crate) fn private_clone(&self) -> Self {
        Self {
            must_stop_processing: self.must_stop_processing.clone(),
            wake_up: self.wake_up.resubscribe(),
            waker: self.waker.clone(),
            autobatching_enabled: self.autobatching_enabled,
            max_number_of_batched_tasks: self.max_number_of_batched_tasks,
            batched_tasks_size_limit: self.batched_tasks_size_limit,
            dumps_path: self.dumps_path.clone(),
            snapshots_path: self.snapshots_path.clone(),
            auth_env: self.auth_env.clone(),
            version_file_path: self.version_file_path.clone(),
            embedding_cache_cap: self.embedding_cache_cap,
            s3_snapshot_options: self.s3_snapshot_options.clone(),
            ip_policy: self.ip_policy.clone(),
            event_notifier: self.event_notifier.clone(),
        }
    }

    pub fn new(options: &IndexSchedulerOptions, auth_env: Env<WithoutTls>) -> Scheduler {
        let IndexSchedulerOptions {
            version_file_path,
            auth_path: _,
            tasks_path: _,
            update_file_path: _,
            indexes_path: _,
            snapshots_path,
            dumps_path,
            cli_webhook_url: _,
            cli_webhook_authorization: _,
            task_db_size: _,
            index_base_map_size: _,
            enable_mdb_writemap: _,
            index_growth_amount: _,
            index_count: _,
            indexer_config,
            autobatching_enabled,
            max_number_of_tasks: _,
            max_number_of_batched_tasks,
            batched_tasks_size_limit,
            export_default_payload_size_bytes: _,
            instance_features: _,
            embedding_cache_cap,
            ip_policy,
            dsr_fuel: _,
        } = options;

        let (waker, wake_up) = tokio::sync::broadcast::channel(32);
        // we want to start the loop right away in case meilisearch was ctrl+Ced while processing things
        let _ = waker.send(ModifiedTasks::StartProcessing).unwrap();

        Scheduler {
            must_stop_processing: MustStopProcessing::default(),
            wake_up,
            waker,
            autobatching_enabled: *autobatching_enabled,
            max_number_of_batched_tasks: *max_number_of_batched_tasks,
            batched_tasks_size_limit: *batched_tasks_size_limit,
            dumps_path: dumps_path.clone(),
            snapshots_path: snapshots_path.clone(),
            auth_env,
            version_file_path: version_file_path.clone(),
            embedding_cache_cap: *embedding_cache_cap,
            ip_policy: ip_policy.clone(),
            s3_snapshot_options: indexer_config.s3_snapshot_options.clone(),
            event_notifier: Default::default(),
        }
    }

    /// Notify that events can be flushed.
    pub fn notify_events(&self) {
        self.event_notifier.notify_one();
    }

    /// A future that resolves after the next call to `notify_events`.
    pub fn next_event_notification(&self) -> tokio::sync::futures::Notified<'_> {
        self.event_notifier.notified()
    }
}

impl IndexScheduler {
    /// Perform one iteration of the run loop.
    ///
    /// 1. See if we need to cleanup the task queue
    /// 2. Find the next batch of tasks to be processed.
    /// 3. Update the information of these tasks following the start of their processing.
    /// 4. Update the in-memory list of processed tasks accordingly.
    /// 5. Process the batch:
    ///    - perform the actions of each batched task
    ///    - update the information of each batched task following the end
    ///      of their processing.
    /// 6. Reset the in-memory list of processed tasks.
    ///
    /// Returns the number of processed tasks.
    pub(crate) fn tick(&self) -> Result<TickOutcome> {
        #[cfg(test)]
        {
            *self.run_loop_iteration.write().unwrap() += 1;
            self.breakpoint(crate::test_utils::Breakpoint::Start);
        }

        let previous_processing_batch = self.processing_tasks.write().unwrap().stop_processing();

        let mut wtxn = self.env.write_txn()?;
        self.queue.cleanup_task_queue(&mut wtxn)?;
        wtxn.commit()?;

        let rtxn = self.env.read_txn().map_err(Error::HeedTransaction)?;
        let (batch, mut processing_batch) = match self
            .create_next_batch(&rtxn, &previous_processing_batch.processing)
            .map_err(|e| Error::CreateBatch(Box::new(e)))?
        {
            Some(batch) => batch,
            None => {
                *self.processing_tasks.write().unwrap() = previous_processing_batch;
                // we have time to flush events
                self.scheduler.notify_events();
                return Ok(TickOutcome::WaitForSignal);
            }
        };
        let index_uid = batch.index_uid().map(ToOwned::to_owned);
        drop(rtxn);

        // 1. store the starting date with the bitmap of processing tasks.
        let mut ids = batch.ids();
        let processed_tasks = ids.len();

        // We reset the must_stop flag to be sure that we don't stop processing tasks
        self.scheduler.must_stop_processing.reset();
        let progress = self
            .processing_tasks
            .write()
            .unwrap()
            // We can clone the processing batch here because we don't want its modification to affect the view of the processing batches
            .start_processing(processing_batch.clone(), ids.clone());

        #[cfg(test)]
        self.breakpoint(crate::test_utils::Breakpoint::BatchCreated);

        self.scheduler.waker.send(ModifiedTasks::Some { ids: ids.clone() }).unwrap();

        // 2. Process the tasks
        let res = {
            let cloned_index_scheduler = self.private_clone();
            let processing_batch = &mut processing_batch;
            let progress = progress.clone();
            std::thread::scope(|s| {
                let p = progress.clone();
                let handle = std::thread::Builder::new()
                    .name(String::from("batch-operation"))
                    .spawn_scoped(s, move || {
                        cloned_index_scheduler.process_batch(
                            batch,
                            processing_batch,
                            p,
                            &self.network(),
                        )
                    })
                    .unwrap();

                match handle.join() {
                    Ok(ret) => {
                        if ret.is_err() {
                            if let Ok(progress_view) =
                                serde_json::to_string(&progress.as_progress_view())
                            {
                                tracing::warn!("Batch failed while doing: {progress_view}")
                            }
                        }
                        ret
                    }
                    Err(panic) => {
                        if let Ok(progress_view) =
                            serde_json::to_string(&progress.as_progress_view())
                        {
                            tracing::warn!("Batch failed while doing: {progress_view}")
                        }
                        let msg = match panic.downcast_ref::<&'static str>() {
                            Some(s) => *s,
                            None => match panic.downcast_ref::<String>() {
                                Some(s) => &s[..],
                                None => "Box<dyn Any>",
                            },
                        };
                        Err(Error::ProcessBatchPanicked(msg.to_string()))
                    }
                }
            })
        };

        // Reset the currently updating index to relinquish the index handle
        self.index_mapper.set_currently_updating_index(None);

        #[cfg(test)]
        self.maybe_fail(crate::test_utils::FailureLocation::AcquiringWtxn)?;

        progress.update_progress(BatchProgress::WritingTasksToDisk);

        processing_batch.finished();

        // whether the batch made progress.
        // a batch make progress if it failed or if it contains at least one fully processed (or cancelled) task.
        //
        // if a batch did not make progress, it means that all of its tasks are waiting on the scheduler to make progress,
        // and so we must wait for new tasks. Such a batch is not persisted to DB, and is resumed on the next tick.
        let mut batch_made_progress = false;
        let mut stop_scheduler_forever = false;
        let mut wtxn = self.env.write_txn().map_err(Error::HeedTransaction)?;
        let mut canceled = RoaringBitmap::new();
        let mut process_batch_info = ProcessBatchInfo::default();

        match res {
            Ok((tasks, info)) => {
                #[cfg(test)]
                self.breakpoint(crate::test_utils::Breakpoint::ProcessBatchSucceeded);

                let (task_progress, task_progress_obj) = AtomicTaskStep::new(tasks.len() as u32);
                progress.update_progress(task_progress_obj);
                process_batch_info = info;
                let mut success = 0;
                let mut failure = 0;
                let mut canceled_by = None;

                #[allow(unused_variables)]
                for (i, mut task) in tasks.into_iter().enumerate() {
                    task_progress.fetch_add(1, Ordering::Relaxed);
                    processing_batch.update_from_task(&task);
                    if !matches!(task.status, Status::Processing | Status::Enqueued) {
                        batch_made_progress = true;
                        processing_batch.finish_task(&mut task);
                    }
                    if task.status == Status::Canceled {
                        canceled.insert(task.uid);
                        canceled_by = task.canceled_by;
                    }

                    #[cfg(test)]
                    self.maybe_fail(
                        crate::test_utils::FailureLocation::UpdatingTaskAfterProcessBatchSuccess {
                            task_uid: i as u32,
                        },
                    )?;

                    match task.error {
                        Some(_) => failure += 1,
                        None => success += 1,
                    }

                    self.queue
                        .tasks
                        .update_task(&mut wtxn, &mut task)
                        .map_err(|e| Error::UnrecoverableError(Box::new(e)))?;
                }
                if let Some(canceled_by) = canceled_by {
                    self.queue.tasks.canceled_by.put(&mut wtxn, &canceled_by, &canceled)?;
                }
                tracing::info!("A batch of tasks was successfully completed with {success} successful tasks and {failure} failed tasks.");
            }
            // If we have an abortion error we must stop the tick here and re-schedule tasks.
            Err(Error::Milli {
                error: milli::Error::InternalError(milli::InternalError::AbortedIndexation),
                ..
            })
            | Err(Error::AbortedTask) => {
                #[cfg(test)]
                self.breakpoint(crate::test_utils::Breakpoint::AbortedIndexation);
                wtxn.abort();

                tracing::info!("A batch of tasks was aborted.");
                // We make sure that we don't call `stop_processing` on the `processing_tasks`,
                // this is because we want to let the next tick call `create_next_batch` and keep
                // the `started_at` date times and `processings` of the current processing tasks.
                // This date time is used by the task cancelation to store the right `started_at`
                // date in the task on disk.
                return Ok(TickOutcome::TickAgain(0));
            }
            // If an index said it was full, we need to:
            // 1. identify which index is full
            // 2. close the associated environment
            // 3. resize it
            // 4. re-schedule tasks
            Err(Error::Milli {
                error: milli::Error::UserError(milli::UserError::MaxDatabaseSizeReached),
                ..
            }) if index_uid.is_some() => {
                // fixme: add index_uid to match to avoid the unwrap
                let index_uid = index_uid.unwrap();
                // fixme: handle error more gracefully? not sure when this could happen

                self.index_mapper.resize_index(&wtxn, AnyIndex::new(&index_uid))?;
                wtxn.abort();

                tracing::info!("The max database size was reached. Resizing the index.");

                return Ok(TickOutcome::TickAgain(0));
            }
            // In case of a failure we must get back and patch all the tasks with the error.
            Err(err) => {
                // always persist failed batches
                batch_made_progress = true;

                #[cfg(test)]
                self.breakpoint(crate::test_utils::Breakpoint::ProcessBatchFailed);
                let (task_progress, task_progress_obj) = AtomicTaskStep::new(ids.len() as u32);
                progress.update_progress(task_progress_obj);

                if matches!(err, Error::DatabaseUpgrade(_)) {
                    tracing::error!(
                        "Upgrade task failed, tasks won't be processed until the following issue is fixed: {err}"
                    );
                    stop_scheduler_forever = true;
                }
                let error: ResponseError = err.into();
                for id in ids.iter() {
                    task_progress.fetch_add(1, Ordering::Relaxed);
                    let mut task = self
                        .queue
                        .tasks
                        .get_task(&wtxn, id)
                        .map_err(|e| Error::UnrecoverableError(Box::new(e)))?
                        .ok_or_else(|| Error::CorruptedTaskQueue {
                            file: file!(),
                            message: format!(
                                "Task content not found for uid `{id}` when updating the tasks for process batch failure"
                            ),
                        })?;
                    task.status = Status::Failed;
                    task.error = Some(error.clone());
                    task.details = task.details.map(|d| d.to_failed());
                    processing_batch.update_from_task(&task);
                    if !matches!(task.status, Status::Processing | Status::Enqueued) {
                        processing_batch.finish_task(&mut task);
                    }

                    #[cfg(test)]
                    self.maybe_fail(
                        crate::test_utils::FailureLocation::UpdatingTaskAfterProcessBatchFailure,
                    )?;

                    tracing::error!("Batch failed {}", error);

                    self.queue
                        .tasks
                        .update_task(&mut wtxn, &mut task)
                        .map_err(|e| Error::UnrecoverableError(Box::new(e)))?;
                }
            }
        }

        // We must re-add the canceled task so they're part of the same batch.
        ids |= canceled;

        let ProcessBatchInfo { congestion, pre_commit_dabases_sizes, post_commit_dabases_sizes } =
            process_batch_info;

        processing_batch.write_stats(
            &progress,
            congestion,
            pre_commit_dabases_sizes,
            post_commit_dabases_sizes,
        );

        if let Some(congestion) = congestion {
            tracing::debug!(
                "Channel congestion metrics - Attempts: {}, Blocked attempts: {}  ({:.1}% congestion)",
                congestion.attempts,
                congestion.blocking_attempts,
                congestion.congestion_ratio(),
            );
        }

        tracing::debug!("call trace: {:?}", progress.accumulated_durations());

        if batch_made_progress {
            self.queue.write_batch(&mut wtxn, processing_batch, &ids)?;
        }

        #[cfg(test)]
        self.maybe_fail(crate::test_utils::FailureLocation::CommittingWtxn)?;

        wtxn.commit().map_err(Error::HeedTransaction)?;

        self.scheduler.waker.send(ModifiedTasks::Some { ids: ids.clone() }).unwrap();

        if batch_made_progress {
            // We should stop processing AFTER everything is processed and written to disk otherwise, a batch (which only lives in RAM) may appear in the processing task
            // and then become « not found » for some time until the commit everything is written and the final commit is made.
            self.processing_tasks.write().unwrap().stop_processing();

            // Once the tasks are committed, we should delete all the update files associated ASAP to avoid leaking files in case of a restart
            tracing::debug!("Deleting the update files");

            //We take one read transaction **per thread**. Then, every thread is going to pull out new IDs from the roaring bitmap with the help of an atomic shared index into the bitmap
            let idx = AtomicU32::new(0);
            (0..current_num_threads()).into_par_iter().try_for_each(|_| -> Result<()> {
                let rtxn = self.read_txn()?;
                while let Some(id) = ids.select(idx.fetch_add(1, Ordering::Relaxed)) {
                    let task = self
                        .queue
                        .tasks
                        .get_task(&rtxn, id)
                        .map_err(|e| Error::UnrecoverableError(Box::new(e)))?
                        .ok_or_else(|| Error::CorruptedTaskQueue {
                            file: file!(),
                            message: format!(
                                "Task content not found for uid `{id}` when deleting the persisted task data"
                            ),
                        })?;
                    if let Err(e) = self.queue.delete_persisted_task_data(&task) {
                        tracing::error!(
                        "Failure to delete the content files associated with task {}. Error: {e}",
                        task.uid
                    );
                    }
                }
                Ok(())
            })?;

            self.notify_webhooks(ids);
        }

        #[cfg(test)]
        self.breakpoint(crate::test_utils::Breakpoint::AfterProcessing);
        if stop_scheduler_forever {
            Ok(TickOutcome::StopProcessingForever)
        } else {
            Ok(TickOutcome::TickAgain(processed_tasks))
        }
    }
}

#[derive(Debug, Clone)]
pub enum ModifiedTasks {
    StartProcessing,
    Some { ids: RoaringBitmap },
}
