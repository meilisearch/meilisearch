use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{remove_file, File};
use std::io::{ErrorKind, Seek, SeekFrom};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use byte_unit::Byte;
use meilisearch_types::batches::BatchId;
use meilisearch_types::heed::{Database, RoTxn, RwTxn};
use meilisearch_types::index_uid::{AnyIndex, DsrIndex, ProfileIndex, UserIndex};
use meilisearch_types::milli::heed::CompactionOption;
use meilisearch_types::milli::progress::{EmbedderStats, Progress, VariableNameStep};
use meilisearch_types::milli::{
    self, CboRoaringBitmapCodec, ChannelCongestion, MustStopProcessing,
};
use meilisearch_types::network::Network;
use meilisearch_types::tasks::{
    Details, DsrUpdate, IndexSwap, Kind, KindWithContent, Status, Task,
};
use meilisearch_types::versioning::{VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH};
use milli::update::Settings as MilliSettings;
use roaring::{MultiOps, RoaringBitmap};
use tempfile::{PersistError, TempPath};
use time::OffsetDateTime;

use super::create_batch::Batch;
use crate::processing::{
    AtomicBatchStep, AtomicTaskStep, CreateIndexProgress, DeleteIndexProgress, FinalizingIndexStep,
    IndexCompaction, InnerSwappingTwoIndexes, SwappingTheIndexes, TaskCancelationProgress,
    TaskDeletionProgress, UpdateIndexProgress,
};
use crate::scheduler::create_batch::IndexOperation;
use crate::utils::{consecutive_ranges, swap_index_uid_in_task, ProcessingBatch};
use crate::{Error, IndexScheduler, IndexUid, ModifiedTasks, Result, TaskId, BEI128};

/// The name of the copy of the data.mdb file used during compaction.
const DATA_MDB_COPY_NAME: &str = "data.mdb.cpy";

#[derive(Debug, Default)]
pub struct ProcessBatchInfo {
    /// The write channel congestion. None when unavailable: settings update.
    pub congestion: Option<ChannelCongestion>,
    /// The sizes of the different databases before starting the indexation.
    pub pre_commit_dabases_sizes: indexmap::IndexMap<&'static str, usize>,
    /// The sizes of the different databases after commiting the indexation.
    pub post_commit_dabases_sizes: indexmap::IndexMap<&'static str, usize>,
}

impl IndexScheduler {
    /// Apply the operation associated with the given batch.
    ///
    /// ## Return
    /// The list of tasks that were processed. The metadata of each task in the returned
    /// list is updated accordingly, with the exception of the its date fields
    /// [`finished_at`](meilisearch_types::tasks::Task::finished_at) and [`started_at`](meilisearch_types::tasks::Task::started_at).
    #[tracing::instrument(level = "trace", skip(self, batch, progress), target = "indexing::scheduler", fields(batch=batch.to_string()))]
    pub(crate) fn process_batch(
        &self,
        batch: Batch,
        current_batch: &mut ProcessingBatch,
        progress: Progress,
        network: &Network,
    ) -> Result<(Vec<Task>, ProcessBatchInfo)> {
        #[cfg(test)]
        {
            self.maybe_fail(crate::test_utils::FailureLocation::InsideProcessBatch)?;
            self.maybe_fail(crate::test_utils::FailureLocation::PanicInsideProcessBatch)?;
            self.breakpoint(crate::test_utils::Breakpoint::InsideProcessBatch);
        }

        let ids = batch.ids().clone();

        match batch {
            Batch::TaskCancelation { mut task } => {
                // 1. Retrieve the tasks that matched the query at enqueue-time.
                let matched_tasks =
                    if let KindWithContent::TaskCancelation { tasks, query: _ } = &task.kind {
                        tasks
                    } else {
                        unreachable!()
                    };

                let rtxn = self.env.read_txn()?;
                let mut canceled_tasks = self.cancel_matched_tasks(
                    &rtxn,
                    task.uid,
                    current_batch,
                    matched_tasks,
                    &progress,
                )?;

                task.status = Status::Succeeded;
                match &mut task.details {
                    Some(Details::TaskCancelation {
                        matched_tasks: _,
                        canceled_tasks: canceled_tasks_details,
                        original_filter: _,
                    }) => {
                        *canceled_tasks_details = Some(canceled_tasks.len() as u64);
                    }
                    _ => unreachable!(),
                }

                canceled_tasks.push(task);

                Ok((canceled_tasks, ProcessBatchInfo::default()))
            }
            Batch::TaskDeletions(mut tasks) => {
                // 1. Retrieve the tasks that matched the query at enqueue-time.
                let mut matched_tasks = RoaringBitmap::new();

                for task in tasks.iter() {
                    if let KindWithContent::TaskDeletion { tasks, query: _ } = &task.kind {
                        matched_tasks |= tasks;
                    } else {
                        unreachable!()
                    }
                }

                let mut deleted_tasks = self.delete_matched_tasks(&matched_tasks, &progress)?;

                for task in tasks.iter_mut() {
                    task.status = Status::Succeeded;
                    let KindWithContent::TaskDeletion { tasks, query: _ } = &task.kind else {
                        unreachable!()
                    };

                    let deleted_tasks_count = deleted_tasks.intersection_len(tasks);
                    deleted_tasks -= tasks;

                    match &mut task.details {
                        Some(Details::TaskDeletion {
                            matched_tasks: _,
                            deleted_tasks,
                            original_filter: _,
                        }) => {
                            *deleted_tasks = Some(deleted_tasks_count);
                        }
                        _ => unreachable!(),
                    }
                }

                debug_assert!(
                    deleted_tasks.is_empty(),
                    "There should be no tasks left to delete after processing the batch"
                );

                Ok((tasks, ProcessBatchInfo::default()))
            }
            Batch::SnapshotCreation(tasks) => self
                .process_snapshot(progress, tasks)
                .map(|tasks| (tasks, ProcessBatchInfo::default())),
            Batch::Dump(task) => self
                .process_dump_creation(progress, task)
                .map(|tasks| (tasks, ProcessBatchInfo::default())),
            Batch::IndexOperation { op, must_create_index } => {
                let index_name = op.index_uid().to_string();
                let index_uid = UserIndex::try_from_uid(&index_name)?;

                let index_updater = UserIndexUpdater {
                    index_scheduler: self,
                    index_uid,
                    network,
                    progress: &progress,
                    embedder_stats: &current_batch.embedder_stats,
                    operation: op,
                    task_ids: ids,
                };

                self.apply_index_update(index_updater, must_create_index, &progress)
            }
            Batch::IndexCreation { index_uid: index_name, primary_key, task } => {
                progress.update_progress(CreateIndexProgress::CreatingTheIndex);
                let index_uid = UserIndex::try_from_uid(&index_name)?;

                let wtxn = self.env.write_txn()?;
                if self.index_mapper.exists(&wtxn, index_uid)? {
                    return Err(Error::IndexAlreadyExists(index_name));
                }

                self.index_mapper.create_index(wtxn, index_uid, None, network.shards())?;

                self.process_batch(
                    Batch::IndexUpdate {
                        index_uid: index_name,
                        primary_key,
                        new_index_uid: None,
                        task,
                    },
                    current_batch,
                    progress,
                    network,
                )
            }
            Batch::IndexUpdate { index_uid, primary_key, new_index_uid, mut task } => {
                // reserve index update to user indexes, reserved indexes have a Meilisearch-controlled uid and pk
                let index_uid = UserIndex::try_from_uid(&index_uid)?;
                progress.update_progress(UpdateIndexProgress::UpdatingTheIndex);

                // Get the index (renamed or not)
                let rtxn = self.env.read_txn()?;
                let index = self.index_mapper.index(&rtxn, index_uid)?;
                let mut index_wtxn = index.write_txn()?;

                // Handle rename if new_index_uid is provided
                let final_index_uid = if let Some(new_uid) = &new_index_uid {
                    let new_uid = UserIndex::try_from_uid(new_uid)?;
                    if new_uid.uid() != index_uid.uid() {
                        index.set_updated_at(&mut index_wtxn, &OffsetDateTime::now_utc())?;

                        let mut wtxn = self.env.write_txn()?;
                        self.apply_index_swap(
                            &mut wtxn, &progress, task.uid, index_uid, new_uid, true,
                        )?;
                        wtxn.commit()?;

                        new_uid
                    } else {
                        new_uid
                    }
                } else {
                    index_uid
                };

                // Handle primary key update if provided
                if let Some(ref primary_key) = primary_key {
                    let mut builder = MilliSettings::new(
                        &mut index_wtxn,
                        &index,
                        self.index_mapper.indexer_config(),
                    );
                    builder.set_primary_key(primary_key.clone());
                    let must_stop_processing = self.scheduler.must_stop_processing.clone();

                    builder
                        .execute(
                            &must_stop_processing,
                            &progress,
                            self.ip_policy(),
                            current_batch.embedder_stats.clone(),
                        )
                        .map_err(|e| {
                            Error::from_milli(e, Some(final_index_uid.uid().to_string()))
                        })?;
                }

                index_wtxn.commit()?;
                // drop rtxn before starting a new wtxn on the same db
                drop(rtxn);

                task.status = Status::Succeeded;
                task.details = Some(Details::IndexInfo {
                    primary_key: primary_key.clone(),
                    new_index_uid: new_index_uid.clone(),
                    // we only display the old index uid if a rename happened => there is a new_index_uid
                    old_index_uid: new_index_uid.as_ref().map(|_| index_uid.uid().to_string()),
                });

                // if the update processed successfully, we're going to store the new
                // stats of the index. Since the tasks have already been processed and
                // this is a non-critical operation. If it fails, we should not fail
                // the entire batch.
                let res = || -> Result<()> {
                    let mut wtxn = self.env.write_txn()?;
                    let index_rtxn = index.read_txn()?;
                    let stats =
                        crate::index_mapper::IndexStats::new(&index, &index_rtxn).map_err(|e| {
                            Error::from_milli(e, Some(final_index_uid.uid().to_string()))
                        })?;
                    self.index_mapper.store_stats_of(&mut wtxn, final_index_uid, &stats)?;
                    wtxn.commit()?;
                    Ok(())
                }();

                match res {
                    Ok(_) => (),
                    Err(e) => tracing::error!(
                        error = &e as &dyn std::error::Error,
                        "Could not write the stats of the index"
                    ),
                }

                Ok((vec![task], ProcessBatchInfo::default()))
            }
            Batch::IndexDeletion { index_uid, index_has_been_created, mut tasks } => {
                let index_uid = UserIndex::try_from_uid(&index_uid)?;
                let number_of_documents =
                    self.process_index_deletion(index_uid, &progress, index_has_been_created)?;

                // We set all the tasks details to the default value.
                for task in &mut tasks {
                    task.status = Status::Succeeded;
                    task.details = match &task.kind {
                        KindWithContent::IndexDeletion { .. } => {
                            Some(Details::ClearAll { deleted_documents: Some(number_of_documents) })
                        }
                        otherwise => otherwise.default_finished_details(),
                    };
                }

                // Here we could also show that all the internal database sizes goes to 0
                // but it would mean opening the index and that's costly.
                Ok((tasks, ProcessBatchInfo::default()))
            }
            Batch::IndexSwap { mut task } => {
                progress.update_progress(SwappingTheIndexes::EnsuringCorrectnessOfTheSwap);

                let mut wtxn = self.env.write_txn()?;
                let swaps = if let KindWithContent::IndexSwap { swaps } = &task.kind {
                    swaps
                } else {
                    unreachable!()
                };
                let mut not_found_indexes = BTreeSet::new();
                let mut found_indexes_but_should_not = BTreeSet::new();
                for IndexSwap { indexes: (lhs, rhs), rename } in swaps {
                    // only support user indexes: it doesn't make sense to swap reserved indexes.
                    let lhs = UserIndex::try_from_uid(lhs)?;
                    let rhs = UserIndex::try_from_uid(rhs)?;
                    let index_exists = self.index_mapper.index_exists(&wtxn, lhs)?;
                    if !index_exists {
                        not_found_indexes.insert(lhs.uid());
                    }
                    let index_exists = self.index_mapper.index_exists(&wtxn, rhs)?;
                    match (index_exists, rename) {
                        (true, true) => found_indexes_but_should_not.insert((lhs.uid(), rhs.uid())),
                        (false, false) => not_found_indexes.insert(rhs.uid()),
                        (true, false) | (false, true) => true, // random value we don't read it anyway
                    };
                }
                if !not_found_indexes.is_empty() {
                    if not_found_indexes.len() == 1 {
                        return Err(Error::SwapIndexNotFound(
                            not_found_indexes.into_iter().next().unwrap().to_owned(),
                        ));
                    } else {
                        return Err(Error::SwapIndexesNotFound(
                            not_found_indexes.into_iter().map(ToString::to_string).collect(),
                        ));
                    }
                }
                if !found_indexes_but_should_not.is_empty() {
                    if found_indexes_but_should_not.len() == 1 {
                        let (lhs, rhs) = found_indexes_but_should_not.into_iter().next().unwrap();
                        return Err(Error::SwapIndexFoundDuringRename(
                            lhs.to_owned(),
                            rhs.to_owned(),
                        ));
                    } else {
                        return Err(Error::SwapIndexesFoundDuringRename(
                            found_indexes_but_should_not
                                .into_iter()
                                .map(|(_, rhs)| rhs.to_string())
                                .collect(),
                        ));
                    }
                }
                progress.update_progress(SwappingTheIndexes::SwappingTheIndexes);
                for (step, swap) in swaps.iter().enumerate() {
                    progress.update_progress(VariableNameStep::<SwappingTheIndexes>::new(
                        format!("swapping index {} and {}", swap.indexes.0, swap.indexes.1),
                        step as u32,
                        swaps.len() as u32,
                    ));

                    let lhs = UserIndex::try_from_uid(&swap.indexes.0)?;
                    let rhs = UserIndex::try_from_uid(&swap.indexes.1)?;
                    self.apply_index_swap(&mut wtxn, &progress, task.uid, lhs, rhs, swap.rename)?;
                }
                wtxn.commit()?;
                task.status = Status::Succeeded;
                Ok((vec![task], ProcessBatchInfo::default()))
            }
            Batch::IndexCompaction { index_uid: _, mut task } => {
                let KindWithContent::IndexCompaction { index_uid } = &task.kind else {
                    unreachable!()
                };

                let index_uid = UserIndex::try_from_uid(index_uid)?;

                let rtxn = self.env.read_txn()?;
                let ret = catch_unwind(AssertUnwindSafe(|| {
                    self.apply_compaction(&rtxn, &progress, index_uid)
                }));

                let (pre_size, post_size) = match ret {
                    Ok(Ok(stats)) => stats,
                    Ok(Err(Error::AbortedTask)) => return Err(Error::AbortedTask),
                    Ok(Err(e)) => return Err(e),
                    Err(e) => {
                        let msg = match e.downcast_ref::<&'static str>() {
                            Some(s) => *s,
                            None => match e.downcast_ref::<String>() {
                                Some(s) => &s[..],
                                None => "Box<dyn Any>",
                            },
                        };
                        return Err(Error::Export(Box::new(Error::ProcessBatchPanicked(
                            msg.to_string(),
                        ))));
                    }
                };

                task.status = Status::Succeeded;
                if let Some(Details::IndexCompaction {
                    index_uid: _,
                    pre_compaction_size,
                    post_compaction_size,
                }) = task.details.as_mut()
                {
                    *pre_compaction_size = Some(Byte::from_u64(pre_size));
                    *post_compaction_size = Some(Byte::from_u64(post_size));
                }

                Ok((vec![task], ProcessBatchInfo::default()))
            }
            Batch::Export { mut task } => {
                let KindWithContent::Export { url, api_key, payload_size, indexes } = &task.kind
                else {
                    unreachable!()
                };

                let ret = catch_unwind(AssertUnwindSafe(|| {
                    self.process_export(
                        url,
                        api_key.as_deref(),
                        payload_size.as_ref(),
                        indexes,
                        progress,
                    )
                }));

                let stats = match ret {
                    Ok(Ok(stats)) => stats,
                    Ok(Err(Error::AbortedTask)) => return Err(Error::AbortedTask),
                    // If the error code has been set by the process_export function, we return the error
                    err @ Ok(Err(Error::WithCustomErrorCode(_, _))) => {
                        return Err(err.unwrap().unwrap_err())
                    }
                    Ok(Err(e)) => return Err(Error::Export(Box::new(e))),
                    Err(e) => {
                        let msg = match e.downcast_ref::<&'static str>() {
                            Some(s) => *s,
                            None => match e.downcast_ref::<String>() {
                                Some(s) => &s[..],
                                None => "Box<dyn Any>",
                            },
                        };
                        return Err(Error::Export(Box::new(Error::ProcessBatchPanicked(
                            msg.to_string(),
                        ))));
                    }
                };

                task.status = Status::Succeeded;
                if let Some(Details::Export { indexes, .. }) = task.details.as_mut() {
                    *indexes = stats;
                }
                Ok((vec![task], ProcessBatchInfo::default()))
            }
            Batch::UpgradeDatabase { mut tasks } => {
                let KindWithContent::UpgradeDatabase { from } = tasks.last().unwrap().kind else {
                    unreachable!();
                };

                let ret = catch_unwind(AssertUnwindSafe(|| self.process_upgrade(from, progress)));
                match ret {
                    Ok(Ok(())) => (),
                    Ok(Err(Error::AbortedTask)) => return Err(Error::AbortedTask),
                    Ok(Err(e)) => return Err(Error::DatabaseUpgrade(Box::new(e))),
                    Err(e) => {
                        let msg = match e.downcast_ref::<&'static str>() {
                            Some(s) => *s,
                            None => match e.downcast_ref::<String>() {
                                Some(s) => &s[..],
                                None => "Box<dyn Any>",
                            },
                        };
                        return Err(Error::DatabaseUpgrade(Box::new(Error::ProcessBatchPanicked(
                            msg.to_string(),
                        ))));
                    }
                }

                for task in tasks.iter_mut() {
                    task.status = Status::Succeeded;
                    // Since this task can be retried we must reset its error status
                    task.error = None;
                }

                Ok((tasks, ProcessBatchInfo::default()))
            }
            Batch::NetworkIndexBatch { network_task, inner_batch } => {
                self.process_network_index_batch(network_task, inner_batch, current_batch, progress)
            }
            Batch::NetworkReady { task } => self.process_network_ready(task, progress),
            Batch::DsrUpdate { rules, tasks, must_create_index } => {
                let updater = DsrIndexUpdater {
                    index_scheduler: self,
                    progress: &progress,
                    must_stop_processing: &self.scheduler.must_stop_processing,
                    embedder_stats: &current_batch.embedder_stats,
                    updates: rules.as_slice(),
                    tasks,
                };

                self.apply_index_update(updater, must_create_index, &progress)
            }
            Batch::DsrClear { mut tasks } => {
                let index_uid = DsrIndex;

                let number_of_documents = self.process_index_deletion(
                    index_uid, &progress, true, // do not error if the DSR index does not exist
                )?;

                // We set all the tasks details to the default value.
                for task in &mut tasks {
                    task.status = Status::Succeeded;
                    task.details = match &task.kind {
                        KindWithContent::DsrClear => {
                            Some(Details::ClearAll { deleted_documents: Some(number_of_documents) })
                        }
                        otherwise => otherwise.default_finished_details(),
                    };
                }

                // Here we could also show that all the internal database sizes goes to 0
                // but it would mean opening the index and that's costly.
                Ok((tasks, ProcessBatchInfo::default()))
            }
            Batch::ProfileUpdate { tasks, updates, must_create_index } => {
                let index_updater = ProfileIndexUpdater {
                    index_scheduler: self,
                    progress: &progress,
                    must_stop_processing: &self.scheduler.must_stop_processing,
                    embedder_stats: &current_batch.embedder_stats,
                    updates: updates.as_slice(),
                    tasks,
                };
                self.apply_index_update(index_updater, must_create_index, &progress)
            }
            Batch::VerbUpdate { tasks, must_create_index } => {
                let index_updater = VerbIndexUpdater {
                    index_scheduler: self,
                    progress: &progress,
                    must_stop_processing: &self.scheduler.must_stop_processing,
                    embedder_stats: &current_batch.embedder_stats,
                    tasks,
                };
                self.apply_index_update(index_updater, must_create_index, &progress)
            }
        }
    }

    fn apply_index_update<'a, U>(
        &self,
        index_updater: U,
        must_create_index: bool,
        progress: &Progress,
    ) -> Result<(Vec<Task>, ProcessBatchInfo)>
    where
        U: IndexUpdater<'a>,
    {
        let index_uid = index_updater.index_uid();

        tracing::debug!("must create index: {must_create_index}");

        let (index, settings_congestion) = if must_create_index {
            // create the index if it doesn't already exist
            let wtxn = self.env.write_txn()?;

            index_updater.create_index(wtxn)?
        } else {
            let rtxn = self.env.read_txn()?;
            let index = self.index_mapper.index(&rtxn, index_uid)?;
            (index, None)
        };

        if must_create_index {
            tracing::debug!("creating metadata");
            index_updater.create_metadata(&index)?;
        }

        let mut index_wtxn = index.write_txn()?;

        let index_version = index.get_version(&index_wtxn)?.unwrap_or((1, 12, 0));
        let package_version = (VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH);
        if index_version != package_version {
            return Err(Error::IndexVersionMismatch {
                index: index_uid.uid().to_string(),
                index_version,
                package_version,
            });
        }

        // the index operation can take a long time, so save this handle to make it available to the search for the duration of the tick
        self.index_mapper
            .set_currently_updating_index(Some((index_uid.uid().to_string(), index.clone())));

        let pre_commit_dabases_sizes = index.database_sizes(&index_wtxn)?;
        let (tasks, update_congestion) = index_updater.update_index(&mut index_wtxn, &index)?;

        {
            progress.update_progress(FinalizingIndexStep::Committing);
            let span = tracing::trace_span!(target: "indexing::scheduler", "commit");
            let _entered = span.enter();

            index_wtxn.commit()?;
        }

        // if the update processed successfully, we're going to store the new
        // stats of the index. Since the tasks have already been processed and
        // this is a non-critical operation. If it fails, we should not fail
        // the entire batch.
        let mut post_commit_dabases_sizes = None;
        let res = || -> Result<()> {
            progress.update_progress(FinalizingIndexStep::ComputingStats);
            let index_rtxn = index.read_txn()?;
            let stats = crate::index_mapper::IndexStats::new(&index, &index_rtxn)
                .map_err(|e| Error::from_milli(e, Some(index_uid.uid().to_string())))?;
            let mut wtxn = self.env.write_txn()?;
            self.index_mapper.store_stats_of(&mut wtxn, index_uid, &stats)?;
            post_commit_dabases_sizes = Some(index.database_sizes(&index_rtxn)?);
            wtxn.commit()?;
            Ok(())
        }();

        match res {
            Ok(_) => (),
            Err(e) => tracing::error!(
                error = &e as &dyn std::error::Error,
                "Could not write the stats of the index"
            ),
        }

        let info = ProcessBatchInfo {
            congestion: ChannelCongestion::merge(settings_congestion, update_congestion),
            // In case we fail to the get post-commit sizes we decide
            // that nothing changed and use the pre-commit sizes.
            post_commit_dabases_sizes: post_commit_dabases_sizes
                .unwrap_or_else(|| pre_commit_dabases_sizes.clone()),
            pre_commit_dabases_sizes,
        };

        Ok((tasks, info))
    }

    fn apply_compaction<'a>(
        &self,
        rtxn: &RoTxn,
        progress: &Progress,
        index_uid: impl IndexUid<'a>,
    ) -> Result<(u64, u64)> {
        // 1. Verify that the index exists
        if !self.index_mapper.index_exists(rtxn, index_uid)? {
            return Err(Error::IndexNotFound(index_uid.uid().to_owned()));
        }

        // 2. We retrieve the index and create a temporary file in the index directory
        progress.update_progress(IndexCompaction::RetrieveTheIndex);
        let index = self.index_mapper.index(rtxn, index_uid)?;

        // the index operation can take a long time, so save this handle to make it available to the search for the duration of the tick
        self.index_mapper
            .set_currently_updating_index(Some((index_uid.uid().to_string(), index.clone())));

        progress.update_progress(IndexCompaction::CreateTemporaryFile);
        let src_path = index.path().join("data.mdb");
        let pre_size = std::fs::metadata(&src_path)?.len();

        let dst_path = TempPath::try_from_path(index.path().join(DATA_MDB_COPY_NAME))?;
        let file = File::create(&dst_path)?;
        let mut file = tempfile::NamedTempFile::from_parts(file, dst_path);

        // 3. We copy the index data to the temporary file
        progress.update_progress(IndexCompaction::CopyAndCompactTheIndex);
        index.copy_to_file(file.as_file_mut(), CompactionOption::Enabled).map_err(|error| {
            Error::Milli { error, index_uid: Some(index_uid.uid().to_string()) }
        })?;
        // ...and reset the file position as specified in the documentation
        file.seek(SeekFrom::Start(0))?;

        // 4. We replace the index data file with the temporary file
        progress.update_progress(IndexCompaction::PersistTheCompactedIndex);
        match file.persist(src_path) {
            Ok(file) => file.sync_all()?,
            // TODO see if we have a _resource busy_ error and probably handle this by:
            //      1. closing the index, 2. replacing and 3. reopening it
            Err(PersistError { error, file: _ }) => return Err(Error::IoError(error)),
        };

        // 5. Prepare to close the index
        progress.update_progress(IndexCompaction::CloseTheIndex);

        // unmark that the index is the processing one so we don't keep a handle to it, preventing its closing
        self.index_mapper.set_currently_updating_index(None);

        self.index_mapper.close_index(rtxn, index_uid)?;
        drop(index);

        progress.update_progress(IndexCompaction::ReopenTheIndex);
        // 6. Reopen the index
        // The index will use the compacted data file when being reopened
        let index = self.index_mapper.index(rtxn, index_uid)?;

        // if the update processed successfully, we're going to store the new
        // stats of the index. Since the tasks have already been processed and
        // this is a non-critical operation. If it fails, we should not fail
        // the entire batch.
        let res = || -> Result<_> {
            let mut wtxn = self.env.write_txn()?;
            let index_rtxn = index.read_txn()?;
            let stats = crate::index_mapper::IndexStats::new(&index, &index_rtxn)
                .map_err(|e| Error::from_milli(e, Some(index_uid.uid().to_string())))?;
            self.index_mapper.store_stats_of(&mut wtxn, index_uid, &stats)?;
            wtxn.commit()?;
            Ok(stats.database_size)
        }();

        let post_size = match res {
            Ok(post_size) => post_size,
            Err(e) => {
                tracing::error!(
                    error = &e as &dyn std::error::Error,
                    "Could not write the stats of the index"
                );
                0
            }
        };

        Ok((pre_size, post_size))
    }

    /// Swap the index `lhs` with the index `rhs`.
    fn apply_index_swap(
        &self,
        wtxn: &mut RwTxn,
        progress: &Progress,
        task_id: u32,
        lhs: UserIndex<'_>,
        rhs: UserIndex<'_>,
        rename: bool,
    ) -> Result<()> {
        progress.update_progress(InnerSwappingTwoIndexes::RetrieveTheTasks);
        // 1. Verify that both lhs and rhs are existing indexes
        let index_lhs_exists = self.index_mapper.index_exists(wtxn, lhs)?;
        if !index_lhs_exists {
            return Err(Error::IndexNotFound(lhs.uid().to_owned()));
        }
        if !rename {
            let index_rhs_exists = self.index_mapper.index_exists(wtxn, rhs)?;
            if !index_rhs_exists {
                return Err(Error::IndexNotFound(rhs.uid().to_owned()));
            }
        }

        // 2. Get the task set for index = name that appeared before the index swap task
        let mut index_lhs_task_ids = self.queue.tasks.index_tasks(wtxn, lhs.uid())?;
        index_lhs_task_ids.remove_range(task_id..);
        let mut index_rhs_task_ids = self.queue.tasks.index_tasks(wtxn, rhs.uid())?;
        index_rhs_task_ids.remove_range(task_id..);

        // 3. before_name -> new_name in the task's KindWithContent
        progress.update_progress(InnerSwappingTwoIndexes::UpdateTheTasks);
        let tasks_to_update = &index_lhs_task_ids | &index_rhs_task_ids;
        let (atomic, task_progress) = AtomicTaskStep::new(tasks_to_update.len() as u32);
        progress.update_progress(task_progress);

        for task_id in tasks_to_update {
            let mut task =
                self.queue.tasks.get_task(wtxn, task_id)?.ok_or_else(|| Error::CorruptedTaskQueue {
                    file: file!(),
                    message: format!(
                        "Task content not found for uid `{task_id}` when updating the tasks for index swap"
                    ),
                })?;
            swap_index_uid_in_task(&mut task, (lhs.uid(), rhs.uid()));
            self.queue.tasks.all_tasks.put(wtxn, &task_id, &task)?;
            atomic.fetch_add(1, Ordering::Relaxed);
        }

        // 4. remove the task from indexuid = before_name
        // 5. add the task to indexuid = after_name
        progress.update_progress(InnerSwappingTwoIndexes::UpdateTheIndexesMetadata);
        self.queue.tasks.update_index(wtxn, lhs.uid(), |lhs_tasks| {
            *lhs_tasks -= &index_lhs_task_ids;
            *lhs_tasks |= &index_rhs_task_ids;
        })?;
        self.queue.tasks.update_index(wtxn, rhs.uid(), |rhs_tasks| {
            *rhs_tasks -= &index_rhs_task_ids;
            *rhs_tasks |= &index_lhs_task_ids;
        })?;

        // 6. Swap in the index mapper
        if rename {
            self.index_mapper.rename(wtxn, lhs, rhs)?;
        } else {
            self.index_mapper.swap(wtxn, lhs, rhs)?;
        }

        Ok(())
    }

    /// Delete each given task from all the databases (if it is deleteable).
    ///
    /// Return the task IDs that were actually deleted.
    #[allow(clippy::reversed_empty_ranges)]
    fn delete_matched_tasks(
        &self,
        matched_tasks: &RoaringBitmap,
        progress: &Progress,
    ) -> Result<RoaringBitmap> {
        fn remove_task_datetimes(
            wtxn: &mut RwTxn<'_>,
            mut to_remove: HashMap<i128, RoaringBitmap>,
            db: Database<BEI128, CboRoaringBitmapCodec>,
        ) -> Result<()> {
            let Some((&min, &max)) = to_remove.keys().min().zip(to_remove.keys().max()) else {
                return Ok(());
            };

            let range = min..=max;

            // We iterate over the time database to see which ranges of timestamps need to be removed
            let iter = db.lazily_decode_data().range(wtxn, &range)?;
            let mut delete_range_start = None;
            let mut delete_ranges = Vec::new();
            let mut to_put: HashMap<i128, RoaringBitmap> = HashMap::new();
            for i in iter {
                let (timestamp, data) = i?;

                if let Some(to_remove) = to_remove.remove(&timestamp) {
                    let mut current =
                        data.decode().map_err(|e| Error::Anyhow(anyhow::anyhow!(e)))?;
                    current -= &to_remove;

                    if current.is_empty() {
                        delete_range_start.get_or_insert(timestamp);
                    } else {
                        // We could close the deletion range but it's not necessary because the new value will get reinserted anyway
                        to_put.insert(timestamp, current);
                    }
                } else if let Some(delete_range_start) = delete_range_start.take() {
                    // Current one must not be deleted so we need to skip it
                    delete_ranges.push(delete_range_start..timestamp);
                }
            }
            if let Some(delete_range_start) = delete_range_start.take() {
                delete_ranges.push(delete_range_start..(max + 1));
            }

            for range in delete_ranges {
                db.delete_range(wtxn, &range)?;
            }

            for (timestamp, data) in to_put {
                db.put(wtxn, &timestamp, &data)?;
            }

            Ok(())
        }

        fn remove_batch_datetimes(
            wtxn: &mut RwTxn<'_>,
            to_remove: &RoaringBitmap,
            db: Database<BEI128, CboRoaringBitmapCodec>,
        ) -> Result<()> {
            if to_remove.is_empty() {
                return Ok(());
            }

            // We iterate over the time database to see which ranges of timestamps need to be removed
            let iter = db.iter(wtxn)?;
            let mut delete_range_start = None;
            let mut delete_ranges = Vec::new();
            let mut to_put: HashMap<i128, RoaringBitmap> = HashMap::new();
            for i in iter {
                let (timestamp, mut current) = i?;

                if !current.is_disjoint(to_remove) {
                    current -= to_remove;

                    if current.is_empty() {
                        delete_range_start.get_or_insert(timestamp);
                    } else {
                        // We could close the deletion range but it's not necessary because the new value will get reinserted anyway
                        to_put.insert(timestamp, current);
                    }
                } else if let Some(delete_range_start) = delete_range_start.take() {
                    // Current one must not be deleted so we need to skip it
                    delete_ranges.push(delete_range_start..timestamp);
                }
            }
            if let Some(delete_range_start) = delete_range_start.take() {
                delete_ranges.push(delete_range_start..i128::MAX);
            }

            for range in delete_ranges {
                db.delete_range(wtxn, &range)?;
            }

            for (timestamp, data) in to_put {
                db.put(wtxn, &timestamp, &data)?;
            }

            Ok(())
        }

        progress.update_progress(TaskDeletionProgress::RetrievingTasks);

        let rtxn = self.env.read_txn()?;

        // 1. Remove from this list the tasks that we are not allowed to delete
        let processing_tasks = &self.processing_tasks.read().unwrap().processing.clone();
        let mut status_tasks = HashMap::new();
        for status in enum_iterator::all::<Status>() {
            let tasks_ids = self.queue.tasks.get_status(&rtxn, status)?;
            status_tasks.insert(status, tasks_ids);
        }
        let enqueued_tasks = status_tasks.get(&Status::Enqueued).unwrap(); // We added all statuses
        let all_task_ids = status_tasks.values().union();
        let mut to_remove_from_statuses = HashMap::new();
        let mut to_delete_tasks = all_task_ids.clone() & matched_tasks;
        to_delete_tasks -= &**processing_tasks;
        to_delete_tasks -= enqueued_tasks;

        // 2. We now have a list of tasks to delete. Read their metadata to list what needs to be updated.
        let mut affected_indexes = HashSet::<Rc<str>>::new();
        let mut affected_statuses = HashSet::new();
        let mut affected_kinds = HashSet::new();
        let mut affected_canceled_by = RoaringBitmap::new();
        // The tasks that have been removed *per batches*.
        let mut affected_batches: HashMap<BatchId, RoaringBitmap> = HashMap::new();
        let mut tasks_enqueued_to_remove: HashMap<i128, RoaringBitmap> = HashMap::new();
        let mut tasks_started_to_remove: HashMap<i128, RoaringBitmap> = HashMap::new();
        let mut tasks_finished_to_remove: HashMap<i128, RoaringBitmap> = HashMap::new();
        let (atomic_progress, task_progress) = AtomicTaskStep::new(to_delete_tasks.len() as u32);
        progress.update_progress(task_progress);

        for range in consecutive_ranges(&to_delete_tasks) {
            for task in self.queue.tasks.all_tasks.range(&rtxn, &range)? {
                let (task_id, task) = task?;

                affected_indexes.extend(task.indexes().into_iter().map(Rc::from));
                affected_statuses.insert(task.status);
                affected_kinds.insert(task.kind.as_kind());

                let enqueued_at = task.enqueued_at.unix_timestamp_nanos();
                tasks_enqueued_to_remove.entry(enqueued_at).or_default().insert(task_id);

                if let Some(started_at) = task.started_at {
                    tasks_started_to_remove
                        .entry(started_at.unix_timestamp_nanos())
                        .or_default()
                        .insert(task_id);
                }

                if let Some(finished_at) = task.finished_at {
                    tasks_finished_to_remove
                        .entry(finished_at.unix_timestamp_nanos())
                        .or_default()
                        .insert(task_id);
                }

                if let Some(canceled_by) = task.canceled_by {
                    affected_canceled_by.insert(canceled_by);
                }
                if let Some(batch_uid) = task.batch_uid {
                    affected_batches.entry(batch_uid).or_default().insert(task_id);
                }
                atomic_progress.fetch_add(1, Ordering::Relaxed);
            }
        }

        // 3. Read the tasks by indexes, statuses and kinds
        let mut affected_indexes_tasks = HashMap::new();
        for index in &affected_indexes {
            let tasks_ids = self.queue.tasks.index_tasks(&rtxn, index)?;
            affected_indexes_tasks.insert(index.clone(), tasks_ids);
        }

        let mut affected_kinds_tasks = HashMap::new();
        for kind in &affected_kinds {
            let tasks_ids = self.queue.tasks.get_kind(&rtxn, *kind)?;
            affected_kinds_tasks.insert(*kind, tasks_ids);
        }

        // 4. Read affected batches' tasks
        let mut to_remove_from_kinds = HashMap::new();
        let mut to_remove_from_indexes = HashMap::new();
        let mut to_delete_batches = RoaringBitmap::new();
        let affected_batches_bitmap = RoaringBitmap::from_iter(affected_batches.keys());
        progress.update_progress(TaskDeletionProgress::RetrievingBatchTasks);
        let (atomic_progress, task_progress) =
            AtomicBatchStep::new(affected_batches_bitmap.len() as u32);
        progress.update_progress(task_progress);

        for range in consecutive_ranges(&affected_batches_bitmap) {
            for batch in self.queue.batch_to_tasks_mapping.range(&rtxn, &range)? {
                let (batch_id, mut tasks) = batch?;
                let to_delete_tasks = affected_batches.remove(&batch_id).unwrap_or_default();
                tasks -= &to_delete_tasks;

                // Note: we never delete tasks from the mapping. It's error-prone
                // but intentional (perf). We make sure to filter the tasks from
                // the mapping when we read them.
                tasks &= &all_task_ids;

                // We must remove the batch entirely
                if tasks.is_empty() {
                    to_delete_batches.insert(batch_id);
                }

                // We must remove the batch from all the reverse indexes
                // that no longer has tasks for.
                for (index, index_tasks) in &affected_indexes_tasks {
                    if index_tasks.is_disjoint(&tasks) {
                        to_remove_from_indexes
                            .entry(index.clone())
                            .or_insert_with(RoaringBitmap::new)
                            .insert(batch_id);
                    }
                }

                for (status, status_tasks) in &status_tasks {
                    if status_tasks.is_disjoint(&tasks) {
                        to_remove_from_statuses
                            .entry(*status)
                            .or_insert_with(RoaringBitmap::new)
                            .insert(batch_id);
                    }
                }

                for (kind, kind_tasks) in &affected_kinds_tasks {
                    if kind_tasks.is_disjoint(&tasks) {
                        to_remove_from_kinds
                            .entry(*kind)
                            .or_insert_with(RoaringBitmap::new)
                            .insert(batch_id);
                    }
                }

                // Note: no need to delete the persisted task data since
                // we can only delete succeeded, failed, and canceled tasks.
                // In each of those cases, the persisted data is supposed to
                // have been deleted already.

                atomic_progress.fetch_add(1, Ordering::Relaxed);
            }
        }

        // Drop the read transaction before starting the write transaction
        // to avoid reading stale task data.
        drop(affected_indexes_tasks);
        drop(affected_kinds_tasks);
        drop(status_tasks);
        drop(rtxn);

        let mut owned_wtxn = self.env.write_txn()?;
        // This is just to avoid having to use &mut wtxn everywhere
        // and have cleaner code, no shenanigan involved here.
        let wtxn = &mut owned_wtxn;

        // 7. Remove task datetimes
        progress.update_progress(TaskDeletionProgress::DeletingTasksDateTime);
        remove_task_datetimes(wtxn, tasks_enqueued_to_remove, self.queue.tasks.enqueued_at)?;
        remove_task_datetimes(wtxn, tasks_started_to_remove, self.queue.tasks.started_at)?;
        remove_task_datetimes(wtxn, tasks_finished_to_remove, self.queue.tasks.finished_at)?;

        // 8. Delete batches datetimes
        progress.update_progress(TaskDeletionProgress::DeletingBatchesDateTime);
        remove_batch_datetimes(wtxn, &to_delete_batches, self.queue.batches.enqueued_at)?;
        remove_batch_datetimes(wtxn, &to_delete_batches, self.queue.batches.started_at)?;
        remove_batch_datetimes(wtxn, &to_delete_batches, self.queue.batches.finished_at)?;

        // 9. Remove batches metadata from indexes, statuses, and kinds
        progress.update_progress(TaskDeletionProgress::DeletingBatchesMetadata);

        for (index, batches) in to_remove_from_indexes {
            self.queue.batches.update_index(wtxn, &index, |b| *b -= &batches)?;
        }

        for (status, batches) in to_remove_from_statuses {
            self.queue.batches.update_status(wtxn, status, |b| *b -= &batches)?;
        }

        for (kind, batches) in to_remove_from_kinds {
            self.queue.batches.update_kind(wtxn, kind, |b| *b -= &batches)?;
        }

        // 10. Remove tasks from indexes, statuses, and kinds
        progress.update_progress(TaskDeletionProgress::DeletingTasksMetadata);
        let (atomic_progress, task_progress) = AtomicTaskStep::new(
            (affected_indexes.len() + affected_statuses.len() + affected_kinds.len()) as u32,
        );
        progress.update_progress(task_progress);

        for index in affected_indexes {
            self.queue.tasks.update_index(wtxn, &index, |tasks| *tasks -= &to_delete_tasks)?;
            atomic_progress.fetch_add(1, Ordering::Relaxed);
        }

        for status in affected_statuses {
            self.queue.tasks.update_status(wtxn, status, |tasks| *tasks -= &to_delete_tasks)?;
            atomic_progress.fetch_add(1, Ordering::Relaxed);
        }

        for kind in affected_kinds {
            self.queue.tasks.update_kind(wtxn, kind, |tasks| *tasks -= &to_delete_tasks)?;
            atomic_progress.fetch_add(1, Ordering::Relaxed);
        }

        // 11. Delete tasks
        progress.update_progress(TaskDeletionProgress::DeletingTasks);
        let (atomic_progress, task_progress) =
            AtomicTaskStep::new((to_delete_tasks.len() + affected_canceled_by.len()) as u32);
        progress.update_progress(task_progress);
        for range in consecutive_ranges(&to_delete_tasks) {
            self.queue.tasks.all_tasks.delete_range(wtxn, &range)?;
            atomic_progress.fetch_add(range.size_hint().0 as u32, Ordering::Relaxed);
        }

        for canceled_by in affected_canceled_by {
            // We retrieve the canceled_by tasks from the wtxn, we don't drop any task.
            if let Some(mut tasks) = self.queue.tasks.canceled_by.get(wtxn, &canceled_by)? {
                tasks -= &to_delete_tasks;
                if tasks.is_empty() {
                    self.queue.tasks.canceled_by.delete(wtxn, &canceled_by)?;
                } else {
                    self.queue.tasks.canceled_by.put(wtxn, &canceled_by, &tasks)?;
                }
            }
            atomic_progress.fetch_add(1, Ordering::Relaxed);
        }

        // 12. Delete batches
        progress.update_progress(TaskDeletionProgress::DeletingBatches);
        let (atomic_progress, task_progress) = AtomicTaskStep::new(to_delete_batches.len() as u32);
        progress.update_progress(task_progress);
        for range in consecutive_ranges(to_delete_batches) {
            self.queue.batches.all_batches.delete_range(wtxn, &range)?;
            self.queue.batch_to_tasks_mapping.delete_range(wtxn, &range)?;
            atomic_progress.fetch_add(range.size_hint().0 as u32, Ordering::Relaxed);
        }

        owned_wtxn.commit()?;

        Ok(to_delete_tasks)
    }

    /// Cancel each given task from all the databases (if it is cancelable).
    ///
    /// Returns the list of tasks that matched the filter and must be written in the database.
    fn cancel_matched_tasks(
        &self,
        rtxn: &RoTxn,
        cancel_task_id: TaskId,
        current_batch: &mut ProcessingBatch,
        matched_tasks: &RoaringBitmap,
        progress: &Progress,
    ) -> Result<Vec<Task>> {
        progress.update_progress(TaskCancelationProgress::RetrievingTasks);
        let mut tasks_to_cancel = RoaringBitmap::new();

        let enqueued_tasks = &self.queue.tasks.get_status(rtxn, Status::Enqueued)?;

        // 0. Check if any upgrade or compaction tasks were matched.
        //    If so, we cancel all the failed or enqueued upgrade tasks.
        let upgrade_tasks = &self.queue.tasks.get_kind(rtxn, Kind::UpgradeDatabase)?;
        let compaction_tasks = &self.queue.tasks.get_kind(rtxn, Kind::IndexCompaction)?;
        let is_canceling_upgrade = !matched_tasks.is_disjoint(upgrade_tasks);
        if is_canceling_upgrade {
            let failed_tasks = self.queue.tasks.get_status(rtxn, Status::Failed)?;
            tasks_to_cancel |= upgrade_tasks & (enqueued_tasks | failed_tasks);
        }
        // 1. Remove from this list the tasks that we are not allowed to cancel
        //    Notice that only the _enqueued_ ones are cancelable and we should
        //    have already aborted the indexation of the _processing_ ones
        tasks_to_cancel |= enqueued_tasks & matched_tasks;

        // 2. If we're canceling an upgrade, attempt the rollback
        if let Some(latest_upgrade_task) = (&tasks_to_cancel & upgrade_tasks).max() {
            progress.update_progress(TaskCancelationProgress::CancelingUpgrade);

            let task = self.queue.tasks.get_task(rtxn, latest_upgrade_task)?.unwrap();
            let Some(Details::UpgradeDatabase { from, to }) = task.details else {
                unreachable!("wrong details for upgrade task {latest_upgrade_task}")
            };

            // check that we are rollbacking an upgrade to the current Meilisearch
            let bin_major: u32 = meilisearch_types::versioning::VERSION_MAJOR;
            let bin_minor: u32 = meilisearch_types::versioning::VERSION_MINOR;
            let bin_patch: u32 = meilisearch_types::versioning::VERSION_PATCH;

            if to == (bin_major, bin_minor, bin_patch) {
                tracing::warn!(
                    "Rollbacking from v{}.{}.{} to v{}.{}.{}",
                    to.0,
                    to.1,
                    to.2,
                    from.0,
                    from.1,
                    from.2
                );
                let ret = catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.process_rollback(from, progress)
                }));

                match ret {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return Err(Error::DatabaseUpgrade(Box::new(err))),
                    Err(e) => {
                        let msg = match e.downcast_ref::<&'static str>() {
                            Some(s) => *s,
                            None => match e.downcast_ref::<String>() {
                                Some(s) => &s[..],
                                None => "Box<dyn Any>",
                            },
                        };
                        return Err(Error::DatabaseUpgrade(Box::new(Error::ProcessBatchPanicked(
                            msg.to_string(),
                        ))));
                    }
                }
            } else {
                tracing::debug!(
                    "Not rollbacking an upgrade targetting the earlier version v{}.{}.{}",
                    bin_major,
                    bin_minor,
                    bin_patch
                )
            }
        }

        // 3. If we are cancelling a compaction task, remove the tempfiles after incomplete compactions
        for compaction_task in &tasks_to_cancel & compaction_tasks {
            progress.update_progress(TaskCancelationProgress::CleaningCompactionLeftover);
            let task = self.queue.tasks.get_task(rtxn, compaction_task)?.unwrap();
            let Some(Details::IndexCompaction {
                index_uid,
                pre_compaction_size: _,
                post_compaction_size: _,
            }) = task.details
            else {
                unreachable!("wrong details for compaction task {compaction_task}")
            };

            let index_uid = AnyIndex::new(&index_uid);

            let Some(index_path) = self.index_mapper.index_path(rtxn, index_uid)? else {
                continue;
            };

            if let Err(e) = remove_file(index_path.join(DATA_MDB_COPY_NAME)) {
                match e.kind() {
                    ErrorKind::NotFound => (),
                    _ => return Err(Error::IoError(e)),
                }
            }
        }

        // 4. We now have a list of tasks to cancel, cancel them
        let (task_progress, progress_obj) = AtomicTaskStep::new(tasks_to_cancel.len() as u32);
        progress.update_progress(progress_obj);

        let mut tasks = self.queue.tasks.get_existing_tasks(
            rtxn,
            tasks_to_cancel.iter().inspect(|_| {
                task_progress.fetch_add(1, Ordering::Relaxed);
            }),
        )?;

        progress.update_progress(TaskCancelationProgress::UpdatingTasks);
        let (task_progress, progress_obj) = AtomicTaskStep::new(tasks_to_cancel.len() as u32);
        progress.update_progress(progress_obj);
        for task in tasks.iter_mut() {
            task.status = Status::Canceled;
            task.canceled_by = Some(cancel_task_id);
            task.details = task.details.as_ref().map(|d| d.to_failed());
            current_batch.processing(Some(task));
            task_progress.fetch_add(1, Ordering::Relaxed);
        }

        Ok(tasks)
    }

    fn process_index_deletion<'a>(
        &self,
        index_uid: impl IndexUid<'a>,
        progress: &Progress,
        index_has_been_created: bool,
    ) -> Result<u64> {
        progress.update_progress(DeleteIndexProgress::DeletingTheIndex);
        let wtxn = self.env.write_txn()?;

        // it's possible that the index doesn't exist
        let number_of_documents = || -> Result<u64> {
            let index = self.index_mapper.index(&wtxn, index_uid)?;
            let index_rtxn = index.read_txn()?;
            index
                .number_of_documents(&index_rtxn)
                .map_err(|e| Error::from_milli(e, Some(index_uid.uid().to_string())))
        }()
        .unwrap_or_default();

        // The write transaction is directly owned and committed inside.
        match self.index_mapper.delete_index(wtxn, index_uid) {
            Ok(()) => (),
            Err(Error::IndexNotFound(_)) if index_has_been_created => (),
            Err(e) => return Err(e),
        }
        Ok(number_of_documents)
    }
}

trait IndexUpdater<'a> {
    type IndexUid: IndexUid<'a>;
    fn index_uid(&self) -> Self::IndexUid;

    fn create_index(
        &self,
        index_scheduler_wtxn: RwTxn,
    ) -> Result<(milli::Index, Option<ChannelCongestion>)>;

    fn create_metadata(&self, index: &milli::Index) -> Result<()>;

    fn update_index<'b, 'c, 'd>(
        self,
        index_wtxn: &'b mut RwTxn<'c>,
        index: &'d milli::Index,
    ) -> Result<(Vec<Task>, Option<ChannelCongestion>)>
    where
        'a: 'c,
        'd: 'c;
}

struct UserIndexUpdater<'a> {
    index_scheduler: &'a IndexScheduler,
    index_uid: UserIndex<'a>,
    network: &'a Network,
    progress: &'a Progress,
    embedder_stats: &'a Arc<EmbedderStats>,
    operation: IndexOperation,
    task_ids: RoaringBitmap,
}

struct DsrIndexUpdater<'a> {
    index_scheduler: &'a IndexScheduler,
    progress: &'a Progress,
    must_stop_processing: &'a milli::MustStopProcessing,
    embedder_stats: &'a Arc<EmbedderStats>,
    updates: &'a [DsrUpdate],
    tasks: Vec<Task>,
}

struct ProfileIndexUpdater<'a> {
    index_scheduler: &'a IndexScheduler,
    progress: &'a Progress,
    must_stop_processing: &'a milli::MustStopProcessing,
    embedder_stats: &'a Arc<EmbedderStats>,
    updates: &'a [uuid::Uuid],
    tasks: Vec<Task>,
}

struct VerbIndexUpdater<'a> {
    index_scheduler: &'a IndexScheduler,
    progress: &'a Progress,
    must_stop_processing: &'a milli::MustStopProcessing,
    embedder_stats: &'a Arc<EmbedderStats>,
    tasks: Vec<Task>,
}

impl<'a> IndexUpdater<'a> for UserIndexUpdater<'a> {
    type IndexUid = UserIndex<'a>;

    fn index_uid(&self) -> Self::IndexUid {
        self.index_uid
    }

    fn create_index(
        &self,
        index_scheduler_wtxn: RwTxn,
    ) -> Result<(milli::Index, Option<ChannelCongestion>)> {
        let index = self.index_scheduler.index_mapper.create_index(
            index_scheduler_wtxn,
            self.index_uid,
            None,
            self.network.shards(),
        )?;

        Ok((index, None))
    }

    fn create_metadata(&self, _index: &milli::Index) -> Result<()> {
        Ok(())
    }

    fn update_index<'b, 'c, 'd>(
        self,
        index_wtxn: &'b mut RwTxn<'c>,
        index: &'d milli::Index,
    ) -> Result<(Vec<Task>, Option<ChannelCongestion>)>
    where
        'a: 'c,
        'd: 'c,
    {
        self.index_scheduler
            .scheduler
            .waker
            .send(ModifiedTasks::Some { ids: self.task_ids })
            .unwrap();

        self.index_scheduler.apply_index_operation(
            index_wtxn,
            index,
            self.operation,
            self.progress,
            self.embedder_stats.clone(),
            self.network,
        )
    }
}

impl<'a> IndexUpdater<'a> for DsrIndexUpdater<'a> {
    type IndexUid = DsrIndex;

    fn index_uid(&self) -> Self::IndexUid {
        DsrIndex
    }

    fn create_index(
        &self,
        index_scheduler_wtxn: RwTxn,
    ) -> Result<(milli::Index, Option<ChannelCongestion>)> {
        let index = self.index_scheduler.index_mapper.create_index(
            index_scheduler_wtxn,
            self.index_uid(),
            None,
            None,
        )?;
        let mut index_wtxn = index.write_txn()?;

        let settings_congestion = self.index_scheduler.apply_dsr_settings(
            &mut index_wtxn,
            &index,
            self.progress,
            self.must_stop_processing,
            self.embedder_stats.clone(),
        )?;

        // commit the settings change before applying the document change
        // this is because the document indexer relies on read transactions that will not see
        // the settings changes.
        index_wtxn.commit()?;

        Ok((index, settings_congestion))
    }

    fn create_metadata(&self, index: &milli::Index) -> Result<()> {
        let mut index_wtxn = index.write_txn()?;

        let db_fields_ids_map = index.fields_ids_map(&index_wtxn)?;

        milli::dynamic_search_rules::create_metadata(
            (VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH),
            &index,
            &mut index_wtxn,
            &db_fields_ids_map,
            self.progress,
            self.index_scheduler.indexer_config(),
            self.must_stop_processing,
            self.index_scheduler.ip_policy(),
        )
        .map_err(|err| Error::from_milli(err, Some(self.index_uid().uid().to_string())))?;

        index_wtxn.commit()?;
        Ok(())
    }

    fn update_index<'b, 'c, 'd>(
        self,
        index_wtxn: &'b mut RwTxn<'c>,
        index: &'d milli::Index,
    ) -> Result<(Vec<Task>, Option<ChannelCongestion>)>
    where
        'a: 'c,
        'd: 'c,
    {
        self.index_scheduler.apply_dsr_update(
            index_wtxn,
            index,
            self.updates,
            self.embedder_stats.clone(),
            self.tasks,
            self.progress,
        )
    }
}

impl<'a> IndexUpdater<'a> for ProfileIndexUpdater<'a> {
    type IndexUid = ProfileIndex;

    fn index_uid(&self) -> Self::IndexUid {
        ProfileIndex
    }

    fn create_index(
        &self,
        index_scheduler_wtxn: RwTxn,
    ) -> Result<(milli::Index, Option<ChannelCongestion>)> {
        create_profile_index(
            self.index_scheduler,
            index_scheduler_wtxn,
            self.progress,
            self.must_stop_processing,
            self.embedder_stats,
        )
    }

    fn create_metadata(&self, index: &milli::Index) -> Result<()> {
        create_profile_metadata(
            index,
            self.index_scheduler,
            self.must_stop_processing,
            self.progress,
        )
    }

    fn update_index<'b, 'c, 'd>(
        self,
        index_wtxn: &'b mut RwTxn<'c>,
        index: &'d milli::Index,
    ) -> Result<(Vec<Task>, Option<ChannelCongestion>)>
    where
        'a: 'c,
        'd: 'c,
    {
        self.index_scheduler.apply_profile_update(
            index_wtxn,
            index,
            self.updates,
            self.embedder_stats.clone(),
            self.tasks,
            self.progress,
        )
    }
}

impl<'a> IndexUpdater<'a> for VerbIndexUpdater<'a> {
    type IndexUid = ProfileIndex;

    fn index_uid(&self) -> Self::IndexUid {
        ProfileIndex
    }

    fn create_index(
        &self,
        index_scheduler_wtxn: RwTxn,
    ) -> Result<(milli::Index, Option<ChannelCongestion>)> {
        create_profile_index(
            self.index_scheduler,
            index_scheduler_wtxn,
            self.progress,
            self.must_stop_processing,
            self.embedder_stats,
        )
    }

    fn create_metadata(&self, index: &milli::Index) -> Result<()> {
        create_profile_metadata(
            index,
            self.index_scheduler,
            self.must_stop_processing,
            self.progress,
        )
    }

    fn update_index<'b, 'c, 'd>(
        self,
        index_wtxn: &'b mut RwTxn<'c>,
        index: &'d milli::Index,
    ) -> Result<(Vec<Task>, Option<ChannelCongestion>)>
    where
        'a: 'c,
        'd: 'c,
    {
        self.index_scheduler.apply_verb_update(
            index_wtxn,
            index,
            self.embedder_stats.clone(),
            self.tasks,
            self.progress,
        )
    }
}

fn create_profile_index(
    index_scheduler: &IndexScheduler,
    index_scheduler_wtxn: RwTxn,
    progress: &Progress,
    must_stop_processing: &MustStopProcessing,
    embedder_stats: &Arc<EmbedderStats>,
) -> Result<(milli::Index, Option<ChannelCongestion>)> {
    let index = index_scheduler.index_mapper.create_index(
        index_scheduler_wtxn,
        ProfileIndex,
        None,
        None,
    )?;
    let mut index_wtxn = index.write_txn()?;

    let settings_congestion = index_scheduler.apply_profile_settings(
        &mut index_wtxn,
        &index,
        progress,
        must_stop_processing,
        embedder_stats.clone(),
    )?;

    // commit the settings change before applying the document change
    // this is because the document indexer relies on read transactions that will not see
    // the settings changes.
    index_wtxn.commit()?;

    Ok((index, settings_congestion))
}

fn create_profile_metadata(
    index: &milli::Index,
    index_scheduler: &IndexScheduler,
    must_stop_processing: &MustStopProcessing,
    progress: &Progress,
) -> Result<()> {
    let mut index_wtxn = index.write_txn()?;

    let db_fields_ids_map = index.fields_ids_map(&index_wtxn)?;

    milli::personalization::create_metadata(
        (VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH),
        &index,
        &mut index_wtxn,
        &db_fields_ids_map,
        progress,
        index_scheduler.indexer_config(),
        must_stop_processing,
        index_scheduler.ip_policy(),
    )
    .map_err(|err| Error::from_milli(err, Some(ProfileIndex::profile_uid().to_string())))?;

    index_wtxn.commit()?;
    Ok(())
}
