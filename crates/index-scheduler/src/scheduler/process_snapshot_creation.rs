use std::ffi::OsStr;
use std::fs;
use std::sync::atomic::Ordering;

use meilisearch_types::heed::{CommitOrAbort, CompactionOption};
use meilisearch_types::index_uid::AnyIndex;
use meilisearch_types::milli::progress::{Progress, VariableNameStep};
use meilisearch_types::tasks::{Status, Task};
use meilisearch_types::{compression, VERSION_FILE_NAME};

use crate::error::{ErrorWithSchedulerHeedContext, HeedResultExt, IoResultExt};
use crate::heed::EnvOpenOptions;
use crate::processing::{AtomicUpdateFileStep, SnapshotCreationProgress};
use crate::queue::TaskQueue;
use crate::{clamp_to_page_size, Error, IndexScheduler, Result};

pub(crate) const UPDATE_FILES_DIR_NAME: &str = "update_files";

/// # Safety
///
/// See [`EnvOpenOptions::open`].
unsafe fn remove_tasks(
    tasks: &[Task],
    dst: &std::path::Path,
    index_base_map_size: usize,
) -> Result<()> {
    let env_options = EnvOpenOptions::new();
    let mut env_options = env_options.read_txn_without_tls();
    // heed rejects a map_size that isn't a multiple of the system page size —
    // on platforms with a larger page size (e.g. Windows, 4096B) an unclamped
    // value here makes snapshot creation fail.
    let env = env_options
        .max_dbs(TaskQueue::nb_db())
        .map_size(clamp_to_page_size(index_base_map_size))
        .open(dst)
        .scheduler_context()?;
    let wtxn = env.write_txn().scheduler_context()?;
    env.create_databases_and_commit(
        wtxn,
        |dbo, wtxn| -> Result<_, ErrorWithSchedulerHeedContext> {
            let task_queue = TaskQueue::new(dbo, wtxn).scheduler_context()?;

            // Destructuring to ensure the code below gets updated if a database gets added in the future.
            let TaskQueue {
                all_tasks,
                status,
                kind,
                index_tasks: _, // snapshot creation tasks are not index tasks
                canceled_by,
                enqueued_at,
                started_at,
                finished_at,
            } = task_queue;

            for task in tasks {
                all_tasks.delete(wtxn, &task.uid).scheduler_context()?;

                let mut tasks =
                    status.get(wtxn, &task.status).scheduler_context()?.unwrap_or_default();
                tasks.remove(task.uid);
                status.put(wtxn, &task.status, &tasks).scheduler_context()?;

                let mut tasks =
                    kind.get(wtxn, &task.kind.as_kind()).scheduler_context()?.unwrap_or_default();
                tasks.remove(task.uid);
                kind.put(wtxn, &task.kind.as_kind(), &tasks).scheduler_context()?;

                canceled_by.delete(wtxn, &task.uid).scheduler_context()?;

                let timestamp = task.enqueued_at.unix_timestamp_nanos();
                let mut tasks =
                    enqueued_at.get(wtxn, &timestamp).scheduler_context()?.unwrap_or_default();
                tasks.remove(task.uid);
                enqueued_at.put(wtxn, &timestamp, &tasks).scheduler_context()?;

                if let Some(task_started_at) = task.started_at {
                    let timestamp = task_started_at.unix_timestamp_nanos();
                    let mut tasks =
                        started_at.get(wtxn, &timestamp).scheduler_context()?.unwrap_or_default();
                    tasks.remove(task.uid);
                    started_at.put(wtxn, &timestamp, &tasks).scheduler_context()?;
                }

                if let Some(task_finished_at) = task.finished_at {
                    let timestamp = task_finished_at.unix_timestamp_nanos();
                    let mut tasks =
                        finished_at.get(wtxn, &timestamp).scheduler_context()?.unwrap_or_default();
                    tasks.remove(task.uid);
                    finished_at.put(wtxn, &timestamp, &tasks).scheduler_context()?;
                }
            }

            Ok(CommitOrAbort::<_, ()>::Commit(()))
        },
    )?
    .unwrap_commit();

    Ok(())
}

impl IndexScheduler {
    pub(super) fn process_snapshot(
        &self,
        progress: Progress,
        tasks: Vec<Task>,
    ) -> Result<Vec<Task>> {
        progress.update_progress(SnapshotCreationProgress::StartTheSnapshotCreation);

        match self.scheduler.s3_snapshot_options.clone() {
            Some(options) => {
                #[cfg(not(unix))]
                {
                    let _ = options;
                    panic!("Non-unix platform does not support S3 snapshotting");
                }
                #[cfg(unix)]
                self.runtime
                    .as_ref()
                    .expect("Runtime not initialized")
                    .block_on(self.process_snapshot_to_s3(progress, options, tasks))
            }
            None => self.process_snapshots_to_disk(progress, tasks),
        }
    }

    fn process_snapshots_to_disk(
        &self,
        progress: Progress,
        mut tasks: Vec<Task>,
    ) -> Result<Vec<Task>, Error> {
        fs::create_dir_all(&self.scheduler.snapshots_path)
            .path_context(&self.scheduler.snapshots_path, "creating snapshot directory")?;
        let temp_snapshot_dir =
            tempfile::tempdir().other_context("creating a temporary snapshot directory")?;

        // 1. Snapshot the version file.
        let dst = temp_snapshot_dir.path().join(VERSION_FILE_NAME);
        fs::copy(&self.scheduler.version_file_path, &dst)
            .path_context(&dst, "copying version file to snapshot")?;

        // 2. Snapshot the index-scheduler LMDB env
        //
        // When we call copy_to_path, LMDB opens a read transaction by itself,
        // we can't provide our own. It is an issue as we would like to know
        // the update files to copy but new ones can be enqueued between the copy
        // of the env and the new transaction we open to retrieve the enqueued tasks.
        // So we prefer opening a new transaction after copying the env and copy more
        // update files than not enough.
        //
        // Note that there cannot be any update files deleted between those
        // two read operations as the task processing is synchronous.

        // 2.1 First copy the LMDB env of the index-scheduler
        progress.update_progress(SnapshotCreationProgress::SnapshotTheIndexScheduler);
        let dst = temp_snapshot_dir.path().join("tasks");
        fs::create_dir_all(&dst)
            .path_context(&dst, "creating `tasks` subdirectory in snapshots temporary directory")?;
        self.env
            .copy_to_path(dst.join("data.mdb"), CompactionOption::Enabled)
            .scheduler_context()?;

        // 2.2 Remove the current snapshot tasks
        //
        // This is done to ensure that the tasks are not processed again when the snapshot is imported
        //
        // # Safety
        //
        // This is safe because we open the env file we just created in a temporary directory.
        // We are sure it's not being used by any other process nor thread.
        unsafe {
            remove_tasks(&tasks, &dst, self.index_mapper.index_base_map_size())?;
        }

        // 2.3 Create a read transaction on the index-scheduler
        let rtxn = self.read_txn()?;

        // 2.4 Create the update files directory
        let update_files_dir = temp_snapshot_dir.path().join(UPDATE_FILES_DIR_NAME);
        fs::create_dir_all(&update_files_dir).path_context(
            &update_files_dir,
            "creating the update file directory in snapshots temporary directory",
        )?;

        // 2.5 Only copy the update files of the enqueued tasks
        progress.update_progress(SnapshotCreationProgress::SnapshotTheUpdateFiles);
        let enqueued = self.queue.tasks.get_status(&rtxn, Status::Enqueued)?;
        let (atomic, update_file_progress) = AtomicUpdateFileStep::new(enqueued.len() as u32);
        progress.update_progress(update_file_progress);
        for task_id in enqueued {
            let task = self.queue.tasks.get_task(&rtxn, task_id)?.ok_or_else(|| {
                Error::CorruptedTaskQueue {
                    file: file!(),
                    message: format!(
                        "Task content not found for uid `{task_id}` when copying the update files for snapshot creation"
                    ),
                }
            })?;
            if let Some(content_uuid) = task.content_uuid() {
                let src = self.queue.file_store.update_path(content_uuid);
                let dst = update_files_dir.join(content_uuid.to_string());
                fs::copy(&src, &dst).move_path_context(
                    &src,
                    &dst,
                    "copying task update file during snapshot creation",
                )?;
            }
            atomic.fetch_add(1, Ordering::Relaxed);
        }

        // 3. Snapshot every indexes
        progress.update_progress(SnapshotCreationProgress::SnapshotTheIndexes);
        let nb_indexes = self.index_mapper.index_count::<AnyIndex>(&rtxn)? as u32;

        for (i, result) in self.index_mapper.index_names::<AnyIndex>(&rtxn)?.enumerate() {
            let name = result?;
            progress.update_progress(VariableNameStep::<SnapshotCreationProgress>::new(
                name.uid(),
                i as u32,
                nb_indexes,
            ));
            let index = self.index_mapper.index(&rtxn, name)?;

            let uuid = self.index_mapper.index_uuid(&rtxn, name)?.ok_or_else(|| {
                Error::from_milli(
                    meilisearch_types::milli::InternalError::DatabaseMissingEntry {
                        db_name: "index_mapping",
                        key: None,
                    }
                    .into(),
                    Some(name.uid().to_string()),
                )
            })?;

            let dst = temp_snapshot_dir.path().join("indexes").join(uuid.to_string());
            fs::create_dir_all(&dst)
                .path_context(&dst, "creating index directory during snapshot creation")?;
            index
                .copy_to_path(dst.join("data.mdb"), CompactionOption::Enabled)
                .map_err(|e| Error::from_milli(e, Some(name.uid().to_string())))?;
        }

        drop(rtxn);

        // 4. Snapshot the auth LMDB env
        progress.update_progress(SnapshotCreationProgress::SnapshotTheApiKeys);
        let dst = temp_snapshot_dir.path().join("auth");
        fs::create_dir_all(&dst)
            .path_context(&dst, "creating auth directory during snapshot creation")?;
        self.scheduler
            .auth_env
            .copy_to_path(dst.join("data.mdb"), CompactionOption::Enabled)
            .auth_context()?;

        // 5. Copy and tarball the flat snapshot
        progress.update_progress(SnapshotCreationProgress::CreateTheTarball);
        // 5.1 Find the original name of the database
        // TODO find a better way to get this path
        let mut base_path = self.env.path().to_owned();
        base_path.pop();
        let db_name = base_path.file_name().and_then(OsStr::to_str).unwrap_or("data.ms");

        // 5.2 Tarball the content of the snapshot in a tempfile with a .snapshot extension
        let snapshot_path = self.scheduler.snapshots_path.join(format!("{}.snapshot", db_name));
        let temp_snapshot_file = tempfile::NamedTempFile::new_in(&self.scheduler.snapshots_path)
            .path_context(
                &self.scheduler.snapshots_path,
                "creating a temporary file in the snapshot directory",
            )?;
        compression::to_tar_gz(temp_snapshot_dir.path(), temp_snapshot_file.path())?;
        let file = temp_snapshot_file.persist(&snapshot_path)?;

        // 5.3 Change the permission to make the snapshot readonly
        let mut permissions = file
            .metadata()
            .path_context(&snapshot_path, "getting the permissions of the snapshot")?
            .permissions();
        permissions.set_readonly(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            #[allow(clippy::non_octal_unix_permissions)]
            //                     rwxrwxrwx
            permissions.set_mode(0b100100100);
        }

        file.set_permissions(permissions)
            .path_context(&snapshot_path, "setting the snapshot as read-only")?;

        for task in &mut tasks {
            task.status = Status::Succeeded;
        }

        Ok(tasks)
    }
}
