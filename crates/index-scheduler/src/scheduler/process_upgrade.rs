use meilisearch_types::index_uid::{DsrIndex, UserIndex};
use meilisearch_types::milli::dynamic_search_rules::upgrade_dsrs;
use meilisearch_types::milli::progress::{Progress, VariableNameStep};
use meilisearch_types::milli::update::upgrade::must_upgrade_dsr_settings;
use meilisearch_types::milli::{self, MustStopProcessing};

use crate::error::{HeedResultExt, MilliResultExt as _};
use crate::index_mapper::IndexUid as _;
use crate::processing::UpgradeIndexesProgress;
use crate::{Error, IndexScheduler, Result};

impl IndexScheduler {
    pub(super) fn process_upgrade(
        &self,
        db_version: (u32, u32, u32),
        progress: Progress,
    ) -> Result<()> {
        #[cfg(test)]
        self.maybe_fail(crate::test_utils::FailureLocation::ProcessUpgrade)?;

        let indexes = self.user_index_names()?;
        let must_stop_processing = &self.scheduler.must_stop_processing;

        let shards = self.network().shards();

        progress.update_progress(UpgradeIndexesProgress::UpgradingUserIndexes);

        for (i, uid) in indexes.iter().enumerate() {
            if must_stop_processing.get() {
                return Err(Error::AbortedTask);
            }

            progress.update_progress(VariableNameStep::<UpgradeIndex>::new(
                format!("Upgrading index `{uid}`"),
                i as u32,
                indexes.len() as u32,
            ));
            let index = self.user_index_unsecured(uid)?;
            let name = UserIndex::try_from_uid(uid)?;
            let mut index_wtxn = index.write_txn().index_context(name)?;
            let regen_stats = milli::update::upgrade::upgrade(
                &mut index_wtxn,
                &index,
                db_version,
                milli::update::upgrade::UpgradeParams {
                    must_stop_processing,
                    progress: &progress,
                    shards: shards.as_ref(),
                },
            )
            .index_context(name)?;
            if regen_stats {
                let stats = crate::index_mapper::IndexStats::new(&index, &index_wtxn)
                    .map_err(|e| Error::from_milli(e, Some(uid.to_string())))?;
                index_wtxn.commit().index_context(name)?;

                // Release wtxn as soon as possible because it stops us from registering tasks
                let mut index_schd_wtxn = self.env.write_txn().scheduler_context()?;
                self.index_mapper.store_stats_of(&mut index_schd_wtxn, name, &stats)?;
                index_schd_wtxn.commit().scheduler_context()?;
            } else {
                index_wtxn.commit().index_context(name)?;
            }
        }

        self.process_dsr_upgrade(db_version, progress, must_stop_processing)?;

        Ok(())
    }

    fn process_dsr_upgrade(
        &self,
        db_version: (u32, u32, u32),
        progress: Progress,
        must_stop_processing: &MustStopProcessing,
    ) -> Result<()> {
        let rtxn = self.read_txn()?;
        let index = match self.index_mapper.index(&rtxn, DsrIndex) {
            Ok(dsr_index) => dsr_index,
            Err(Error::IndexNotFound(_)) => return Ok(()),
            Err(err) => return Err(err),
        };

        progress.update_progress(UpgradeIndexesProgress::UpgradingDsrIndex);

        // 1. upgrade index structure
        let mut index_wtxn = index.write_txn().index_context(DsrIndex)?;

        // get initial version **before** upgrade, which overwrites it
        let initial_version =
            index.get_version(&index_wtxn).index_context(DsrIndex)?.unwrap_or(db_version);

        let regen_stats = milli::update::upgrade::upgrade(
            &mut index_wtxn,
            &index,
            db_version,
            milli::update::upgrade::UpgradeParams {
                must_stop_processing,
                progress: &progress,
                shards: None,
            },
        )
        .index_context(DsrIndex)?;

        if regen_stats {
            let stats = crate::index_mapper::IndexStats::new(&index, &index_wtxn)
                .index_context(DsrIndex)?;
            index_wtxn.commit().index_context(DsrIndex)?;

            // Release wtxn as soon as possible because it stops us from registering tasks
            let mut index_schd_wtxn = self.env.write_txn().scheduler_context()?;
            self.index_mapper.store_stats_of(&mut index_schd_wtxn, DsrIndex, &stats)?;
            index_schd_wtxn.commit().scheduler_context()?;
        } else {
            index_wtxn.commit().index_context(DsrIndex)?;
        }

        // 2. upgrade DSR index settings
        if must_upgrade_dsr_settings(initial_version).index_context(DsrIndex)? {
            tracing::warn!(
                "Upgrading DSR settings: rollbacking the DSR index will not be possible."
            );

            let mut index_wtxn = index.write_txn().index_context(DsrIndex)?;

            self.apply_dsr_settings(
                &mut index_wtxn,
                &index,
                &progress,
                must_stop_processing,
                Default::default(),
            )?;

            index_wtxn.commit().index_context(DsrIndex)?;
        }

        upgrade_dsrs(
            &index,
            &progress,
            self.indexer_config(),
            must_stop_processing,
            self.ip_policy(),
        )
        .index_context(DsrIndex)?;

        Ok(())
    }

    pub fn process_rollback(&self, db_version: (u32, u32, u32), progress: &Progress) -> Result<()> {
        let mut wtxn = self.env.write_txn().scheduler_context()?;
        tracing::info!(?db_version, "roll back index scheduler version");
        self.version.set_version(&mut wtxn, db_version)?;
        let db_path = self.scheduler.version_file_path.parent().unwrap();
        wtxn.commit().scheduler_context()?;

        let indexes = self.user_index_names()?;

        tracing::info!("roll backing all indexes");
        for (i, uid) in indexes.iter().enumerate() {
            progress.update_progress(VariableNameStep::<UpgradeIndex>::new(
                format!("Rollbacking index `{uid}`"),
                i as u32,
                indexes.len() as u32,
            ));
            let index_schd_rtxn = self.read_txn()?;

            let name = UserIndex::try_from_uid(uid)?;

            let rollback_outcome =
                self.index_mapper.rollback_index(&index_schd_rtxn, name, db_version)?;
            if !rollback_outcome.succeeded() {
                return Err(crate::Error::RollbackFailed { index: uid.clone(), rollback_outcome });
            }
        }

        tracing::info!(?db_path, ?db_version, "roll back version file");
        meilisearch_types::versioning::create_version_file(
            db_path,
            db_version.0,
            db_version.1,
            db_version.2,
        )?;

        Ok(())
    }
}

enum UpgradeIndex {}
