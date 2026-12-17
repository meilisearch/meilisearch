use meilisearch_types::heed::types::Str;
use meilisearch_types::heed::{self, Database, DatabaseOpener, RoTxn, RwTxn, WithoutTls};
use meilisearch_types::milli::heed_codec::version::VersionCodec;
use meilisearch_types::versioning;

use crate::error::{ErrorWithSchedulerHeedContext, HeedResultExt};
use crate::upgrade::upgrade_index_scheduler;
use crate::{IndexSchedulerOptions, Result};

/// The number of database used by queue itself
const NUMBER_OF_DATABASES: u32 = 1;
/// Database const names for the `IndexScheduler`.
mod db_name {
    pub const VERSION: &str = "version";
}
mod entry_name {
    pub const MAIN: &str = "main";
}

#[derive(Clone)]
pub struct Versioning<'e> {
    pub version: Database<'e, Str, VersionCodec>,
}

impl<'e> Versioning<'e> {
    pub const fn nb_db() -> u32 {
        NUMBER_OF_DATABASES
    }

    pub fn used_size(&self, rtxn: &RoTxn) -> Result<u64> {
        Ok(self.version.stat(rtxn).scheduler_context()?.non_free_page_size() as u64)
    }

    pub fn get_version(&self, rtxn: &RoTxn) -> Result<Option<(u32, u32, u32)>> {
        self.version.get(rtxn, entry_name::MAIN).scheduler_context()
    }

    pub fn set_version(&self, wtxn: &mut RwTxn, version: (u32, u32, u32)) -> Result<()> {
        self.version.put(wtxn, entry_name::MAIN, &version).scheduler_context()
    }

    pub fn set_current_version(&self, wtxn: &mut RwTxn) -> Result<()> {
        let major = versioning::VERSION_MAJOR;
        let minor = versioning::VERSION_MINOR;
        let patch = versioning::VERSION_PATCH;
        self.set_version(wtxn, (major, minor, patch))
    }

    pub fn init_v1_12(
        index_scheduler_opt: &IndexSchedulerOptions,
        version: (u32, u32, u32),
    ) -> Result<()> {
        let env = unsafe {
            heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(Versioning::nb_db())
                .map_size(index_scheduler_opt.task_db_size)
                .open(&index_scheduler_opt.tasks_path)
        }
        .scheduler_context()?;
        let wtxn = env.write_txn().scheduler_context()?;
        env.create_databases_and_commit(
            wtxn,
            |dbo, wtxn| -> Result<_, ErrorWithSchedulerHeedContext> {
                let versioning = Versioning::raw_new(dbo, wtxn)?;
                versioning.set_version(wtxn, version)?;
                Ok(heed::CommitOrAbort::<_, ()>::Commit(()))
            },
        )?
        .unwrap_commit();
        // Should be instant since we're the only one using the env
        env.prepare_for_closing().wait();

        Ok(())
    }

    /// Return `Self` without checking anything about the version
    fn raw_new(dbo: &DatabaseOpener<'e, WithoutTls>, wtxn: &mut RwTxn<'e>) -> Result<Self> {
        let version = dbo.create_database(wtxn, Some(db_name::VERSION)).scheduler_context()?;
        Ok(Self { version })
    }

    pub(crate) fn new(
        dbo: &DatabaseOpener<'e, WithoutTls>,
        wtxn: &mut RwTxn<'e>,
        db_version: (u32, u32, u32),
    ) -> Result<Self> {
        let this = Self::raw_new(dbo, wtxn)?;
        let from = match this.get_version(wtxn)? {
            Some(version) => version,
            // fresh DB: use the db version
            None => {
                this.set_version(wtxn, db_version)?;
                db_version
            }
        };

        upgrade_index_scheduler(dbo, wtxn, &this, from)?;

        // Once we reach this point it means the upgrade process, if there was one is entirely finished
        // we can safely say we reached the latest version of the index scheduler
        this.set_current_version(wtxn)?;

        Ok(this)
    }
}

impl<'e> meilisearch_types::heed::OnCommit for Versioning<'e> {
    type Committed = Versioning<'static>;

    fn on_commit(self, token: &heed::CommitToken) -> Self::Committed {
        let Self { version } = self;
        Versioning { version: version.on_commit(token) }
    }
}
