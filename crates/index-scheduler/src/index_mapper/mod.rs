use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use std::{fs, thread};

use meilisearch_types::features::RuntimeTogglableFeatures;
use meilisearch_types::heed::types::{SerdeJson, Str};
use meilisearch_types::heed::{Database, DatabaseOpener, RoTxn, RwTxn, WithoutTls};
use meilisearch_types::index_uid::{AnyIndex, DsrIndex, UserIndex, RESERVED_UID_PREFIX};
use meilisearch_types::milli::database_stats::DatabaseStats;
use meilisearch_types::milli::index::RollbackOutcome;
use meilisearch_types::milli::sharding::Shards;
use meilisearch_types::milli::update::{IndexerConfig, StaticIndexerConfig};
use meilisearch_types::milli::{self, CreateOrOpen, FieldDistribution, Index};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tracing::error;
use uuid::Uuid;

use self::index_map::IndexMap;
use self::IndexStatus::{Available, BeingDeleted, Closing, Missing};
use crate::error::{HeedErrorExt as _, HeedResultExt, IoResultExt, MilliResultExt};
use crate::uuid_codec::UuidCodec;
use crate::{Error, IndexBudget, IndexSchedulerOptions, Result};

mod index_map;

/// The number of database used by index mapper
const NUMBER_OF_DATABASES: u32 = 2;
/// Database const names for the `IndexMapper`.
mod db_name {
    pub const INDEX_MAPPING: &str = "index-mapping";
    pub const INDEX_STATS: &str = "index-stats";
}

/// Structure managing meilisearch's indexes.
///
/// It is responsible for:
/// 1. Creating new indexes
/// 2. Opening indexes and storing references to these opened indexes
/// 3. Accessing indexes through their uuid
/// 4. Mapping a user-defined name to each index uuid.
///
/// # Implementation notes
///
/// An index exists as 3 bits of data:
/// 1. The index data on disk, that can exist in 3 states: Missing, Present, or BeingDeleted.
/// 2. The persistent database containing the association between the index' name and its UUID,
///    that can exist in 2 states: Missing or Present.
/// 3. The state of the index in the in-memory `IndexMap`, that can exist in multiple states:
///   - Missing
///   - Available
///   - Closing (because an index needs resizing or was evicted from the cache)
///   - BeingDeleted
///
/// All of this data should be kept consistent between index operations, which is achieved by the `IndexMapper`
/// with the use of the following primitives:
/// - A RwLock on the `IndexMap`.
/// - Transactions on the association database.
/// - ClosingEvent signals emitted when closing an environment.
#[derive(Clone)]
pub struct IndexMapper<'e> {
    /// Keep track of the opened indexes. Used mainly by the index resolver.
    index_map: Arc<RwLock<IndexMap>>,

    /// Map an index name with an index uuid currently available on disk.
    index_mapping: Database<'e, Str, UuidCodec>,
    /// Map an index UUID with the cached stats associated to the index.
    ///
    /// Using an UUID forces to use the index_mapping table to recover the index behind a name, ensuring
    /// consistency wrt index swapping.
    index_stats: Database<'e, UuidCodec, SerdeJson<IndexStats>>,

    /// Path to the folder where the LMDB environments of each index are.
    base_path: PathBuf,
    /// The map size an index is opened with on the first time.
    index_base_map_size: usize,
    /// The quantity by which the map size of an index is incremented upon reopening, in bytes.
    index_growth_amount: usize,
    /// Whether we open a meilisearch index with the MDB_WRITEMAP option or not.
    enable_mdb_writemap: bool,
    indexer_config: Arc<StaticIndexerConfig>,

    /// A few types of long running batches of tasks that act on a single index set this field
    /// so that a handle to the index is available from other threads (search) in an optimized manner.
    currently_updating_index: Arc<RwLock<Option<(String, Index)>>>,
}

/// Whether the index is available for use or is forbidden to be inserted back in the index map
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
pub enum IndexStatus {
    /// Not currently in the index map.
    Missing,
    /// Do not insert it back in the index map as it is currently being deleted.
    BeingDeleted,
    /// Temporarily do not insert the index in the index map as it is currently being resized/evicted from the map.
    Closing(index_map::ClosingIndex),
    /// You can use the index without worrying about anything.
    Available(Index),
}

/// The statistics that can be computed from an `Index` object.
#[derive(Serialize, Deserialize, Debug)]
pub struct IndexStats {
    /// Stats of the documents database.
    #[serde(default)]
    pub documents_database_stats: DatabaseStats,

    #[serde(default, skip_serializing)]
    pub number_of_documents: Option<u64>,

    /// Size taken up by the index' DB, in bytes.
    ///
    /// This includes the size taken by both the used and free pages of the DB, and as the free pages
    /// are not returned to the disk after a deletion, this number is typically larger than
    /// `used_database_size` that only includes the size of the used pages.
    pub database_size: u64,

    /// Size of all the internal databases for the index, ordered by decreasing size.
    ///
    /// Database names can change from version to version.
    #[serde(default)] // backward compatibility
    pub internal_database_sizes: Vec<(String, u64)>,

    /// Number of embeddings in the index.
    /// Option: retrocompatible with the stats of the pre-v1.13.0 versions of meilisearch
    pub number_of_embeddings: Option<u64>,
    /// Number of embedded documents in the index.
    /// Option: retrocompatible with the stats of the pre-v1.13.0 versions of meilisearch
    pub number_of_embedded_documents: Option<u64>,
    /// Size taken by the used pages of the index' DB, in bytes.
    ///
    /// As the DB backend does not return to the disk the pages that are not currently used by the DB,
    /// this value is typically smaller than `database_size`.
    pub used_database_size: u64,
    /// The primary key of the index
    pub primary_key: Option<String>,
    /// Association of every field name with the number of times it occurs in the documents.
    pub field_distribution: FieldDistribution,
    /// Creation date of the index.
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    /// Date of the last update of the index.
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

impl IndexStats {
    /// Compute the stats of an index
    ///
    /// # Parameters
    ///
    /// - rtxn: a RO transaction for the index, obtained from `Index::read_txn()`.
    pub fn new(index: &Index, rtxn: &RoTxn) -> milli::Result<Self> {
        let vector_store_stats = index.vector_store_stats(rtxn)?;
        let mut db_size = index.database_sizes(rtxn)?;
        db_size.sort_by(|_, left, _, right| left.cmp(right).reverse());
        let internal_database_sizes = db_size
            .into_iter()
            .take_while(|(_, size)| *size != 0)
            .map(|(dbname, size)| {
                use convert_case::{Case, Casing as _};

                (dbname.to_case(Case::Camel), size as u64)
            })
            .collect();
        Ok(IndexStats {
            number_of_embeddings: Some(vector_store_stats.number_of_embeddings),
            number_of_embedded_documents: Some(vector_store_stats.documents.len()),
            documents_database_stats: index.documents_stats(rtxn)?.unwrap_or_default(),
            number_of_documents: None,
            internal_database_sizes,
            database_size: index.on_disk_size()?,
            used_database_size: index.used_size(rtxn)?,
            primary_key: index.primary_key(rtxn)?.map(|s| s.to_string()),
            field_distribution: index.field_distribution(rtxn)?,
            created_at: index.created_at(rtxn)?,
            updated_at: index.updated_at(rtxn)?,
        })
    }
}

impl<'e> IndexMapper<'e> {
    pub(crate) const fn nb_db() -> u32 {
        NUMBER_OF_DATABASES
    }

    pub fn used_size(&self, rtxn: &RoTxn) -> Result<u64> {
        let Self {
            index_map: _,
            index_mapping,
            index_stats,
            base_path: _,
            index_base_map_size: _,
            index_growth_amount: _,
            enable_mdb_writemap: _,
            indexer_config: _,
            currently_updating_index: _,
        } = self;

        let total_size: usize = [
            index_mapping.stat(rtxn).scheduler_context()?,
            index_stats.stat(rtxn).scheduler_context()?,
        ]
        .iter()
        .map(milli::heed::DatabaseStat::non_free_page_size)
        .sum();

        Ok(total_size as u64)
    }

    pub fn new(
        dbo: &DatabaseOpener<'e, WithoutTls>,
        wtxn: &mut RwTxn<'e>,
        options: &IndexSchedulerOptions,
        budget: IndexBudget,
    ) -> Result<Self> {
        Ok(Self {
            index_map: Arc::new(RwLock::new(IndexMap::new(budget.index_count))),
            index_mapping: dbo
                .create_database(wtxn, Some(db_name::INDEX_MAPPING))
                .scheduler_context()?,
            index_stats: dbo
                .create_database(wtxn, Some(db_name::INDEX_STATS))
                .scheduler_context()?,
            base_path: options.indexes_path.clone(),
            index_base_map_size: budget.map_size,
            index_growth_amount: options.index_growth_amount,
            enable_mdb_writemap: options.enable_mdb_writemap,
            indexer_config: options.indexer_config.clone(),
            currently_updating_index: Default::default(),
        })
    }

    /// Get or create the index.
    pub fn create_index<'a>(
        &self,
        mut wtxn: RwTxn,
        name: impl IndexUid<'a>,
        date: Option<(OffsetDateTime, OffsetDateTime)>,
        shards: Option<Shards>,
    ) -> Result<Index> {
        match self.index(&wtxn, name) {
            Ok(index) => {
                wtxn.commit().scheduler_context()?;
                Ok(index)
            }
            Err(Error::IndexNotFound(_)) => {
                let uuid = Uuid::new_v4();
                self.index_mapping.put(&mut wtxn, name.uid(), &uuid).scheduler_context()?;

                let index_path = self.index_path_from_uuid(uuid);
                fs::create_dir_all(&index_path)
                    .path_context(&index_path, "creating index directory")?;

                // Error if the UUIDv4 somehow already exists in the map, since it should be fresh.
                // This is very unlikely to happen in practice.
                // TODO: it would be better to lazily create the index. But we need an Index::open function for milli.
                let index = self
                    .index_map
                    .write()
                    .unwrap()
                    .create(
                        &uuid,
                        &index_path,
                        date,
                        self.enable_mdb_writemap,
                        self.index_base_map_size,
                        CreateOrOpen::Create { shards },
                    )
                    .map_err(|e| Error::from_milli(e, Some(uuid.to_string())))?;
                let index_rtxn = index.read_txn().index_context(name)?;
                let stats = crate::index_mapper::IndexStats::new(&index, &index_rtxn)
                    .index_context(name)?;
                self.store_stats_of(&mut wtxn, name, &stats)?;
                drop(index_rtxn);

                wtxn.commit().scheduler_context()?;

                Ok(index)
            }
            error => error,
        }
    }

    /// Removes the index from the mapping table and the in-memory index map
    /// but keeps the associated tasks.
    pub fn delete_index<'a>(&self, mut wtxn: RwTxn, name: impl IndexUid<'a>) -> Result<()> {
        let name = name.uid();
        let uuid = self
            .index_mapping
            .get(&wtxn, name)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;

        // Not an error if the index had no stats in cache.
        self.index_stats.delete(&mut wtxn, &uuid).scheduler_context()?;

        // Once we retrieved the UUID of the index we remove it from the mapping table.
        assert!(self.index_mapping.delete(&mut wtxn, name).scheduler_context()?);

        wtxn.commit().scheduler_context()?;

        let mut tries = 0;
        // Attempts to remove the index from the in-memory index map in a loop.
        //
        // If the index is currently being closed, we will wait for it to be closed and retry getting it in a subsequent
        // loop iteration.
        //
        // We make 100 attempts before giving up.
        // This could happen in the following situations:
        //
        // 1. There is a bug preventing the index from being correctly closed, or us from detecting this.
        // 2. A user of the index is keeping it open for more than 600 seconds. This could happen e.g. during a pathological search.
        //    This can not be caused by indexation because deleting an index happens in the scheduler itself, so cannot be concurrent with indexation.
        //
        // In these situations, reporting the error through a panic is in order.
        let closing_event = loop {
            let mut lock = self.index_map.write().unwrap();
            match lock.start_deletion(&uuid) {
                Ok(env_closing) => break env_closing,
                Err(Some(reopen)) => {
                    // drop the lock here so that we don't synchronously wait for the index to close.
                    drop(lock);
                    tries += 1;
                    if tries >= 100 {
                        panic!("Too many attempts to close index {name} prior to deletion.")
                    }
                    let reopen = if let Some(reopen) = reopen.wait_timeout(Duration::from_secs(6)) {
                        reopen
                    } else {
                        continue;
                    };
                    reopen.close(&mut self.index_map.write().unwrap());
                    continue;
                }
                Err(None) => return Ok(()),
            }
        };

        let index_map = self.index_map.clone();
        let index_path = self.index_path_from_uuid(uuid);
        let index_name = name.to_string();
        thread::Builder::new()
            .name(String::from("index_deleter"))
            .spawn(move || {
                // We first wait to be sure that the previously opened index is effectively closed.
                // This can take a lot of time, this is why we do that in a separate thread.
                if let Some(closing_event) = closing_event {
                    closing_event.wait();
                }

                // Then we remove the content from disk.
                if let Err(e) = fs::remove_dir_all(&index_path) {
                    error!(
                        "An error happened when deleting the index {} ({}): {}",
                        index_name, uuid, e
                    );
                }

                // Finally we remove the entry from the index map.
                index_map.write().unwrap().end_deletion(&uuid);
            })
            .unwrap();

        Ok(())
    }

    pub fn exists<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<bool> {
        let name = name.uid();
        Ok(self.index_mapping.get(rtxn, name).scheduler_context()?.is_some())
    }

    /// Resizes the maximum size of the specified index to the double of its current maximum size.
    ///
    /// This operation involves closing the underlying environment and so can take a long time to complete.
    ///
    /// # Panics
    ///
    /// - If the Index corresponding to the passed name is concurrently being deleted/resized or cannot be found in the
    ///   in memory hash map.
    pub fn resize_index<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<()> {
        let name = name.uid();
        let uuid = self
            .index_mapping
            .get(rtxn, name)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;

        // We remove the index from the in-memory index map.
        self.index_map.write().unwrap().close_for_resize(
            &uuid,
            self.enable_mdb_writemap,
            self.index_growth_amount,
        );

        Ok(())
    }

    /// Closes the specified index.
    ///
    /// This operation involves closing the underlying environment and so can take a long time to complete.
    ///
    /// # Panics
    ///
    /// - If the Index corresponding to the passed name is concurrently being deleted/resized or cannot be found in the
    ///   in memory hash map.
    pub fn close_index<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<()> {
        let name = name.uid();
        let uuid = self
            .index_mapping
            .get(rtxn, name)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;

        // We remove the index from the in-memory index map.
        self.index_map.write().unwrap().close_for_resize(&uuid, self.enable_mdb_writemap, 0);

        Ok(())
    }

    /// The number of indexes in the database
    pub fn index_count<'a, I: IndexUid<'a>>(&self, rtxn: &'a RoTxn) -> Result<u64> {
        I::count(self.index_mapping, rtxn)
    }

    /// Return an index, may open it if it wasn't already opened.
    pub fn index<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<Index> {
        let name = name.uid();
        if let Some((current_name, current_index)) =
            self.currently_updating_index.read().unwrap().as_ref()
        {
            if current_name == name {
                return Ok(current_index.clone());
            }
        }

        let uuid = self
            .index_mapping
            .get(rtxn, name)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;

        let mut tries = 0;
        // attempts to open the index in a loop.
        //
        // If the index is currently being closed, we will wait for it to be closed and retry getting it in a subsequent
        // loop iteration.
        //
        // We make 100 attempts before giving up.
        // This could happen in the following situations:
        //
        // 1. There is a bug preventing the index from being correctly closed, or us from detecting it was.
        // 2. A user of the index is keeping it open for more than 600 seconds. This could happen e.g. during a long indexation,
        //    a pathological search, and so on.
        //
        // In these situations, reporting the error through a panic is in order.
        let index = loop {
            tries += 1;
            if tries > 100 {
                panic!("Too many spurious wake ups while trying to open the index {name}");
            }

            // we get the index here to drop the lock before entering the match
            let index = self.index_map.read().unwrap().get(&uuid);

            match index {
                Available(index) => break index,
                Closing(reopen) => {
                    // Avoiding deadlocks: no lock taken while doing this operation.
                    let reopen = if let Some(reopen) = reopen.wait_timeout(Duration::from_secs(6)) {
                        reopen
                    } else {
                        continue;
                    };
                    let index_path = self.index_path_from_uuid(uuid);
                    // take the lock to reopen the environment.
                    reopen
                        .reopen(&mut self.index_map.write().unwrap(), &index_path)
                        .map_err(|e| Error::from_milli(e, Some(uuid.to_string())))?;
                    continue;
                }
                BeingDeleted => return Err(Error::IndexNotFound(name.to_string())),
                // since we're lazy, it's possible that the index has not been opened yet.
                Missing => {
                    let mut index_map = self.index_map.write().unwrap();
                    // between the read lock and the write lock it's not impossible
                    // that someone already opened the index (eg if two searches happen
                    // at the same time), thus before opening it we check a second time
                    // if it's not already there.
                    match index_map.get(&uuid) {
                        Missing => {
                            let index_path = self.index_path_from_uuid(uuid);

                            break index_map
                                .create(
                                    &uuid,
                                    &index_path,
                                    None,
                                    self.enable_mdb_writemap,
                                    self.index_base_map_size,
                                    CreateOrOpen::Open,
                                )
                                .map_err(|e| Error::from_milli(e, Some(uuid.to_string())))?;
                        }
                        Available(index) => break index,
                        Closing(_) => {
                            // the reopening will be handled in the next loop operation
                            continue;
                        }
                        BeingDeleted => return Err(Error::IndexNotFound(name.to_string())),
                    }
                }
            }
        };

        Ok(index)
    }

    /// Returns the path of the index.
    ///
    /// The folder located at this path is containing the data.mdb,
    /// the lock.mdb and an optional data.mdb.cpy file.
    fn index_path_from_uuid(&self, uuid: Uuid) -> PathBuf {
        self.base_path.join(uuid.to_string())
    }

    pub fn index_path<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<Option<PathBuf>> {
        Ok(self.index_uuid(rtxn, name)?.map(|index_uuid| self.index_path_from_uuid(index_uuid)))
    }

    pub fn index_uuid<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<Option<Uuid>> {
        let name = name.uid();
        Ok(self.index_mapping.get(rtxn, name).scheduler_context()?)
    }

    pub fn rollback_index<'a>(
        &self,
        rtxn: &RoTxn,
        name: impl IndexUid<'a>,
        to: (u32, u32, u32),
    ) -> Result<RollbackOutcome> {
        let name = name.uid();
        // remove any currently updating index to make sure that we aren't keeping a reference to the index somewhere
        drop(self.currently_updating_index.write().unwrap().take());

        let uuid = self
            .index_mapping
            .get(rtxn, name)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(name.to_string()))?;

        // take the lock to make sure noone is messing with the indexes while we rollback
        // this will block any search or other operation, but we are rollbacking so this is probably acceptable.
        let mut index_map = self.index_map.write().unwrap();

        'close_index: loop {
            match index_map.get(&uuid) {
                Available(_) => {
                    index_map.close_for_resize(&uuid, self.enable_mdb_writemap, 0);
                    // index should now be `Closing`; try again
                    continue;
                }
                // index already closed
                Missing => break 'close_index,
                // closing requested by this thread or another one; wait for closing to complete, then exit
                Closing(closing_index) => {
                    if closing_index.wait_timeout(Duration::from_secs(100)).is_none() {
                        // release the lock so it doesn't get poisoned
                        drop(index_map);
                        panic!("cannot close index")
                    }
                    break;
                }
                BeingDeleted => return Err(Error::IndexNotFound(name.to_string())),
            };
        }

        let index_path = self.index_path_from_uuid(uuid);
        Index::rollback(milli::heed::EnvOpenOptions::new().read_txn_without_tls(), index_path, to)
            .map_err(|err| crate::Error::from_milli(err, Some(name.to_string())))
    }

    /// Attempts `f` for each index that exists in the index mapper.
    ///
    /// It is preferable to use this function rather than a loop that opens all indexes, as a way to avoid having all indexes opened,
    /// which is unsupported in general.
    ///
    /// Since `f` is allowed to return a result, and `Index` is cloneable, it is still possible to wrongly build e.g. a vector of
    /// all the indexes, but this function makes it harder and so less likely to do accidentally.
    pub fn try_for_each_index<'a, U, V, I: IndexUid<'a>>(
        &self,
        rtxn: &'a RoTxn,
        mut f: impl FnMut(I, &Index) -> Result<U>,
    ) -> Result<V>
    where
        V: FromIterator<U>,
    {
        self.index_names::<I>(rtxn)?
            .map(|res| res.and_then(|uid| self.index(rtxn, uid).and_then(|index| f(uid, &index))))
            .collect()
    }

    /// Iterate over the names of all indexes that match the `IndexUid` impl, without opening the indexes.
    pub fn index_names<'a, I: IndexUid<'a>>(
        &self,
        rtxn: &'a RoTxn,
    ) -> Result<impl Iterator<Item = Result<I>> + 'a> {
        Ok(self.index_mapping.iter(rtxn).scheduler_context()?.filter_map(|res| {
            let uid = match res {
                Ok((name, _)) => name,
                Err(err) => return Some(Err(err.scheduler_context())),
            };
            I::try_from_uid(uid).ok().map(Ok)
        }))
    }

    /// Swap two index names.
    pub fn swap<'a, I: IndexUid<'a>>(&self, wtxn: &mut RwTxn, lhs: I, rhs: I) -> Result<()> {
        let lhs = lhs.uid();
        let rhs = rhs.uid();
        let lhs_uuid = self
            .index_mapping
            .get(wtxn, lhs)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(lhs.to_string()))?;
        let rhs_uuid = self
            .index_mapping
            .get(wtxn, rhs)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(rhs.to_string()))?;

        self.index_mapping.put(wtxn, lhs, &rhs_uuid).scheduler_context()?;
        self.index_mapping.put(wtxn, rhs, &lhs_uuid).scheduler_context()?;

        Ok(())
    }

    /// Rename an index.
    pub fn rename<'a, I: IndexUid<'a>>(&self, wtxn: &mut RwTxn, current: I, new: I) -> Result<()> {
        let current = current.uid();
        let new = new.uid();
        let uuid = self
            .index_mapping
            .get(wtxn, current)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(current.to_string()))?;
        if self.index_mapping.get(wtxn, new).scheduler_context()?.is_some() {
            return Err(Error::IndexAlreadyExists(new.to_string()));
        }
        self.index_mapping.delete(wtxn, current).scheduler_context()?;
        self.index_mapping.put(wtxn, new, &uuid).scheduler_context()?;
        Ok(())
    }

    /// The stats of an index.
    ///
    /// If available in the cache, they are directly returned.
    /// Otherwise, the `Index` is opened to compute the stats on the fly (the result is not cached).
    /// The stats for an index are cached after each `Index` update.
    pub fn stats_of<'a>(&self, rtxn: &RoTxn, index_uid: impl IndexUid<'a>) -> Result<IndexStats> {
        let index_uid_name = index_uid.uid();
        let uuid = self
            .index_mapping
            .get(rtxn, index_uid_name)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(index_uid_name.to_string()))?;

        match self.index_stats.get(rtxn, &uuid).scheduler_context()? {
            Some(stats) => Ok(stats),
            None => {
                let index = self.index(rtxn, index_uid)?;
                let index_rtxn = index.read_txn().scheduler_context()?;
                IndexStats::new(&index, &index_rtxn)
                    .map_err(|e| Error::from_milli(e, Some(uuid.to_string())))
            }
        }
    }

    /// Stores the new stats for an index.
    ///
    /// Expected usage is to compute the stats the index using `IndexStats::new`, the pass it to this function.
    pub fn store_stats_of<'a>(
        &self,
        wtxn: &mut RwTxn,
        index_uid: impl IndexUid<'a>,
        stats: &IndexStats,
    ) -> Result<()> {
        let index_uid = index_uid.uid();
        let uuid = self
            .index_mapping
            .get(wtxn, index_uid)
            .scheduler_context()?
            .ok_or_else(|| Error::IndexNotFound(index_uid.to_string()))?;

        self.index_stats.put(wtxn, &uuid, stats).scheduler_context()?;
        Ok(())
    }

    pub fn index_exists<'a>(&self, rtxn: &RoTxn, name: impl IndexUid<'a>) -> Result<bool> {
        Ok(self.index_mapping.get(rtxn, name.uid()).scheduler_context()?.is_some())
    }

    pub fn indexer_config(&self, runtime_features: RuntimeTogglableFeatures) -> IndexerConfig<'_> {
        IndexerConfig::new(&self.indexer_config, runtime_features)
    }

    pub fn index_base_map_size(&self) -> usize {
        self.index_base_map_size
    }

    pub fn set_currently_updating_index(&self, index: Option<(String, Index)>) {
        *self.currently_updating_index.write().unwrap() = index;
    }
}

impl meilisearch_types::heed::OnCommit for IndexMapper<'_> {
    type Committed = IndexMapper<'static>;

    fn on_commit(self, token: &milli::heed::CommitToken) -> Self::Committed {
        let Self {
            index_map,
            index_mapping,
            index_stats,
            base_path,
            index_base_map_size,
            index_growth_amount,
            enable_mdb_writemap,
            indexer_config,
            currently_updating_index,
        } = self;
        IndexMapper {
            index_map,
            index_mapping: index_mapping.on_commit(token),
            index_stats: index_stats.on_commit(token),
            base_path,
            index_base_map_size,
            index_growth_amount,
            enable_mdb_writemap,
            indexer_config,
            currently_updating_index,
        }
    }
}

pub trait IndexUid<'a>: Clone + Copy {
    fn count(db: Database<Str, UuidCodec>, rtxn: &RoTxn) -> Result<u64>;

    fn try_from_uid(uid: &'a str) -> Result<Self>
    where
        Self: Sized;
    fn uid(&self) -> &'a str;
}

impl<'a> IndexUid<'a> for AnyIndex<'a> {
    fn try_from_uid(uid: &'a str) -> Result<Self>
    where
        Self: Sized,
    {
        Ok(AnyIndex::new(uid))
    }

    fn uid(&self) -> &'a str {
        AnyIndex::uid(self)
    }

    fn count(db: Database<Str, UuidCodec>, rtxn: &RoTxn) -> Result<u64> {
        Ok(db.len(rtxn).scheduler_context()?)
    }
}

impl<'a> IndexUid<'a> for UserIndex<'a> {
    fn try_from_uid(uid: &'a str) -> Result<Self>
    where
        Self: Sized,
    {
        UserIndex::new(uid).ok_or_else(|| Error::InvalidIndexUid { index_uid: uid.to_string() })
    }

    fn uid(&self) -> &'a str {
        UserIndex::uid(self)
    }

    fn count(db: Database<Str, UuidCodec>, rtxn: &RoTxn) -> Result<u64> {
        let reserved_index_count = db
            .prefix_iter(rtxn, RESERVED_UID_PREFIX)
            .scheduler_context()?
            .try_fold(0, |count, res| {
            res.scheduler_context()?;
            Ok::<_, crate::Error>(count + 1)
        })?;

        Ok(AnyIndex::count(db, rtxn)?.saturating_sub(reserved_index_count))
    }
}

impl<'a> IndexUid<'a> for DsrIndex {
    fn try_from_uid(uid: &'a str) -> Result<Self>
    where
        Self: Sized,
    {
        if uid == Self::dsr_uid() {
            Ok(Self)
        } else {
            Err(Error::ExpectedDsrUid { index_uid: uid.to_string() })
        }
    }

    fn uid(&self) -> &'a str {
        Self::dsr_uid()
    }

    fn count(db: Database<Str, UuidCodec>, rtxn: &RoTxn) -> Result<u64> {
        Ok(if db.get(rtxn, Self::dsr_uid()).scheduler_context()?.is_some() { 1 } else { 0 })
    }
}
