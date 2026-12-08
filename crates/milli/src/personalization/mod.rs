#![warn(missing_docs)]

//! Types and functions related to personalization, the ability to adapt the search depending on the actor performing it.
//!
//! Tightly related to event ingestion, as event logs are used to build personalization profiles.

use heed::{RoTxn, RwTxn, WithoutTls};
use roaring::RoaringBitmap;

use crate::progress::Progress;
use crate::search::facet::value_bounds::evaluate_equal;
use crate::update::new::document::DocumentFromDb;
use crate::update::IndexerConfig;
use crate::Result;
use crate::{DocumentId, FieldsIdsMap, Index, MustStopProcessing};

mod actions;
mod events;
mod profiles;
mod rules;
mod utils;

pub use events::{iter_event_payload, EventView};
pub use profiles::{FacetValue, ProfileFromDb, SerializableProfile};
pub use rules::{SerializableScaleTarget, SerializableVerbRule, VerbRuleFromDb, Verbs};
pub use utils::PrefixedId;

/// Wrapper around the personalization index.
///
/// Allows to:
/// - List profiles
/// - List verb rules
#[derive(Clone, Copy)]
pub struct PersonalizationView<'a> {
    index: &'a Index,
    rtxn: &'a RoTxn<'a, WithoutTls>,
    db_fields_ids_map: &'a FieldsIdsMap,
}

/// Wrapper around the personalization index.
///
/// Allows to:
/// - List profiles
/// - List verb rules
pub struct Personalization {
    index: Index,
    rtxn: RoTxn<'static, WithoutTls>,
    db_fields_ids_map: FieldsIdsMap,
}

impl Personalization {
    /// Creates a new personalization wrapper from the personalization index.
    pub fn new(index: Index) -> Result<Self> {
        let rtxn = index.static_read_txn()?;
        let db_fields_ids_map = index.fields_ids_map(&rtxn)?;

        Ok(Self { index, rtxn, db_fields_ids_map })
    }

    /// Create a view of this wrapper.
    pub fn as_view(&self) -> PersonalizationView<'_> {
        PersonalizationView {
            index: &self.index,
            rtxn: &self.rtxn,
            db_fields_ids_map: &self.db_fields_ids_map,
        }
    }
}

/// Verb UIDs used to access verbs stored in the personalization index.
///
/// This guarantees that even if a verb and a profile share a UID, no actual conflict can happen at the database level.
pub type VerbUid<'a> = PrefixedId<'a, 'v'>;
/// Profile UIDs used to access profiles stored in the personalization index.
pub type ProfileUid<'a> = PrefixedId<'a, 'p'>;

impl<'a> PersonalizationView<'a> {
    /// Creates a view of the personalization index from references to the personalization index, a transaction and a fields ids map
    pub fn new(
        index: &'a Index,
        rtxn: &'a RoTxn<'a, WithoutTls>,
        db_fields_ids_map: &'a FieldsIdsMap,
    ) -> Self {
        Self { index, rtxn, db_fields_ids_map }
    }

    /// get a raw document of this index from its internal id.
    ///
    /// The result might be a the index metadata, a profile or a rule depending on the internal id.
    fn get_from_internal_id(
        self,
        id: DocumentId,
    ) -> Result<Option<DocumentFromDb<'a, FieldsIdsMap>>> {
        let Some(doc) = DocumentFromDb::new(id, self.rtxn, self.index, self.db_fields_ids_map)?
        else {
            return Ok(None);
        };

        Ok(Some(doc))
    }

    /// docids from the index that are profiles
    pub fn profile_ids(self) -> Result<RoaringBitmap> {
        let Some(type_fid) = self.db_fields_ids_map.id(CommonDocumentFields::fields().type_) else {
            return Ok(Default::default());
        };

        let prefix = &mut [0, 0, 0, 0];
        let prefix = ProfileUid::PREFIX.encode_utf8(prefix);

        evaluate_equal(
            self.rtxn,
            type_fid,
            self.index.facet_id_f64_docids,
            self.index.facet_id_string_docids,
            prefix,
            None,
        )
    }
}

/// Create the metadata document in the personalization index.
///
/// The metadata document contains the version of the index and is used when upgrading the database
pub fn create_metadata(
    version: (u32, u32, u32),
    index: &Index,
    wtxn: &mut RwTxn<'_>,
    db_fields_ids_map: &FieldsIdsMap,
    progress: &Progress,
    indexer_config: IndexerConfig<'_>,
    must_stop_processing: &MustStopProcessing,
    ip_policy: &http_client::policy::IpPolicy,
) -> Result<()> {
    wip::fixme!("consider adding Metadata doc");
    Ok(())
}

/// Name of fields defined for all documents of this index.
pub struct CommonDocumentFields {
    /// UID of the documents.
    ///
    /// To avoid collision between the various types, UIDs are expected to be prefixed by the type of document.
    pub uid: &'static str,
    /// Type of the documents, indicating if this is a verb, a profile or the metadata
    pub type_: &'static str,
}

impl CommonDocumentFields {
    /// An instance of the field names, meant to be destructured so that no field is forgottent during serialization
    pub const fn fields() -> Self {
        Self { uid: "uid", type_: "t" }
    }
}
