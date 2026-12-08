#![warn(missing_docs)]

//! Types and functions related to personalization, the ability to adapt the search depending on the actor performing it.
//!
//! Tightly related to event ingestion, as event logs are used to build personalization profiles.

use std::collections::BTreeMap;

use bumpalo::Bump;
use bumparaw_collections::de::RawValueExt as _;
use heed::{RoTxn, RwTxn, WithoutTls};
use roaring::RoaringBitmap;
use serde::de::Error;
use serde::ser::SerializeMap;
use serde::Serialize;
use serde_json::value::RawValue;
use serde_json::Deserializer;
use time::OffsetDateTime;
use wip::{WipOptionExt, WipResultExt};

use crate::progress::Progress;
use crate::search::facet::value_bounds::evaluate_equal;
use crate::search::ScaleDocs;
use crate::update::new::document::{Document, DocumentFromDb};
use crate::update::IndexerConfig;
use crate::{DocumentId, FieldsIdsMap, Index, MustStopProcessing, PinDoc};
use crate::{InternalError, Result};

/// Wrapper around the profile index.
///
/// Allows to:
/// - List profiles
/// - List verbs
/// - List PSRs
#[derive(Clone, Copy)]
pub struct ProfilesView<'a> {
    index: &'a Index,
    rtxn: &'a RoTxn<'a, WithoutTls>,
    db_fields_ids_map: &'a FieldsIdsMap,
}

/// Wrapper around the profile index.
///
/// Allows to:
/// - List profiles
/// - List verbs
/// - List PSRs
pub struct Profiles {
    index: Index,
    rtxn: RoTxn<'static, WithoutTls>,
    db_fields_ids_map: FieldsIdsMap,
}

impl Profiles {
    /// Creates a new profiles wrapper from the profiles index.
    pub fn new(index: Index) -> Result<Self> {
        let rtxn = index.static_read_txn()?;
        let db_fields_ids_map = index.fields_ids_map(&rtxn)?;

        Ok(Self { index, rtxn, db_fields_ids_map })
    }

    /// Create a view of this wrapper.
    pub fn as_view(&self) -> ProfilesView<'_> {
        ProfilesView {
            index: &self.index,
            rtxn: &self.rtxn,
            db_fields_ids_map: &self.db_fields_ids_map,
        }
    }
}

/// A `&str` guaranteed to start with a prefixed character.
#[derive(Clone, Copy, PartialOrd, Ord, PartialEq, Eq, Hash, serde::Serialize)]
pub struct PrefixedId<'a, const PREFIX: char>(&'a str);

impl<'a, const PREFIX: char> PrefixedId<'a, PREFIX> {
    /// prefix of this prefixed id.
    pub const PREFIX: char = PREFIX;

    /// Validates that `prefixed_id` starts with the prefix, and if so returns a new `PrefixedId`.
    ///
    /// Otherwise returns `None`.
    pub fn from_prefixed(prefixed_id: &'a str) -> Option<Self> {
        if prefixed_id.starts_with(PREFIX) {
            Some(Self(prefixed_id))
        } else {
            None
        }
    }

    /// Preprend the prefix to `id` and then returns a new `PrefixedId`.
    pub fn new_in(id: &str, bump: &'a Bump) -> Self {
        Self(bumpalo::format!(in bump, "{}{id}", PREFIX).into_bump_str())
    }

    /// Modify a `String` in place to preprend the prefix.
    ///
    /// Calling `from_prefixed` on a borrow of the modified string is guaranteed to succeed.
    pub fn append_prefix(id: &mut String) {
        id.insert(0, PREFIX);
    }

    /// The prefixed id as an str.
    pub fn to_prefixed_str(self) -> &'a str {
        let Self(s) = self;
        s
    }

    /// The str with the prefixed part removed.
    pub fn unprefixed_str(self) -> &'a str {
        let Self(s) = self;
        &s[PREFIX.len_utf8()..]
    }
}

/// Verb UIDs used to access verbs stored in the profiles index.
///
/// This guarantees that even if a verb and a profile share a UID, no actual conflict can happen at the database level.
pub type VerbUid<'a> = PrefixedId<'a, 'v'>;
/// Profile UIDs used to access profiles stored in the profiles index.
pub type ProfileUid<'a> = PrefixedId<'a, 'p'>;

impl<'a> ProfilesView<'a> {
    /// Creates a view of the profiles index from references to the profile index, a transaction and a fields ids map
    pub fn new(
        index: &'a Index,
        rtxn: &'a RoTxn<'a, WithoutTls>,
        db_fields_ids_map: &'a FieldsIdsMap,
    ) -> Self {
        Self { index, rtxn, db_fields_ids_map }
    }

    /// get a profile from its profile_uid
    pub fn profile(self, profile_uid: ProfileUid) -> Result<Option<ProfileFromDb<'a>>> {
        let Some(docid) = self.profile_id(profile_uid)? else { return Ok(None) };
        Ok(self.get_from_internal_id(docid)?.map(ProfileFromDb))
    }

    /// get a PSR from its verb
    pub fn verb(self, verb: VerbUid) -> Result<Option<VerbRuleFromDb<'a>>> {
        let Some(docid) = self.verb_id(verb)? else { return Ok(None) };
        Ok(self.get_from_internal_id(docid)?.map(VerbRuleFromDb))
    }

    fn profile_id(self, profile_uid: ProfileUid) -> Result<Option<DocumentId>> {
        Ok(self.index.external_documents_ids().get(self.rtxn, profile_uid.to_prefixed_str())?)
    }

    fn verb_id(self, verb: VerbUid) -> Result<Option<DocumentId>> {
        Ok(self.index.external_documents_ids().get(self.rtxn, verb.to_prefixed_str())?)
    }

    /// get a raw document of this index from its internal id.
    ///
    /// The result might be a the index metadata, a profile or a PSR depending on the internal id.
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

    /// Returns the list of verbs from the index.
    pub fn verbs(self) -> Result<Verbs<'a>> {
        let Some(type_fid) = self.db_fields_ids_map.id(CommonDocumentFields::fields().type_) else {
            return Ok(Verbs { view: self, ids: Default::default() });
        };
        let prefix = &mut [0, 0, 0, 0];
        let prefix = VerbUid::PREFIX.encode_utf8(prefix);

        let ids = evaluate_equal(
            self.rtxn,
            type_fid,
            self.index.facet_id_f64_docids,
            self.index.facet_id_string_docids,
            prefix,
            None,
        )?;

        Ok(Verbs { view: self, ids })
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

    /// Extract the actions that apply to the selected profile and query, depending on the active PSRs
    pub fn resolve_actions(
        &self,
        profile_uid: ProfileUid,
        universe: &mut roaring::RoaringBitmap,
        ctx: &mut crate::SearchContext<'_>,
        bump: &Bump,
    ) -> Result<(Vec<PinDoc>, Vec<ScaleDocs>)> {
        let pin = Vec::new();
        let mut scale = Vec::new();

        let Some(profile) = self.profile(profile_uid)? else { return Ok((pin, scale)) };
        dbg!("profile from db obtained");

        let external_document_ids = ctx.index.external_documents_ids();

        let mut weights = Vec::new();

        profile.try_visit_verbs(bump, |verb_facets| {
            let verb = verb_facets.verb();
            let Some(verb_rule) = self.verb(verb)? else {
                return Ok(());
            };
            let mut object_fields = hashbrown::HashMap::new_in(bump);
            verb_rule.try_visit_object_fields(bump, |v| {
                if let Some(index_uid) = v.index_uid(bump)? {
                    if index_uid != ctx.index_uid {
                        return Ok(());
                    }
                }

                object_fields.insert(v.object_field(), v);
                Ok(())
            })?;

            if object_fields.is_empty() {
                return Ok(());
            }

            dbg!("object fields");

            verb_facets.try_visit_facets(bump, |facet| {
                let Some(object_field) = object_fields.get(facet.facet()) else {
                    return Ok(());
                };

                weights.clear();
                object_field.try_visit_weights(|weight| weights.push(weight))?;

                dbg!(&weights);

                if let Some(target_facet) = object_field.target_facet(bump)? {
                    // use that facet
                    let Some(fid) = ctx.fields_ids_map.id(target_facet) else {
                        // field not defined in this index
                        return Ok(());
                    };
                    dbg!(fid);

                    facet.try_visit_log(bump, |facet_value| {
                        let normalized = facet_value.normalized(bump)?;
                        dbg!(normalized);
                        let number = facet_value.number()?;

                        let Ok(mut candidates) = evaluate_equal(
                            ctx.txn,
                            fid,
                            ctx.index.facet_id_f64_docids,
                            ctx.index.facet_id_string_docids,
                            normalized,
                            number,
                        ) else {
                            // field not filterable or something
                            return Ok(());
                        };

                        candidates &= &*universe;
                        if !candidates.is_empty() {
                            let count = facet_value.count()?;
                            let Some(weight) =
                                weights.get(count as usize).or_else(|| weights.last()).copied()
                            else {
                                // empty weights
                                return Ok(());
                            };
                            scale.push(ScaleDocs {
                                docs: candidates,
                                weight,
                                rule_uid: format!(
                                    "{}-{}-{normalized}",
                                    verb.unprefixed_str(),
                                    facet.facet()
                                ),
                            });
                        }
                        Ok(())
                    })
                } else {
                    // use pk
                    wip::fixme!("normalization doesn't work so well for pk...");
                    facet.try_visit_log(bump, |facet_value| {
                        let normalized = facet_value.normalized(bump)?;
                        let Some(docid) = external_document_ids.get(self.rtxn, normalized)? else {
                            return Ok(());
                        };
                        if !universe.contains(docid) {
                            return Ok(());
                        }
                        let count = facet_value.count()?;

                        let Some(weight) =
                            weights.get(count as usize).or_else(|| weights.last()).copied()
                        else {
                            // empty weights
                            return Ok(());
                        };
                        scale.push(ScaleDocs {
                            docs: RoaringBitmap::from_iter(Some(docid)),
                            weight,
                            rule_uid: format!(
                                "{}-{}-{normalized}",
                                verb.unprefixed_str(),
                                facet.facet()
                            ),
                        });
                        Ok(())
                    })
                }
            })
        })?;

        Ok((pin, scale))
    }
}

pub fn iter_event_payload<'a>(
    payload: &'a [u8],
    bump: &'a Bump,
) -> impl Iterator<Item = Result<EventView<'a>>> {
    use fields::*;
    Deserializer::from_slice(payload).into_iter::<&RawValue>().filter_map(|v| {
        let (mut subject, mut verb, mut objects) = (None, None, None);

        match (|v| -> Result<_, serde_json::Error> {
            let v: &RawValue = v?;
            v.visit_as_map(bump, |k, v| match k.to_de() {
                EVENTLOG_KEY_SUBJECT => subject = Some(v),
                EVENTLOG_KEY_VERB => verb = Some(v),
                EVENTLOG_KEY_OBJECTS => objects = Some(v),
                _ => {}
            })
        })(v)
        {
            Ok(v) => v,
            Err(err) => {
                return Some(Err(InternalError::SerdeJson(err).into()));
            }
        }

        let subject = subject?;
        let verb = verb?;
        let objects = objects?;

        Some(Ok(EventView { subject, verb, objects }))
    })
}

pub mod fields {

    pub const PROFILE_VERB_OBJECT_FIELDS: &str = "o";

    pub const EVENTLOG_KEY_SUBJECT: &str = "s";
    pub const EVENTLOG_KEY_VERB: &str = "v";
    pub const EVENTLOG_KEY_OBJECTS: &str = "o";
    pub const EVENTLOG_KEY_OBJECTS_NAME: &str = "n";
    pub const EVENTLOG_KEY_OBJECTS_VALUE: &str = "v";

    // to delete
    pub const PROFILE_EVENT_LOGS: &str = "eventLogs";
}

/// A view of a log entry
pub struct EventView<'a> {
    subject: &'a RawValue,
    verb: &'a RawValue,
    objects: &'a RawValue,
}

impl<'de> EventView<'de> {
    /// Subject of a log entry, usually the userid
    pub fn subject<'a: 'de>(&self, bump: &'a Bump) -> Result<ProfileUid<'de>, serde_json::Error> {
        Ok(ProfileUid::from_prefixed(self.subject.as_str(bump)?.to_de()).unwrap_wip())
    }

    /// Verb of a log entry
    pub fn verb<'a: 'de>(&self, bump: &'a Bump) -> Result<VerbUid<'de>, serde_json::Error> {
        Ok(VerbUid::from_prefixed(self.verb.as_str(bump)?.to_de()).unwrap_wip())
    }

    /// Visit each object of a log entry as a pair of representing a facet name and a facet value.
    pub fn try_visit_objects<'a: 'de>(
        &self,
        bump: &'a Bump,
        mut f: impl FnMut(&'de str, &'de RawValue) -> Result<(), serde_json::Error>,
    ) -> Result<(), serde_json::Error> {
        let (mut name, mut value) = (None, None);
        self.objects.try_visit_as_array(|object| {
            object.try_visit_as_map(bump, |k, v| {
                match k.to_de() {
                    fields::EVENTLOG_KEY_OBJECTS_NAME => name = Some(v),
                    fields::EVENTLOG_KEY_OBJECTS_VALUE => value = Some(v),
                    _ => {}
                }
                if let Some((k, v)) = name.zip(value) {
                    name = None;
                    value = None;
                    let k = k.as_str(bump)?.to_de();

                    f(k, v)?;
                }
                Ok(())
            })
        })
    }
}

pub fn create_metadata(
    version: (u32, u32, u32),
    index: &Index,
    wtxn: &mut RwTxn<'_>,
    db_fields_ids_map: &FieldsIdsMap,
    progress: &Progress,
    indexer_config: &IndexerConfig,
    must_stop_processing: &MustStopProcessing,
    ip_policy: &http_client::policy::IpPolicy,
) -> Result<()> {
    wip::fixme!("consider adding Metadata doc");
    Ok(())
}

pub struct Verbs<'a> {
    view: ProfilesView<'a>,
    ids: RoaringBitmap,
}

impl<'a> Verbs<'a> {
    pub fn len(&self) -> usize {
        self.ids.len() as usize
    }

    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    pub fn iter(
        &self,
    ) -> impl Iterator<Item = Result<VerbRuleFromDb<'a>>> + '_ + ExactSizeIterator {
        self.ids.iter().map(|id| {
            Ok(self.view.get_from_internal_id(id)?.map(VerbRuleFromDb).ok_or_else(|| {
                InternalError::DatabaseMissingEntry {
                    db_name: "profile index",
                    key: Some("verb entry"),
                }
            })?)
        })
    }
}

/// ```json
/// {
///   "uid": "uMyUser",
///   "type": "u",
///   "lastUpdatedAt": "2026-01-01T21:00:00Z",
///   "verbs": {
///     "like": {
///       "genres": [
///         {
///           "normalized": "adventure",
///           "count": 24,
///           "lastUpdatedAt": "..."
///         }
///       ],
///       "characters": [
///       ]
///     }
///   }
/// }
/// ```
pub struct SerializableProfile<'a> {
    subject: ProfileUid<'a>,
    last_updated_at: OffsetDateTime,
    verbs: BTreeMap<VerbUid<'a>, SerializableFacet<'a>>,
}

impl<'a> SerializableProfile<'a> {
    pub fn new(subject: ProfileUid<'a>, last_updated_at: OffsetDateTime) -> Self {
        Self { subject, last_updated_at, verbs: Default::default() }
    }

    pub fn verb_entry(&mut self, verb: VerbUid<'a>) -> &mut SerializableFacet<'a> {
        self.verbs.entry(verb).or_default()
    }
}

struct ProfileFields {
    subject: &'static str,
    last_updated_at: &'static str,
    verbs: &'static str,
    type_: &'static str,
}

impl ProfileFields {
    pub const fn fields() -> Self {
        Self {
            subject: CommonDocumentFields::fields().uid,
            last_updated_at: "l",
            verbs: "v",
            type_: CommonDocumentFields::fields().type_,
        }
    }

    pub const fn field_count() -> usize {
        4
    }
}

pub struct CommonDocumentFields {
    pub uid: &'static str,
    pub type_: &'static str,
}

impl CommonDocumentFields {
    pub const fn fields() -> Self {
        Self { uid: "uid", type_: "t" }
    }
}

#[derive(serde::Serialize, Default)]
pub struct SerializableFacet<'a>(BTreeMap<&'a str, Vec<SerializableFacetValue>>);

impl<'a> SerializableFacet<'a> {
    pub fn add_facet_values(
        &mut self,
        facet: &'a str,
        values: impl IntoIterator<Item = (String, Option<f64>, u16, OffsetDateTime)>,
    ) {
        let mut values: Vec<_> = values
            .into_iter()
            .map(|(normalized, number, count, last_updated_at)| SerializableFacetValue {
                normalized,
                number,
                count,
                last_updated_at,
            })
            .collect();
        values.sort_unstable_by(|left, right| {
            let most_recent_first = left.last_updated_at.cmp(&right.last_updated_at).reverse();
            let highest_count_first = || left.count.cmp(&right.count).reverse();
            most_recent_first.then_with(highest_count_first)
        });

        self.0.entry(facet).or_insert(values);
    }
}

struct SerializableFacetValue {
    normalized: String,
    number: Option<f64>,
    count: u16,
    last_updated_at: OffsetDateTime,
}

impl<'a> serde::Serialize for SerializableFacetValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let facet_value_from_db::Fields { normalized, count, last_updated_at, number } =
            facet_value_from_db::fields();

        let mut map = serializer.serialize_map(Some(facet_value_from_db::field_count()))?;
        map.serialize_entry(normalized, &self.normalized)?;
        map.serialize_entry(count, &self.count)?;
        map.serialize_entry(last_updated_at, &Rfc3339OffsetDateTime(self.last_updated_at))?;
        map.serialize_entry(number, &self.number)?;
        map.end()
    }
}

#[derive(serde::Serialize)]
struct Rfc3339OffsetDateTime(#[serde(with = "time::serde::rfc3339")] OffsetDateTime);

impl<'a> serde::Serialize for SerializableProfile<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let ProfileFields { subject, last_updated_at, verbs, type_ } = ProfileFields::fields();
        let mut map = serializer.serialize_map(Some(ProfileFields::field_count()))?;

        map.serialize_entry(subject, self.subject.to_prefixed_str())?;
        map.serialize_entry(last_updated_at, &Rfc3339OffsetDateTime(self.last_updated_at))?;

        map.serialize_entry(verbs, &self.verbs)?;
        map.serialize_entry(type_, &ProfileUid::PREFIX)?;

        map.end()
    }
}

#[derive(Clone, Copy)]
pub struct ProfileFromDb<'a>(DocumentFromDb<'a, FieldsIdsMap>);

impl<'de> ProfileFromDb<'de> {
    pub fn subject<'a: 'de>(self, bump: &'a Bump) -> Result<ProfileUid<'de>> {
        let Some(prefixed_uid) = self.0.top_level_field(ProfileFields::fields().subject)? else {
            return Err(crate::InternalError::DatabaseMissingEntry {
                db_name: "profile index",
                key: Some("uid"),
            }
            .into());
        };

        let prefixed_uid = prefixed_uid.as_str(bump).map_err(InternalError::SerdeJson)?.to_de();
        Ok(ProfileUid::from_prefixed(prefixed_uid).unwrap_wip())
    }

    pub fn last_updated_at<'a: 'de>(self) -> Result<OffsetDateTime> {
        let Some(last_updated_at) =
            self.0.top_level_field(ProfileFields::fields().last_updated_at)?
        else {
            return Err(crate::InternalError::DatabaseMissingEntry {
                db_name: "profile index",
                key: Some("lastUpdatedAt"),
            }
            .into());
        };

        let last_updated_at =
            time::serde::rfc3339::deserialize(last_updated_at).map_err(InternalError::SerdeJson)?;

        Ok(last_updated_at)
    }

    pub fn try_visit_verbs<'a: 'de, F>(self, bump: &'a Bump, mut visit: F) -> Result<()>
    where
        F: FnMut(VerbFacetsFromDb<'de>) -> Result<()>,
    {
        let Some(verbs) = self.0.top_level_field(ProfileFields::fields().verbs)? else {
            return Err(crate::InternalError::DatabaseMissingEntry {
                db_name: "profile index",
                key: Some("lastUpdatedAt"),
            }
            .into());
        };

        let mut res = Ok(());

        verbs
            .try_visit_as_map(bump, |verb, facets| {
                if res.is_err() {
                    return Ok(());
                }
                let verb = verb.to_de();
                let verb_facets = VerbFacetsFromDb { verb, facets };

                res = visit(verb_facets);
                Ok(())
            })
            .map_err(InternalError::SerdeJson)?;
        res
    }
}

pub struct VerbFacetsFromDb<'a> {
    verb: &'a str,
    facets: &'a RawValue,
}

impl<'de> VerbFacetsFromDb<'de> {
    pub fn verb(&self) -> VerbUid<'de> {
        VerbUid::from_prefixed(self.verb).unwrap_wip()
    }

    pub fn try_visit_facets<'a: 'de, F>(&self, bump: &'a Bump, mut visit: F) -> Result<()>
    where
        F: FnMut(FacetLogsFromDb<'de>) -> Result<()>,
    {
        let mut res = Ok(());
        self.facets
            .try_visit_as_map(bump, |facet_name, facet_logs| {
                if res.is_err() {
                    return Ok(());
                }
                let facet = facet_name.to_de();
                let logs = FacetLogsFromDb { facet, logs: facet_logs };
                res = visit(logs);
                Ok(())
            })
            .map_err(InternalError::SerdeJson)?;
        res
    }
}

pub struct FacetLogsFromDb<'de> {
    facet: &'de str,
    logs: &'de RawValue,
}

impl<'de> FacetLogsFromDb<'de> {
    pub fn facet(&self) -> &'de str {
        self.facet
    }

    pub fn try_visit_log<'a: 'de, F>(&self, bump: &'a Bump, mut visit: F) -> Result<()>
    where
        F: FnMut(facet_value_from_db::Value<'de>) -> Result<()>,
    {
        let mut res = Ok(());
        self.logs
            .try_visit_as_array(|k| {
                if res.is_err() {
                    return Ok(());
                }
                let facet_value = facet_value_from_db::try_from_map(k, bump)?;
                res = visit(facet_value);
                Ok(())
            })
            .map_err(InternalError::SerdeJson)?;

        res
    }
}

bumparaw_collections::make_struct!(
    /// A facet value as recorded in the event log inside of a profile
    pub mod facet_value_from_db {
        required: {
            normalized: "normalized",
            count: "count",
            last_updated_at: "lastUpdatedAt"
        }
        optional: {
            number: "number"
        }
    }
);

impl<'a> facet_value_from_db::Value<'a> {
    pub fn normalized(&self, bump: &'a Bump) -> Result<&'a str> {
        Ok(self.normalized.as_str(bump).map(|x| x.to_de()).map_err(InternalError::SerdeJson)?)
    }

    pub fn count(&self) -> Result<u64> {
        let number = self.count.as_number().map_err(InternalError::SerdeJson)?.to_serde_json();
        Ok(number
            .as_u64()
            .ok_or_else(|| {
                serde_json::Error::invalid_value(
                    serde::de::Unexpected::Float(number.as_f64().unwrap()),
                    &"a positive number",
                )
            })
            .map_err(InternalError::SerdeJson)?)
    }

    pub fn last_updated_at(&self) -> Result<OffsetDateTime> {
        Ok(time::serde::rfc3339::deserialize(self.last_updated_at)
            .map_err(InternalError::SerdeJson)?)
    }

    pub fn number(&self) -> Result<Option<f64>> {
        Ok(if let Some(number) = self.number {
            if number.as_null().is_ok() {
                return Ok(None);
            }
            Some(number.as_number().map_err(InternalError::SerdeJson)?.to_f64())
        } else {
            None
        })
    }
}

/// A view of a document from the index as a verb
#[derive(Clone, Copy)]
pub struct VerbRuleFromDb<'a>(DocumentFromDb<'a, FieldsIdsMap>);

impl<'de> VerbRuleFromDb<'de> {
    pub fn verb<'a: 'de>(self, bump: &'a Bump) -> Result<VerbUid<'de>> {
        let Some(prefixed_uid) = self.0.top_level_field(CommonDocumentFields::fields().uid)? else {
            return Err(crate::InternalError::DatabaseMissingEntry {
                db_name: "profile index",
                key: Some("uid"),
            }
            .into());
        };
        let prefixed_uid = prefixed_uid.as_str(bump).map_err(InternalError::SerdeJson)?.to_de();
        Ok(VerbUid::from_prefixed(prefixed_uid).unwrap_wip())
    }

    pub fn try_visit_object_fields<'a: 'de, F>(self, bump: &'a Bump, mut visit: F) -> Result<()>
    where
        F: FnMut(ObjectFieldFromDb<'de>) -> Result<()>,
    {
        let Some(object_fields) = self.0.top_level_field(fields::PROFILE_VERB_OBJECT_FIELDS)?
        else {
            return Ok(());
        };

        let mut res = Ok(());

        object_fields
            .try_visit_as_map(bump, |k, v| {
                if res.is_err() {
                    return Ok(());
                }
                let object_field = k.to_de();
                let scale_target = scale_target::try_from_map(v, bump)?;
                res = visit(ObjectFieldFromDb { object_field, scale_target });
                Ok(())
            })
            .map_err(InternalError::SerdeJson)?;

        res
    }
}

pub struct ObjectFieldFromDb<'de> {
    object_field: &'de str,
    scale_target: scale_target::Value<'de>,
}

pub struct SerializableVerbRule<'a> {
    pub verb: VerbUid<'a>,
    pub object_fields: BTreeMap<&'a str, SerializableScaleTarget<'a>>,
}

impl<'a> Serialize for SerializableVerbRule<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut map = serializer.serialize_map(Some(3))?;

        let CommonDocumentFields { uid, type_ } = CommonDocumentFields::fields();

        map.serialize_entry(uid, &self.verb)?;
        map.serialize_entry(type_, &VerbUid::PREFIX)?;
        map.serialize_entry(fields::PROFILE_VERB_OBJECT_FIELDS, &self.object_fields)?;
        map.end()
    }
}

pub struct SerializableScaleTarget<'a> {
    pub weights: &'a [f64],
    pub index_uid: Option<&'a str>,
    pub target_facet: Option<&'a str>,
    pub log_count: Option<u16>,
}

impl<'a> Serialize for SerializableScaleTarget<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let scale_target::Fields { weights, index_uid, target_facet, log_count } =
            scale_target::fields();

        let len = 1
            + if self.index_uid.is_some() { 1 } else { 0 }
            + if self.target_facet.is_some() { 1 } else { 0 }
            + if self.log_count.is_some() { 1 } else { 0 };

        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry(weights, self.weights)?;
        if let Some(new_index_uid) = self.index_uid {
            map.serialize_entry(index_uid, new_index_uid)?;
        }
        if let Some(new_target_facet) = self.target_facet {
            map.serialize_entry(target_facet, new_target_facet)?;
        }
        if let Some(new_log_count) = self.log_count {
            map.serialize_entry(log_count, &new_log_count)?;
        }
        map.end()
    }
}

bumparaw_collections::make_struct!(
    mod scale_target {
        required: {
            weights: "weights"
        }
        optional: {
            index_uid: "indexUid",
            target_facet: "targetFacet",
            log_count: "logCount",
        }
    }
);

impl<'de> ObjectFieldFromDb<'de> {
    pub fn object_field(&self) -> &'de str {
        self.object_field
    }

    pub fn index_uid<'a: 'de>(&self, bump: &'a Bump) -> Result<Option<&'de str>> {
        Ok(if let Some(index_uid) = self.scale_target.index_uid {
            if index_uid.as_null().is_ok() {
                None
            } else {
                Some(index_uid.as_str(bump).map_err(InternalError::SerdeJson)?.to_de())
            }
        } else {
            None
        })
    }

    pub fn target_facet<'a: 'de>(&self, bump: &'a Bump) -> Result<Option<&'de str>> {
        Ok(if let Some(target_facet) = self.scale_target.target_facet {
            if target_facet.as_null().is_ok() {
                None
            } else {
                Some(target_facet.as_str(bump).map_err(InternalError::SerdeJson)?.to_de())
            }
        } else {
            None
        })
    }

    pub fn log_count(&self) -> Result<Option<u64>> {
        Ok(if let Some(v) = self.scale_target.log_count {
            if v.as_null().is_ok() {
                None
            } else {
                let v = v.as_number().map_err(InternalError::SerdeJson)?.to_serde_json();
                Some(
                    v.as_u64()
                        .ok_or_else(|| {
                            serde_json::Error::invalid_value(
                                serde::de::Unexpected::Float(v.as_f64().unwrap()),
                                &"a positive integer",
                            )
                        })
                        .map_err(InternalError::SerdeJson)?,
                )
            }
        } else {
            None
        })
    }

    pub fn try_visit_weights<F>(&self, mut visit: F) -> Result<()>
    where
        F: FnMut(f64),
    {
        Ok(self
            .scale_target
            .weights
            .try_visit_as_array(|weight| {
                let weight = weight.as_number()?.to_f64();
                visit(weight);
                Ok(())
            })
            .map_err(InternalError::SerdeJson)?)
    }

    pub fn weights(&self) -> &'de RawValue {
        self.scale_target.weights
    }
}

pub struct ScaleAction {
    /// Optional name of the index for which the action applies.
    ///
    /// If `null`, then the action always applies.
    pub index_uid: Option<String>,

    /// Name of the field in the documents serving as object in the events.
    ///
    /// The event log for a user profile contains the facet name and values corresponding to all object fields.
    pub object_field: String,

    /// Optional name of the target facet field in the documents targeted by the action.
    ///
    /// - The selected facet must be filterable in the target index, otherwise the action will not apply.
    /// - If `None`, then the primary key will be selected. The primary key does not need to be filterable.
    pub target_facet: Option<String>,

    /// Weight to apply depending on the count of the same facet value found in the
    /// user's event log.
    ///
    /// If the count is higher than the length of the list, the last weight will be applied.
    ///
    /// This list cannot be empty.
    pub weights: Vec<f64>,
}

pub struct RuleActions {
    pub scale: Vec<ScaleAction>,
}

pub struct ProfileSearchRule {
    pub verb: String,
    pub actions: RuleActions,
}

impl ProfileSearchRule {
    /// Iterates over all the fields from this search rule that are needed in the object document.
    ///
    /// Fields are not de-duplicated.
    ///
    /// This method is meant for use when flushing events.
    pub fn object_fields(&self) -> impl Iterator<Item = &str> {
        let RuleActions { scale } = &self.actions;
        scale.iter().map(|scale| scale.object_field.as_str())
    }
}
