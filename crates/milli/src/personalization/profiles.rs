use std::collections::BTreeMap;

use bumpalo::Bump;
use bumparaw_collections::de::{DeOrBumpStr, RawValueExt as _};
use ordered_float::OrderedFloat;
use serde::de::Error;
use serde::ser::SerializeMap;
use serde_json::value::RawValue;
use time::OffsetDateTime;

use crate::update::new::document::{Document, DocumentFromDb};
use crate::{DocumentId, FieldsIdsMap};
use crate::{InternalError, Result};

use super::{utils::Rfc3339OffsetDateTime, CommonDocumentFields, ProfileUid, VerbUid};

/// A user profile that can be serialized. Used for profile updates during indexing.
pub struct SerializableProfile<'a> {
    subject: ProfileUid<'a>,
    last_updated_at: OffsetDateTime,
    verbs: BTreeMap<VerbUid<'a>, SerializableFacet<'a>>,
}

impl<'a> SerializableProfile<'a> {
    /// Create a new, empty profile from its date of update and its uid
    pub fn new(subject: ProfileUid<'a>, last_updated_at: OffsetDateTime) -> Self {
        Self { subject, last_updated_at, verbs: Default::default() }
    }

    /// Insert or return the facets for the given verb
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

/// Serializable version of a list of `(facet_names, [facet_values])`, meant to be used during profile udpates.
#[derive(serde::Serialize, Default)]
pub struct SerializableFacet<'a>(BTreeMap<&'a str, Vec<SerializableFacetValue<'a>>>);

impl<'a> SerializableFacet<'a> {
    /// Add the values for a given facet.
    ///
    /// The facet values are expected to be normalized.
    pub fn add_facet_values(
        &mut self,
        facet: &'a str,
        values: impl IntoIterator<Item = (FacetValue<'a>, u16, OffsetDateTime)>,
    ) {
        let mut values: Vec<_> = values
            .into_iter()
            .map(|(value, count, last_updated_at)| SerializableFacetValue {
                value,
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

struct SerializableFacetValue<'a> {
    value: FacetValue<'a>,
    count: u16,
    last_updated_at: OffsetDateTime,
}

impl<'a> serde::Serialize for SerializableFacetValue<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let facet_value_from_db::Fields { value, count, last_updated_at } =
            facet_value_from_db::fields();

        let mut map = serializer.serialize_map(Some(facet_value_from_db::field_count()))?;
        match self.value {
            FacetValue::NormalizedOrId(s) => map.serialize_entry(value, s)?,
            FacetValue::Number(f) => map.serialize_entry(value, &*f)?,
        }
        map.serialize_entry(count, &self.count)?;
        map.serialize_entry(last_updated_at, &Rfc3339OffsetDateTime(self.last_updated_at))?;
        map.end()
    }
}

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

/// A profile document, deserialized from the DB.
#[derive(Clone, Copy)]
pub struct ProfileFromDb<'a>(DocumentFromDb<'a, FieldsIdsMap>);

impl<'de> ProfileFromDb<'de> {
    /// The subject of the profile, generally the user ID.
    pub fn subject<'a: 'de>(self, bump: &'a Bump) -> Result<ProfileUid<'de>> {
        let Some(prefixed_uid) = self.0.top_level_field(ProfileFields::fields().subject)? else {
            return Err(crate::InternalError::DatabaseMissingEntry {
                db_name: "profile index",
                key: Some("uid"),
            }
            .into());
        };

        let prefixed_uid = prefixed_uid.as_str(bump).map_err(InternalError::SerdeJson)?.to_de();
        Ok(ProfileUid::from_prefixed(prefixed_uid).map_err(InternalError::SerdeJson)?)
    }

    /// The date where the profile was last modified.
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

    /// Visit the facets and facet values recorded as objects for this subject and all the recorded verbs.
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

/// A verb and its associated objects as recorded inside of a profile in the DB.
pub struct VerbFacetsFromDb<'a> {
    verb: &'a str,
    facets: &'a RawValue,
}

impl<'de> VerbFacetsFromDb<'de> {
    /// Verb
    pub fn verb(&self) -> Result<VerbUid<'de>> {
        Ok(VerbUid::from_prefixed(self.verb).map_err(InternalError::SerdeJson)?)
    }

    /// Objects associated to this verb, as a list of facets and their facet values.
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

/// Facet name and facet values associated with a verb, as recorded inside of a profile.
pub struct FacetLogsFromDb<'de> {
    facet: &'de str,
    logs: &'de RawValue,
}

impl<'de> FacetLogsFromDb<'de> {
    /// Name of the facet.
    pub fn facet(&self) -> &'de str {
        self.facet
    }

    /// Visit the facet values associated to this facet and verb.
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
            value: "value",
            count: "count",
            last_updated_at: "lastUpdatedAt"
        }
        optional: {
        }
    }
);

impl<'a> facet_value_from_db::Value<'a> {
    /// Normalized value of the facet.
    pub fn value(&self, bump: &'a Bump) -> Result<FacetValue<'a>> {
        Ok(FacetValue::from_raw_normalized_or_id(self.value, bump)
            .ok_or_else(|| {
                serde_json::Error::invalid_type(
                    serde::de::Unexpected::Other(""),
                    &"expecting a string or a number",
                )
            })
            .map_err(InternalError::SerdeJson)?)
    }

    /// Number of times that this (verb, facet, value) triplet was recorded for this profile.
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

    /// Date where this (verb, facet, value) triplet was last recorded for this profile.
    pub fn last_updated_at(&self) -> Result<OffsetDateTime> {
        Ok(time::serde::rfc3339::deserialize(self.last_updated_at)
            .map_err(InternalError::SerdeJson)?)
    }
}

/// A facet value or a docid
#[derive(Hash, PartialEq, Eq)]
pub enum FacetValue<'a> {
    /// Either a normalized string facet value, or a (non-normalized) docid
    NormalizedOrId(&'a str),
    /// A number
    Number(OrderedFloat<f64>),
}

impl<'de> FacetValue<'de> {
    /// Spawn a facet value from a raw value that is either:
    ///
    /// - an external docid
    /// - a normalized string facet value
    /// - a number facet value
    pub fn from_raw_normalized_or_id<'a: 'de>(
        value: &'de RawValue,
        alloc: &'a Bump,
    ) -> Option<Self> {
        if let Ok(number) = value.as_number() {
            Some(FacetValue::Number(number.to_f64().into()))
        } else if let Ok(str) = value.as_str(alloc) {
            Some(FacetValue::NormalizedOrId(str.to_de()))
        } else {
            None
        }
    }

    /// turn this facet to a string, float pair
    pub fn to_string_number<'a>(&self, bump: &'a Bump) -> (DeOrBumpStr<'de, 'a>, Option<f64>) {
        match self {
            FacetValue::NormalizedOrId(normalized) => (DeOrBumpStr::De(*normalized), None),
            FacetValue::Number(number) => (
                DeOrBumpStr::Bump(bumpalo::format!(in bump, "{}", number).into_bump_str()),
                Some(number.into_inner()),
            ),
        }
    }
}

impl<'a> super::PersonalizationView<'a> {
    /// get a profile from its profile_uid
    pub fn profile(self, profile_uid: ProfileUid) -> Result<Option<ProfileFromDb<'a>>> {
        let Some(docid) = self.profile_id(profile_uid)? else { return Ok(None) };
        Ok(self.get_from_internal_id(docid)?.map(ProfileFromDb))
    }

    fn profile_id(self, profile_uid: ProfileUid) -> Result<Option<DocumentId>> {
        Ok(self.index.external_documents_ids().get(self.rtxn, profile_uid.to_prefixed_str())?)
    }
}
