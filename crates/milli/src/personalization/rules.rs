use std::collections::BTreeMap;

use bumpalo::Bump;
use bumparaw_collections::de::RawValueExt as _;
use roaring::RoaringBitmap;
use serde::de::Error;
use serde::ser::SerializeMap;
use serde::Serialize;
use serde_json::value::RawValue;

use crate::search::facet::value_bounds::evaluate_equal;
use crate::update::new::document::{Document, DocumentFromDb};
use crate::{DocumentId, FieldsIdsMap};
use crate::{InternalError, Result};

use super::{CommonDocumentFields, PersonalizationView, VerbUid};

/// The list of the verb rules from the index.
pub struct Verbs<'a> {
    view: PersonalizationView<'a>,
    ids: RoaringBitmap,
}

impl<'a> Verbs<'a> {
    /// Number of verb rules in the index
    pub fn len(&self) -> usize {
        self.ids.len() as usize
    }

    /// `true` is there are no verb rules in the index, otherwise `false`
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    /// Iterate over the verb rules in the index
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

/// A view of a document from the index as a verb rule.
#[derive(Clone, Copy)]
pub struct VerbRuleFromDb<'a>(DocumentFromDb<'a, FieldsIdsMap>);

impl<'de> VerbRuleFromDb<'de> {
    /// Verb name, which serves as UID for this verb rule.
    pub fn verb<'a: 'de>(self, bump: &'a Bump) -> Result<VerbUid<'de>> {
        let Some(prefixed_uid) = self.0.top_level_field(CommonDocumentFields::fields().uid)? else {
            return Err(crate::InternalError::DatabaseMissingEntry {
                db_name: "profile index",
                key: Some("uid"),
            }
            .into());
        };
        let prefixed_uid = prefixed_uid.as_str(bump).map_err(InternalError::SerdeJson)?.to_de();
        Ok(VerbUid::from_prefixed(prefixed_uid).map_err(InternalError::SerdeJson)?)
    }

    /// A list of the `objectFields` defined for this verb rule.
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

/// A relationship between a field from the documents appearing as object in an event and the documents
/// that can be selected by the verb rule at search time.
pub struct ObjectFieldFromDb<'de> {
    object_field: &'de str,
    scale_target: scale_target::Value<'de>,
}

/// Serializable verb rule that is meant to be used when updating verb rules.
pub struct SerializableVerbRule<'a> {
    /// UID of the rule.
    pub verb: VerbUid<'a>,
    /// List of `objectFields` of the rule.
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

/// Serializable scale target that is meant to be used when updating verb rules.
pub struct SerializableScaleTarget<'a> {
    /// List of weights to apply depending on the count of the facet log. Cannot be empty.
    pub weights: &'a [f64],
    /// Optional name of index to select documents from. If `None`, any index will do.
    pub index_uid: Option<&'a str>,
    /// Optional name of the facet from the selected document where to look for the recorded facet values.
    ///
    /// If `None`, use the primary key of this index and handle the recorded facet values as document ids.
    pub target_facet: Option<&'a str>,
    /// Optional number of distinct facet values to maintain. If `None`, use some reasonable default value.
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
    /// Name of the field in the document that serves as object in an event.
    pub fn object_field(&self) -> &'de str {
        self.object_field
    }

    /// Optional index UID for the target documents. If `None`, any index will do.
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

    /// Optional name of the field in the target documents that can be selected at search time.
    ///
    /// If `None`, treats the facet values as document ids and use the primary key of the index.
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

    /// Number of distinct facet values to retain for this facet.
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

    /// Iterate over the list of weights for this object field.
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

    /// A raw representation of the list of weights meant for pass-through de/serialization.
    pub fn weights(&self) -> &'de RawValue {
        self.scale_target.weights
    }
}

impl<'a> super::PersonalizationView<'a> {
    /// get a PSR from its verb
    pub fn verb(self, verb: VerbUid) -> Result<Option<VerbRuleFromDb<'a>>> {
        let Some(docid) = self.verb_id(verb)? else { return Ok(None) };
        Ok(self.get_from_internal_id(docid)?.map(VerbRuleFromDb))
    }

    fn verb_id(self, verb: VerbUid) -> Result<Option<DocumentId>> {
        Ok(self.index.external_documents_ids().get(self.rtxn, verb.to_prefixed_str())?)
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
}

mod fields {
    pub const PROFILE_VERB_OBJECT_FIELDS: &str = "o";
}
