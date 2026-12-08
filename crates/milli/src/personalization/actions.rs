use bumpalo::Bump;
use roaring::RoaringBitmap;

use crate::search::facet::value_bounds::evaluate_equal;
use crate::search::ScaleDocs;
use crate::PinDoc;
use crate::Result;

use super::ProfileUid;

impl<'a> super::PersonalizationView<'a> {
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
        let external_document_ids = ctx.index.external_documents_ids();

        let mut weights = Vec::new();

        profile.try_visit_verbs(bump, |verb_facets| {
            let verb = verb_facets.verb()?;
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

            verb_facets.try_visit_facets(bump, |facet| {
                let Some(object_field) = object_fields.get(facet.facet()) else {
                    return Ok(());
                };

                weights.clear();
                object_field.try_visit_weights(|weight| weights.push(weight))?;

                if let Some(target_facet) = object_field.target_facet(bump)? {
                    // use that facet
                    let Some(fid) = ctx.fields_ids_map.id(target_facet) else {
                        // field not defined in this index
                        return Ok(());
                    };

                    facet.try_visit_log(bump, |facet_value| {
                        let value = facet_value.value(bump)?;
                        let (normalized, number) = value.to_string_number(bump);
                        let Ok(mut candidates) = evaluate_equal(
                            ctx.txn,
                            fid,
                            ctx.index.facet_id_f64_docids,
                            ctx.index.facet_id_string_docids,
                            normalized.to_de(),
                            number,
                        ) else {
                            // field not filterable or something
                            return Ok(());
                        };

                        candidates &= &*universe;
                        if !candidates.is_empty() {
                            let count = facet_value.count()?;
                            let Some(weight) = weights
                                .get(count.saturating_sub(1) as usize)
                                .or_else(|| weights.last())
                                .copied()
                            else {
                                // empty weights
                                return Ok(());
                            };
                            scale.push(ScaleDocs {
                                docs: candidates,
                                weight,
                                rule_uid: format!(
                                    "{}-{}-{}",
                                    verb.unprefixed_str(),
                                    facet.facet(),
                                    normalized.to_de()
                                ),
                            });
                        }
                        Ok(())
                    })
                } else {
                    // use pk
                    facet.try_visit_log(bump, |facet_value| {
                        let value = facet_value.value(bump)?;
                        let (edocid, _) = value.to_string_number(bump);
                        let Some(docid) = external_document_ids.get(ctx.txn, edocid.to_de())?
                        else {
                            return Ok(());
                        };
                        if !universe.contains(docid) {
                            return Ok(());
                        }
                        let count = facet_value.count()?;

                        let Some(weight) = weights
                            .get(count.saturating_sub(1) as usize)
                            .or_else(|| weights.last())
                            .copied()
                        else {
                            // empty weights
                            return Ok(());
                        };
                        scale.push(ScaleDocs {
                            docs: RoaringBitmap::from_iter(Some(docid)),
                            weight,
                            rule_uid: format!(
                                "{}-{}-{}",
                                verb.unprefixed_str(),
                                facet.facet(),
                                edocid.to_de(),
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
