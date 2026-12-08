use std::{collections::HashMap, io::Write};

use index_scheduler::IndexScheduler;
use meilisearch_auth::AuthFilter;
use meilisearch_types::{
    error::ResponseError,
    events::{EventConsumer, IndexOrder},
    index_uid::IndexUid,
    milli::{
        personalization::{ProfileUid, VerbUid},
        progress::Progress,
    },
};
use serde_json::{Map, Value};

use crate::{
    documents_retrieval::{
        preprocessing::{take_document_id_from_federation_hit, take_federation_hit},
        IndexDocumentMaker, RemoteErrors, RemoteRetrieveDocuments,
    },
    routes::indexes::documents::{BrowseQuery, BrowseQueryWithIndex},
    search::{
        federated::{types::PreprocessedQuery, NetworkPartitioner},
        proxy::ProxySearchParams,
        FacetValue,
    },
};

pub trait FacetEventVisitor {
    type Output;
    fn visit<'a>(&mut self, facet_event: FacetEvent<'a>) -> Self::Output;
}

impl<W> FacetEventVisitor for W
where
    W: Write,
{
    type Output = Result<(), serde_json::Error>;
    fn visit<'a>(&mut self, facet_event: FacetEvent<'a>) -> Result<(), serde_json::Error> {
        for object in facet_event.objects {
            tracing::trace!("object: {}={:?}", object.name, object.value);
        }
        serde_json::to_writer(self, &facet_event)
    }
}

pub async fn persist_events<F>(
    index_scheduler: &IndexScheduler,
    network_partitioner: &NetworkPartitioner,
    docids: HashMap<&IndexUid, IndexOrder<'_>>,
    facets_for_verb: HashMap<VerbUid<'_>, HashMap<&str, bool>>,
    events: &EventConsumer,
    mut facet_event_visitor: F,
    auth_filter: &AuthFilter,
    progress: &Progress,
) -> Result<(usize, RemoteErrors), ResponseError>
where
    F: FacetEventVisitor,
{
    let mut event_count = 0;
    let params =
        ProxySearchParams::new_with_deadline_from_env(index_scheduler.web_client().clone());

    let mut remote_retrieve_documents = RemoteRetrieveDocuments::empty(progress, docids.len());

    for (index_uid, order) in docids.iter() {
        let index_uid = *index_uid;
        if order.verbs.is_empty() {
            continue;
        }
        let fields: Vec<String> = order
            .verbs
            .iter()
            .flat_map(|verb| {
                facets_for_verb
                    .get(verb)
                    .into_iter()
                    .flat_map(|facets| facets.iter().map(|(x, _)| x.to_string()))
            })
            .collect();
        if fields.is_empty() {
            continue;
        }
        wip::fixme!("consider using pagination");
        wip::fixme!("support non-string docids");
        wip::fixme!("proper sharding support");
        wip::fixme!("index update support");

        let index = match index_scheduler.user_index(index_uid.as_ref(), auth_filter) {
            Ok(index) => index,
            Err(index_scheduler::Error::IndexNotFound(_)) => continue,
            Err(err) => {
                let mut err = ResponseError::from(err);
                err.message =
                    format!("When trying to open an index for building profiles: {}", err.message);
                return Err(err);
            }
        };
        let rtxn = index.read_txn()?;

        let ids: Vec<_> =
            order.ids.iter().map(|(id, _)| serde_json::Value::String(id.to_string())).collect();

        let query = PreprocessedQuery {
            query: BrowseQueryWithIndex {
                index_uid: index_uid.clone(),
                remote: None,
                query: BrowseQuery {
                    offset: 0,
                    limit: ids.len(),
                    filter: None,
                    fields: Some(fields),
                    retrieve_vectors: false,
                    ids: Some(ids),
                    sort: None,
                    use_network: Some(false),
                },
            },
            filter: None,
        };
        for query in network_partitioner
            .to_partition(&query)?
            .filter(|query| query.query.remote.as_deref() != network_partitioner.local())
        {
            remote_retrieve_documents.push(network_partitioner, &params, order, query).await?;
        }

        // local fetch
        let fields_ids_map = index.fields_ids_map(&rtxn)?;

        let document_maker = IndexDocumentMaker::new(&index, &rtxn, &fields_ids_map)?;
        for (external_docid, event_ids) in &order.ids {
            let Some(doc) = document_maker.make_document(&external_docid)? else {
                continue;
            };
            event_count += emit_facet_events(
                event_ids,
                doc,
                &facets_for_verb,
                events,
                &mut facet_event_visitor,
            );
        }
    }

    // wait
    let (remote_results, errors) =
        remote_retrieve_documents.finish(index_scheduler, progress).await?;

    // Merge results
    for (order, documents) in remote_results {
        for mut document in documents.results {
            let mut federation_hit = take_federation_hit(&mut document);
            let external_docid = take_document_id_from_federation_hit(&mut federation_hit);
            let Some(event_ids) = order.ids.get(external_docid.as_ref()) else {
                continue;
            };
            event_count += emit_facet_events(
                event_ids,
                federation_hit,
                &facets_for_verb,
                events,
                &mut facet_event_visitor,
            );
        }
    }

    let remote_errors = errors
        .into_iter()
        .map(|(index_uid, mut error)| {
            // Add a context to the error message
            error.message = format!("During event flushing: {}", error.message);
            (index_uid, error)
        })
        .collect();

    Ok((event_count, remote_errors))
}

fn emit_facet_events<F>(
    event_ids: &[u32],
    doc: Map<String, Value>,
    facets_for_verb: &HashMap<VerbUid<'_>, HashMap<&str, bool>>,
    events: &EventConsumer,
    facet_event_visitor: &mut F,
) -> usize
where
    F: FacetEventVisitor,
{
    let mut event_count = 0;
    for event_id in event_ids {
        let Some(event) = events.get(*event_id) else {
            continue;
        };
        let mut facets = Vec::new();
        for (facet, should_normalize) in
            facets_for_verb.get(&event.verb()).iter().flat_map(|facets| facets.iter())
        {
            permissive_json_pointer::visit_leaf_values(&doc, facet, &mut |value| {
                if *should_normalize {
                    for value in FacetValue::from_value(value) {
                        facets.push(Object { name: facet, value });
                    }
                } else {
                    match value {
                        Value::Array(values) => {
                            for value in values.iter().filter_map(|value| leaf_docid(value)) {
                                facets.push(Object { name: facet, value });
                            }
                        }
                        value => {
                            if let Some(value) = leaf_docid(value) {
                                facets.push(Object { name: facet, value });
                            }
                        }
                    }
                }
            });
        }

        let facet_event =
            FacetEvent { subject: event.subject(), verb: event.verb(), objects: facets.as_slice() };
        wip::fixme!("use result here");
        event_count += 1;
        wip::fixme!("move local FacetEvent to a SerializableEventLog");
        facet_event_visitor.visit(facet_event);
    }
    event_count
}

fn leaf_docid(value: &Value) -> Option<FacetValue> {
    match value {
        Value::String(s) => Some(FacetValue::Normalized(s.clone())),
        Value::Number(n) => Some(FacetValue::Number(n.clone())),
        _ => None,
    }
}

#[derive(serde::Serialize)]
pub struct FacetEvent<'a> {
    #[serde(rename = "s")]
    subject: ProfileUid<'a>,
    #[serde(rename = "v")]
    verb: VerbUid<'a>,
    #[serde(rename = "o")]
    objects: &'a [Object<'a>],
}

#[derive(serde::Serialize)]
pub struct Object<'a> {
    #[serde(rename = "n")]
    name: &'a str,
    #[serde(rename = "v")]
    value: FacetValue,
}
