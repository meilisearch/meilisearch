use std::{collections::HashMap, panic::AssertUnwindSafe};

use actix_http::uri::PathAndQuery;
use actix_web::{web::Data, HttpResponse};
use deserr::actix_web::AwebJson;
use futures::FutureExt;
use index_scheduler::IndexScheduler;
use meilisearch_auth::AuthFilter;
use meilisearch_types::{
    deserr::DeserrJsonError,
    error::ResponseError,
    events::{Event, EventConsumer, EventProducer},
    keys::actions,
    milli::{self, personalization::VerbUid, progress::Progress},
    tasks::{KindWithContent, TaskId},
};

use crate::{
    extractors::authentication::{policies::ActionPolicy, GuardedData},
    proxy::{proxy, Body, ManualEndpoint},
    search::federated::NetworkPartitioner,
};

use actix_web::web;

#[routes::routes(
    routes(
        "" => [post(post_event)],
    ),
    tag = "Events",
    tags((
        name = "Events",
        description = "The `/events` route allows you to post event ingestion",
    ))
)]
pub struct EventsApi;

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct EventIngestionStats {
    /// Number of currently ingested and not yet persisted events.
    ///
    /// Events are flushed to disk when:
    ///
    /// - More events where ingested than a given threshold
    /// - Longer than a certain
    pub ingested: usize,
    /// Time where the last event flush occurred
    #[serde(with = "time::serde::rfc3339")]
    pub last_flush_at: time::OffsetDateTime,
}

/// List search rules
///
/// Return all search rules configured on the instance.
#[routes::path(
    security(("Bearer" = ["dynamicSearchRules.get", "dynamicSearchRules.*", "*.get", "*"])),
    request_body = Event,
    responses(
        (status = 202, description = "The event was ingested", body = EventIngestionStats, content_type = "application/json", example = json!({
            "results": [
                {
                    "uid": "black-friday",
                    "description": "Black Friday 2025 rules",
                    "precedence": 10,
                    "active": true,
                    "conditions": {
                        "query": {
                            "isEmpty": true
                        },
                        "time": {
                            "start": "2025-11-28T00:00:00Z",
                            "end": "2025-11-28T23:59:59Z"
                        }
                    },
                    "actions": {
                        "pin": [
                            {
                                "indexUid": "products",
                                "id": "123",
                                "position": 1
                            }
                        ]
                    }
                }
            ],
            "offset": 0,
            "limit": 20,
            "total": 1
        })),
        (status = 401, description = "The authorization header is missing.", body = ResponseError, content_type = "application/json", example = json!({
            "message": "The Authorization header is missing. It must use the bearer authorization method.",
            "code": "missing_authorization_header",
            "type": "auth",
            "link": "https://docs.meilisearch.com/errors#missing_authorization_header"
        })),
    ),
)]
pub(in crate::routes) async fn post_event(
    index_scheduler: GuardedData<ActionPolicy<{ actions::SEARCH }>, Data<IndexScheduler>>,
    event_producer: Data<EventProducer>,
    body: AwebJson<Event, DeserrJsonError>,
) -> Result<HttpResponse, ResponseError> {
    wip::fixme!("sending events only works for leader");
    let event_producer = event_producer.load();

    if let Some(event) = body.into_inner().into() {
        event_producer.push(event);
        // reschedule a tick of the index scheduler, so that if the scheduler is not actively processing tasks,
        // it can notify that events should be flushed
        //
        // we send `StartProcessing` because we don't have any identified new task ids to send.
        let _ =
            index_scheduler.scheduler.waker.send(index_scheduler::ModifiedTasks::StartProcessing);
    };

    let ingested = event_producer.len();

    wip::fixme!("make it configurable");
    // if we ingested more that the flush treshold, unconditionally notify to flush events
    if ingested > 100 {
        index_scheduler.scheduler.notify_events();
    }

    let stats = EventIngestionStats { ingested, last_flush_at: event_producer.started_at() };

    // no need to keep the lock during serialization
    drop(event_producer);

    Ok(HttpResponse::Accepted().json(stats))
}

pub async fn event_notify_timer(index_scheduler: Data<IndexScheduler>) {
    loop {
        tokio::time::sleep(tokio::time::Duration::from_mins(10)).await;
        index_scheduler.scheduler.notify_events();
    }
}

pub async fn event_flushing_task(
    index_scheduler: Data<IndexScheduler>,
    producer: Data<EventProducer>,
) {
    let mut consumer = EventConsumer::empty();
    let allow_all_indexes = AuthFilter::default();
    let progress = Progress::quiet();
    loop {
        index_scheduler.scheduler.next_event_notification().await;
        tracing::trace!("Received event notification");
        consumer = match std::panic::catch_unwind(|| producer.consume(consumer)) {
            Ok(consumer) => consumer,
            Err(payload) => {
                let msg = milli::panic_msg(&payload);
                tracing::error!("Panicked in `consume`: {msg}");
                EventConsumer::empty()
            }
        };
        let event_count = consumer.len();
        if event_count == 0 {
            tracing::debug!("Ignoring event notification from lack of event");
            continue;
        }
        match AssertUnwindSafe(persist_events(
            index_scheduler.clone(),
            &consumer,
            &allow_all_indexes,
            &progress,
        ))
        .catch_unwind()
        .await
        {
            Ok(Ok(Some(task_id))) => {
                tracing::info!("Persisted {event_count} events to task with id {task_id}");
            }
            Ok(Ok(None)) => tracing::debug!("{event_count} events did not result in a task"),
            Ok(Err(err)) => {
                tracing::error!("error when trying to process event notification: {err}");
                tokio::time::sleep(std::time::Duration::from_mins(1)).await;
            }
            Err(panic_payload) => {
                let msg = milli::panic_msg(&panic_payload);
                tracing::error!("panic when trying to process event notification: {msg}");
                tokio::time::sleep(std::time::Duration::from_mins(2)).await;
            }
        };
    }
}

async fn persist_events(
    index_scheduler: Data<IndexScheduler>,
    consumer: &EventConsumer,
    auth_filter: &AuthFilter,
    progress: &Progress,
) -> Result<Option<TaskId>, ResponseError> {
    let documents_to_retrieve = consumer.documents_to_retrieve();
    let network_partitioner = NetworkPartitioner::new(&index_scheduler);
    let network = index_scheduler.network();

    if documents_to_retrieve.is_empty() {
        return Ok(None);
    }

    let features = index_scheduler.features();
    let personalization = match index_scheduler.personalization(features, "") {
        Ok(Some(personalization)) => personalization,
        Ok(None) | Err(index_scheduler::Error::FeatureNotEnabled(_)) => return Ok(None),
        Err(err) => return Err(err.into()),
    };

    let bump = bumpalo::Bump::new();
    let mut facets_for_verb: HashMap<VerbUid, HashMap<&str, bool>> = Default::default();
    for verb in personalization.as_view().verbs()?.iter() {
        let verb_rule = verb?;
        let verb = verb_rule.verb(&bump)?;
        let mut facets = HashMap::new();
        verb_rule.try_visit_object_fields(&bump, |object_field| {
            facets.insert(object_field.object_field(), object_field.target_facet(&bump)?.is_some());
            Ok(())
        })?;
        facets_for_verb.insert(verb, facets);
    }

    if facets_for_verb.is_empty() {
        return Ok(None);
    }

    let task_network = match (network.leader.as_deref(), network.local.as_deref()) {
        (None, _) => None,
        (Some(leader), Some(local)) if leader == local => {
            Some(meilisearch_types::tasks::network::TaskNetwork::Remotes {
                remote_tasks: Default::default(),
                network_version: network.version,
            })
        }
        (Some(_), _) => {
            tracing::warn!(
                "Attempt to persist events while not being a leader: dropping {} events",
                consumer.len()
            );
            return Ok(None);
        }
    };

    let (uuid, mut update_file) = index_scheduler.queue.create_update_file()?;

    let event_count = match crate::documents_retrieval::persist_events(
        &index_scheduler,
        &network_partitioner,
        documents_to_retrieve,
        facets_for_verb,
        consumer,
        &mut update_file,
        auth_filter,
        progress,
    )
    .await
    {
        Ok((event_count, remote_errors)) => {
            wip::fixme!("log remote errors?");
            event_count as u64
        }
        Err(err) => return Err(err),
    };
    if event_count == 0 {
        return Ok(None);
    }
    let update_file = update_file.persist()?;
    let task = KindWithContent::ProfileUpdate { content_file: uuid, event_count };

    let guard_update_file = std::mem::DropGuard::new((), |_| {
        let _ = index_scheduler.queue.delete_update_file(uuid);
    });

    let scheduler = index_scheduler.clone();
    let mut task = tokio::task::spawn_blocking(move || {
        scheduler.register_with_custom_metadata(task, None, task_network)
    })
    .await??;
    std::mem::DropGuard::dismiss(guard_update_file);

    let req = ManualEndpoint {
        content_type: Some("application/x-ndjson".into()),
        method: http_client::reqwest::Method::POST,
        path_and_query: Some(PathAndQuery::from_static("/personalize/profiles/send-events")),
    };

    if let Some(task_network) = task.network.take() {
        proxy(
            &index_scheduler,
            None,
            &req,
            task_network,
            network,
            Body::with_ndjson_payload(update_file),
            &task,
        )
        .await?;
    }

    Ok(Some(task.uid))
}
