use actix_http::StatusCode;
use actix_web::web::{self, Data};
use actix_web::{HttpRequest, HttpResponse};
use deserr::actix_web::AwebJson;
use index_scheduler::IndexScheduler;
use indexmap::IndexMap;
use meilisearch_types::deserr::DeserrJsonError;
use meilisearch_types::error::{AuthenticationError, Code, ResponseError};
use meilisearch_types::keys::actions;
use meilisearch_types::milli::progress::{Progress, ProgressVerbosityMode};
use serde::Serialize;
use tracing::debug;
use utoipa::ToSchema;
use uuid::Uuid;

use super::multi_search_analytics::MultiSearchAggregator;
use crate::analytics::Analytics;
use crate::documents_retrieval::{preprocess_filters, DocumentSearch};
use crate::error::MeilisearchHttpError;
use crate::extractors::authentication::policies::ActionPolicy;
use crate::extractors::authentication::GuardedData;
use crate::nested_log;
use crate::personalization::PersonalizationService;
use crate::routes::parse_include_metadata_header;
use crate::search::federated::types::PreprocessedQuery;
use crate::search::federated::NetworkPartitioner;
use crate::search::proxy::{PROXY_SEARCH_HEADER, PROXY_SEARCH_HEADER_VALUE};
use crate::search::{
    add_search_rules, perform_federated_search, FederatedSearch, FederatedSearchResult,
    SearchQueryWithIndex, SearchResultWithIndex, ShowFederationInfo,
};
use crate::search_queue::SearchQueue;

#[routes::routes(
    routes(
        "" => post(multi_search_with_post),
    ),
    tag = "Multi-search",
    tags((
        name = "Multi-search",
        description = "Perform multiple search queries on one or more indexes in a single HTTP request.",
    )),
)]
pub struct MultiSearchApi;

/// Response containing results from multiple search queries
#[derive(Serialize, ToSchema, Debug)]
pub struct SearchResults {
    /// Array of search results for each query
    results: Vec<SearchResultWithIndex>,
}

/// Perform a multi-search
///
/// Run multiple search queries in a single API request, and optionally combine their results into a unified response.
///
/// Each query can target a different index. Use this for cross-index search scenarios or to reduce network round-trips.
///
/// **Warning:** If Meilisearch encounters an error processing any query in the request, it immediately
/// stops and returns an error message for the first error encountered. Partial results are not returned.
#[routes::path(
    request_body = FederatedSearch,
    security(("Bearer" = ["search", "*"])),
    responses(
        (status = OK, description = "Non federated multi-search.", body = SearchResults, content_type = "application/json", example = json!(
            {
                "results":[
                    {
                        "indexUid":"movies",
                        "hits":[
                            {
                                "id":13682,
                                "title":"Pooh's Heffalump Movie",
                            },
                        ],
                        "query":"pooh",
                        "processingTimeMs":26,
                        "limit":1,
                        "offset":0,
                        "estimatedTotalHits":22
                    },
                    {
                        "indexUid":"movies",
                        "hits":[
                            {
                                "id":12,
                                "title":"Finding Nemo",
                            },
                        ],
                        "query":"nemo",
                        "processingTimeMs":5,
                        "limit":1,
                        "offset":0,
                        "estimatedTotalHits":11
                    },
                    {
                        "indexUid":"movie_ratings",
                        "hits":[
                            {
                                "id":"Us",
                                "director": "Jordan Peele",
                            }
                        ],
                        "query":"Us",
                        "processingTimeMs":0,
                        "limit":1,
                        "offset":0,
                        "estimatedTotalHits":1
                    }
                ]
            }
        )),
        (status = OK, description = "Federated multi-search.", body = FederatedSearchResult, content_type = "application/json", example = json!(
            {
                "hits": [
                    {
                        "id": 42,
                        "title": "Batman returns",
                        "overview": "The overview of batman returns",
                        "_federation": {
                            "indexUid": "movies",
                            "queriesPosition": 0
                        }
                    },
                    {
                        "comicsId": "batman-killing-joke",
                        "description": "This comic is really awesome",
                        "title": "Batman: the killing joke",
                        "_federation": {
                            "indexUid": "comics",
                            "queriesPosition": 1
                        }
                    },
                ],
                "processingTimeMs": 0,
                "limit": 20,
                "offset": 0,
                "estimatedTotalHits": 2,
                "semanticHitCount": 0
            }
        )),
        (status = 401, description = "The authorization header is missing.", body = ResponseError, content_type = "application/json", example = json!(
            {
                "message": "The Authorization header is missing. It must use the bearer authorization method.",
                "code": "missing_authorization_header",
                "type": "auth",
                "link": "https://docs.meilisearch.com/errors#missing_authorization_header"
            }
        )),
    )
)]
pub async fn multi_search_with_post(
    index_scheduler: GuardedData<ActionPolicy<{ actions::SEARCH }>, Data<IndexScheduler>>,
    search_queue: Data<SearchQueue>,
    personalization_service: Data<PersonalizationService>,
    params: AwebJson<FederatedSearch, DeserrJsonError>,
    req: HttpRequest,
    analytics: web::Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    let use_documents_retrieval = !index_scheduler.features().legacy_search();
    if use_documents_retrieval {
        // Since we don't want to process half of the search requests and then get a permit refused
        // we're going to get one permit for the whole duration of the multi-search request.
        let progress = Progress::new(ProgressVerbosityMode::Info);
        let permit = search_queue.try_get_search_permit(&progress).await?;
        let request_uid = Uuid::now_v7();

        let federated_search = params.into_inner();
        debug!(
            request_uid = ?request_uid,
            parameters = nested_log!(&federated_search),
            "Multi-search"
        );

        let mut multi_aggregate = MultiSearchAggregator::from_federated_search(&federated_search);

        let FederatedSearch { queries, federation } = federated_search;

        // check remote header
        let is_proxy = req
            .headers()
            .get(PROXY_SEARCH_HEADER)
            .is_some_and(|value| value.as_bytes() == PROXY_SEARCH_HEADER_VALUE.as_bytes());

        let include_metadata = parse_include_metadata_header(&req);
        let document_retrieval = DocumentSearch::new(
            std::sync::Arc::clone(&personalization_service),
            is_proxy,
            include_metadata,
            request_uid,
        );

        let search_results = match federation {
            Some(federation) => document_retrieval
                .execute_federated(queries, federation, index_scheduler, progress)
                .await
                .map(|(search_result, progress)| {
                    debug!(
                        request_uid = ?request_uid,
                        returns = nested_log!(&search_result, count:"hits"),
                        progress = nested_log!(&progress),
                        "Federated-search"
                    );
                    HttpResponse::Ok().json(search_result)
                }),
            None => document_retrieval.execute_multi(queries, index_scheduler, progress).await.map(
                |(search_results, progress_by_query)| {
                    let progress_trace: IndexMap<String, String> = progress_by_query
                        .into_iter()
                        .flat_map(|(query_index, progress)| {
                            progress.into_iter().map(move |(key, value)| {
                                ([query_index.as_str().to_string(), key].join(" -> "), value)
                            })
                        })
                        .collect();
                    debug!(
                        request_uid = ?request_uid,
                        returns = nested_log!(&search_results, count:"hits"),
                        progress = nested_log!(&progress_trace),
                        "Multi-search"
                    );
                    HttpResponse::Ok().json(SearchResults { results: search_results })
                },
            ),
        };

        if search_results.is_ok() {
            multi_aggregate.succeed();
        }

        permit.drop().await;
        analytics.publish(multi_aggregate, &req);

        let search_results = search_results.map_err(|(mut err, query_index)| {
            // Add the query index that failed as context for the error message.
            // We're doing it only here and not directly in the `WithIndex` trait so that the `with_index` function returns a different type
            // of result and we can benefit from static typing.
            if let Some(query_index) = query_index {
                err.message = format!("Inside `.queries[{query_index}]`: {}", err.message);
            }
            err
        })?;

        Ok(search_results)
    } else {
        legacy_multi_search_with_post(
            index_scheduler,
            search_queue,
            personalization_service,
            params,
            req,
            analytics,
        )
        .await
    }
}

pub async fn legacy_multi_search_with_post(
    index_scheduler: GuardedData<ActionPolicy<{ actions::SEARCH }>, Data<IndexScheduler>>,
    search_queue: Data<SearchQueue>,
    personalization_service: Data<PersonalizationService>,
    params: AwebJson<FederatedSearch, DeserrJsonError>,
    req: HttpRequest,
    analytics: web::Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    // Since we don't want to process half of the search requests and then get a permit refused
    // we're going to get one permit for the whole duration of the multi-search request.
    let progress = Progress::new(ProgressVerbosityMode::Info);
    let permit = search_queue.try_get_search_permit(&progress).await?;
    let request_uid = Uuid::now_v7();

    let federated_search = params.into_inner();

    let mut multi_aggregate = MultiSearchAggregator::from_federated_search(&federated_search);

    let FederatedSearch { mut queries, federation } = federated_search;

    debug!(
        request_uid = ?request_uid,
        federation = nested_log!(&federation),
        parameters = nested_log!(&queries),
        "Multi-search"
    );

    let features = index_scheduler.features();
    let network_partitioner = NetworkPartitioner::new(&index_scheduler);

    // regardless of federation, check authorization and apply search rules
    let (index_scheduler, auth_filter) = index_scheduler.into_inner();
    let auth = 'check_authorization: {
        for (query_index, federated_query) in queries.iter_mut().enumerate() {
            let index_uid = federated_query.index_uid.as_str();
            // Check index from API key
            if !auth_filter.is_index_authorized(index_uid) {
                break 'check_authorization Err(AuthenticationError::InvalidToken)
                    .with_index(query_index);
            }
            // Apply search rules from tenant token
            if let Some(search_rules) = auth_filter.get_index_search_rules(index_uid) {
                add_search_rules(&mut federated_query.filter, search_rules);
            }
        }
        Ok(())
    };

    auth.map_err(|(mut err, query_index)| {
        // Add the query index that failed as context for the error message.
        // We're doing it only here and not directly in the `WithIndex` trait so that the `with_index` function returns a different type
        // of result and we can benefit from static typing.
        err.message = format!("Inside `.queries[{query_index}]`: {}", err.message);
        err
    })?;

    // check remote header
    let is_proxy = req
        .headers()
        .get(PROXY_SEARCH_HEADER)
        .is_some_and(|value| value.as_bytes() == PROXY_SEARCH_HEADER_VALUE.as_bytes());

    let (hydration_cache, preprocessed_queries, remote_errors) = preprocess_filters(
        index_scheduler.clone(),
        &network_partitioner,
        queries,
        features,
        is_proxy,
        &progress,
        &auth_filter,
        Code::InvalidSearchFilter,
    )
    .await
    .map_err(|(mut err, query_index)| {
        // Add the query index that failed as context for the error message.
        // We're doing it only here and not directly in the `WithIndex` trait so that the `with_index` function returns a different type
        // of result and we can benefit from static typing.
        if let Some(query_index) = query_index {
            err.message = format!("Inside `.queries[{query_index}]`: {}", err.message);
        }
        err
    })?;

    let include_metadata = parse_include_metadata_header(&req);
    let response = match federation {
        Some(federation) => {
            let search_result = perform_federated_search(
                index_scheduler.clone(),
                &network_partitioner,
                preprocessed_queries,
                hydration_cache,
                remote_errors,
                federation,
                features,
                is_proxy,
                request_uid,
                include_metadata,
                ShowFederationInfo::Always,
                &personalization_service,
                &progress,
                &auth_filter,
            )
            .await;
            permit.drop().await;

            if search_result.is_ok() {
                multi_aggregate.succeed();
            }

            analytics.publish(multi_aggregate, &req);

            let search_result = search_result
                .map_err(|(mut err, query_index)| {
                    // Add the query index that failed as context for the error message.
                    // We're doing it only here and not directly in the `WithIndex` trait so that the `with_index` function returns a different type
                    // of result and we can benefit from static typing.
                    if let Some(query_index) = query_index {
                        err.message = format!("Inside `.queries[{query_index}]`: {}", err.message);
                    }
                    err
                })
                .map(|(search_result, _)| search_result);

            debug!(
                request_uid = ?request_uid,
                returns = nested_log!(&search_result, count:"hits"),
                progress = nested_log!(&progress.accumulated_durations()),
                "Federated-search"
            );

            HttpResponse::Ok().json(search_result?)
        }
        None => {
            // Explicitly expect a `(ResponseError, usize)` for the error type rather than `ResponseError` only,
            // so that `?` doesn't work if it doesn't use `with_index`, ensuring that it is not forgotten in case of code
            // changes.
            let search_results: Result<_, (ResponseError, usize)> = async {
                let mut search_results = Vec::with_capacity(preprocessed_queries.len());
                for (query_index, (index_uid, query, federation_options)) in preprocessed_queries
                    .into_iter()
                    .map(PreprocessedQuery::into_inner_preprocessed)
                    .map(SearchQueryWithIndex::into_index_query_federation)
                    .enumerate()
                {
                    if federation_options.is_some() {
                        return Err((
                            MeilisearchHttpError::FederationOptionsInNonFederatedRequest.into(),
                            query_index,
                        ));
                    }

                    let search_result = crate::routes::indexes::search::legacy_search(
                        query,
                        index_scheduler.clone(),
                        index_uid.clone(),
                        request_uid,
                        include_metadata,
                        &progress,
                        &auth_filter,
                        &personalization_service,
                        StatusCode::BAD_REQUEST,
                    )
                    .await
                    .with_index(query_index)?;

                    search_results.push(SearchResultWithIndex {
                        index_uid: index_uid.into_inner(),
                        result: search_result,
                    });
                }
                Ok(search_results)
            }
            .await;
            permit.drop().await;

            if search_results.is_ok() {
                multi_aggregate.succeed();
            }
            analytics.publish(multi_aggregate, &req);

            let search_results = search_results
                .map_err(|(mut err, query_index)| {
                    // Add the query index that failed as context for the error message.
                    // We're doing it only here and not directly in the `WithIndex` trait so that the `with_index` function returns a different type
                    // of result and we can benefit from static typing.
                    err.message = format!("Inside `.queries[{query_index}]`: {}", err.message);
                    err
                })
                .map(|results| SearchResults { results });

            debug!(
                request_uid = ?request_uid,
                returns = nested_log!(&search_results, count:"hits"),
                progress = nested_log!(&progress.accumulated_durations()),
                "Multi-search"
            );

            HttpResponse::Ok().json(search_results?)
        }
    };

    Ok(response)
}

/// Local `Result` extension trait to avoid `map_err` boilerplate.
trait WithIndex {
    type T;
    /// convert the error type inside of the `Result` to a `ResponseError`, and
    /// return a couple of it + the usize.
    fn with_index(self, index: usize) -> Result<Self::T, (ResponseError, usize)>;
}

impl<T, E: Into<ResponseError>> WithIndex for Result<T, E> {
    type T = T;
    fn with_index(self, index: usize) -> Result<T, (ResponseError, usize)> {
        self.map_err(|err| (err.into(), index))
    }
}
