use std::collections::{BTreeMap, BinaryHeap, HashSet, VecDeque};

use actix_web::web::Data;
use actix_web::{web, HttpRequest, HttpResponse};
use deserr::actix_web::AwebJson;
use index_scheduler::{IndexScheduler, RoFeatures};
use itertools::Itertools as _;
use meilisearch_auth::AuthFilter;
use meilisearch_types::deserr::DeserrJsonError;
use meilisearch_types::error::ResponseError;
use meilisearch_types::error::{deserr_codes::*, Code};
use meilisearch_types::index_uid::IndexUid;
use meilisearch_types::locales::Locale;
use meilisearch_types::milli::progress::Progress;
use meilisearch_types::milli::{
    serialize_index_filter_to_filter_string, FacetValueHit, IndexFilter, OrderBy,
};
use serde_json::Value;
use tracing::debug;

use crate::analytics::{Aggregate, Analytics};
use crate::documents_retrieval::{preprocess_filters, RemoteErrors};
use crate::extractors::authentication::policies::*;
use crate::extractors::authentication::GuardedData;
use crate::routes::indexes::search::search_kind;
use crate::search::federated::types::{PreprocessableQuery, PreprocessedQuery};
use crate::search::federated::NetworkPartitioner;
use crate::search::proxy::{json_proxy, ProxySearchError, ProxySearchParams};
use crate::search::{
    add_search_rules, intersect_index_filters, perform_facet_search, prepare_search,
    union_index_filters, FacetSearchResult, HybridQuery, MatchingStrategy, NetworkableQuery,
    RankingScoreThreshold, SearchQuery, DEFAULT_CROP_LENGTH, DEFAULT_CROP_MARKER,
    DEFAULT_HIGHLIGHT_POST_TAG, DEFAULT_HIGHLIGHT_PRE_TAG, DEFAULT_SEARCH_LIMIT,
    DEFAULT_SEARCH_OFFSET,
};
use crate::search_queue::SearchQueue;

#[routes::routes(
    routes(""=>post(search)),
    tag = "Facet Search",
    tags(
        (
            name = "Facet Search",
            description = "The `/facet-search` route allows you to search for facet values within a given facet attribute.\n\nFacet search supports prefix search and typo tolerance. Results are sorted lexicographically in ascending order by default. You can configure sort order using the `sortFacetValuesBy` property of the faceting index settings.\n\n**Note:** Facet search does not support multi-word queries. Only the first word of `facetQuery` is considered. For example, searching for `Jane` returns `Jane Austen`, but searching for `Austen` does not.\n\n**Note:** Meilisearch does not support facet search on numeric values. Convert numeric facets to strings to make them searchable.\n\n**Prerequisite:** The `facetName` attribute must be in the index's `filterableAttributes` list before facet search can be used.",
        ),
    ),
)]
pub struct FacetSearchApi;

/// Request body for searching facet values
#[routes::request(
    // **Important**:  ignore search parameters sent by user
    allow_unknown_fields,
    proxied
)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FacetSearchQuery {
    /// Query string to search for matching facet values. If not specified, Meilisearch returns all facet values for the `facetName`, limited to 100 results. Note: only the first word is used for matching.
    #[request(default, error = DeserrJsonError<InvalidFacetSearchQuery>)]
    pub facet_query: Option<String>,
    /// Name of the facet attribute to search. Must be present in the index's `filterableAttributes` list.
    #[request(required, error = DeserrJsonError<InvalidFacetSearchFacetName>, missing_field_error = DeserrJsonError::missing_facet_search_facet_name)]
    pub facet_name: String,
    /// Query string to filter the underlying documents before computing facet values. This affects which facet values appear and their counts, but does not filter the facet values themselves.
    #[request(default, error = DeserrJsonError<InvalidSearchQ>)]
    pub q: Option<String>,
    /// Custom query vector for semantic search
    #[request(default, error = DeserrJsonError<InvalidSearchVector>)]
    pub vector: Option<Vec<f32>>,
    /// Multimodal content for AI-powered search
    ///
    /// Requires the `multimodal` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
    #[request(default, error = DeserrJsonError<InvalidSearchMedia>)]
    pub media: Option<Value>,
    /// Hybrid search configuration that combines keyword search with semantic
    /// (vector) search. Set `semanticRatio` to balance between keyword
    /// matching (0.0) and semantic similarity (1.0). Requires an embedder to
    /// be configured in the index settings.
    #[request(default, error = DeserrJsonError<InvalidSearchHybridQuery>)]
    pub hybrid: Option<HybridQuery>,
    /// Filter expression to restrict which documents are considered when computing facet values. Attributes must be in `filterableAttributes` before they can be used in filters.
    ///
    /// Some filters require an experimental feature: `CONTAINS` requires `containsFilter`, filters on a foreign index require `foreignKeys`, `_shard` requires `network`, and `_vectors` requires `multimodal`. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
    #[request(default, error = DeserrJsonError<InvalidSearchFilter>)]
    pub filter: Option<Value>,
    /// Strategy used to match query terms
    #[request(default, error = DeserrJsonError<InvalidSearchMatchingStrategy>)]
    pub matching_strategy: MatchingStrategy,
    /// Restrict search to specified attributes
    #[request(default, error = DeserrJsonError<InvalidSearchAttributesToSearchOn>)]
    pub attributes_to_search_on: Option<Vec<String>>,
    /// Minimum ranking score threshold (0.0 to 1.0) that documents must
    /// achieve to be considered when computing facet counts. Documents with
    /// scores below this threshold are excluded from facet value counts.
    #[request(default, error = DeserrJsonError<InvalidSearchRankingScoreThreshold>, schema_type = Option<f64>)]
    pub ranking_score_threshold: Option<RankingScoreThreshold>,
    /// Languages to use for query processing
    #[request(default, error = DeserrJsonError<InvalidSearchLocales>, default)]
    pub locales: Option<Vec<Locale>>,
    /// Return exhaustive facet count instead of an estimate
    #[request(default, error = DeserrJsonError<InvalidFacetSearchExhaustiveFacetCount>, default)]
    pub exhaustive_facet_count: Option<bool>,
    /// When `true`, runs the query on the whole network (all shards covered exactly once).
    ///
    /// When `false`, the query runs locally.
    ///
    /// When omitted or `null`, the default value depends on whether the sharding is enabled for the instance:
    ///
    /// - If the instance has sharding enabled (has a leader), defaults to `true`.
    /// - Otherwise defaults to `false`.
    ///
    /// It also requires the `network` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
    ///
    /// Values: `true` = use the whole network; `false` = local, default = see above.
    ///
    /// When using the network, the index must exist with compatible settings on all remotes.
    #[request(default, error = DeserrJsonError<InvalidSearchUseNetwork>)]
    pub use_network: Option<bool>,
}

impl NetworkableQuery for (IndexUid, FacetSearchQuery) {
    fn use_network_field(&mut self) -> &mut Option<bool> {
        &mut self.1.use_network
    }

    fn has_remote(&self) -> bool {
        false
    }
}

impl PreprocessableQuery for (IndexUid, FacetSearchQuery) {
    fn index_uid(&self) -> &IndexUid {
        &self.0
    }

    fn filter_field(&mut self) -> &mut Option<Value> {
        &mut self.1.filter
    }
}

#[derive(Default)]
pub struct FacetSearchAggregator {
    // requests
    total_received: usize,
    total_succeeded: usize,
    time_spent: BinaryHeap<usize>,

    // The set of all facetNames that were used
    facet_names: HashSet<String>,

    // As there been any other parameter than the facetName or facetQuery ones?
    additional_search_parameters_provided: bool,
}

impl FacetSearchAggregator {
    #[allow(clippy::field_reassign_with_default)]
    pub fn from_query(query: &FacetSearchQuery) -> Self {
        let FacetSearchQuery {
            facet_query: _,
            facet_name,
            vector,
            q,
            media,
            filter,
            matching_strategy,
            attributes_to_search_on,
            hybrid,
            ranking_score_threshold,
            locales,
            exhaustive_facet_count,
            use_network,
        } = query;

        Self {
            total_received: 1,
            facet_names: Some(facet_name.clone()).into_iter().collect(),
            additional_search_parameters_provided: q.is_some()
                || vector.is_some()
                || media.is_some()
                || filter.is_some()
                || *matching_strategy != MatchingStrategy::default()
                || attributes_to_search_on.is_some()
                || hybrid.is_some()
                || ranking_score_threshold.is_some()
                || locales.is_some()
                || exhaustive_facet_count.is_some()
                || use_network.is_some(),
            ..Default::default()
        }
    }

    pub fn succeed(&mut self, result: &FacetSearchResult) {
        let FacetSearchResult {
            facet_hits: _,
            facet_query: _,
            processing_time_ms,
            remote_errors: _,
        } = result;
        self.total_succeeded = 1;
        self.time_spent.push(*processing_time_ms as usize);
    }
}

impl Aggregate for FacetSearchAggregator {
    fn event_name(&self) -> &'static str {
        "Facet Searched POST"
    }

    fn aggregate(mut self: Box<Self>, new: Box<Self>) -> Box<Self> {
        for time in new.time_spent {
            self.time_spent.push(time);
        }

        Box::new(Self {
            total_received: self.total_received.saturating_add(new.total_received),
            total_succeeded: self.total_succeeded.saturating_add(new.total_succeeded),
            time_spent: self.time_spent,
            facet_names: self.facet_names.union(&new.facet_names).cloned().collect(),
            additional_search_parameters_provided: self.additional_search_parameters_provided
                | new.additional_search_parameters_provided,
        })
    }

    fn into_event(self: Box<Self>) -> serde_json::Value {
        let Self {
            total_received,
            total_succeeded,
            time_spent,
            facet_names,
            additional_search_parameters_provided,
        } = *self;
        // the index of the 99th percentage of value
        let percentile_99th = 0.99 * (total_succeeded as f64 - 1.) + 1.;
        // we get all the values in a sorted manner
        let time_spent = time_spent.into_sorted_vec();
        // We are only interested by the slowest value of the 99th fastest results
        let time_spent = time_spent.get(percentile_99th as usize);

        serde_json::json!({
            "requests": {
                "99th_response_time":  time_spent.map(|t| format!("{:.2}", t)),
                "total_succeeded": total_succeeded,
                "total_failed": total_received.saturating_sub(total_succeeded), // just to be sure we never panics
                "total_received": total_received,
            },
            "facets": {
                "total_distinct_facet_count": facet_names.len(),
                "additional_search_parameters_provided": additional_search_parameters_provided,
            },
        })
    }
}

/// Search for facet values
///
/// Search for facet values matching a query within a given facet attribute. Use this to build
/// autocomplete or dropdown UIs for facet filters.
///
///
/// **Prerequisite:** The `facetName` attribute must be in the index's `filterableAttributes` list.
/// Facet search will not work without this configuration.
///
///
/// **Note:** Facet search only considers the first word of `facetQuery`. Searching for `Jane`
/// returns `Jane Austen`, but searching for `Austen` does not.
///
///
/// **Note:** Numeric facet values are not searchable. Convert numbers to strings if you need
/// to search them as facets.
#[routes::path(
    security(("Bearer" = ["search", "*"])),
    params(("index_uid" = String, example = "movies", description = "Unique identifier of the index.", nullable = false)),
    request_body = FacetSearchQuery,
    responses(
        (status = 200, description = "Facet values matching the query are returned.", body = FacetSearchResult, content_type = "application/json", example = json!(
            {
              "facetHits": [
                {
                  "value": "action",
                  "count": 273
                },
                {
                  "value": "animated",
                  "count": 15
                }
              ],
              "facetQuery": "ac",
              "processingTimeMs": 0
            }
        )),
        (status = 404, description = "Index not found.", body = ResponseError, content_type = "application/json", example = json!(
            {
                "message": "Index `movies` not found.",
                "code": "index_not_found",
                "type": "invalid_request",
                "link": "https://docs.meilisearch.com/errors#index_not_found"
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
pub async fn search(
    index_scheduler: GuardedData<ActionPolicy<{ actions::SEARCH }>, Data<IndexScheduler>>,
    search_queue: Data<SearchQueue>,
    index_uid: web::Path<String>,
    params: AwebJson<FacetSearchQuery, DeserrJsonError>,
    req: HttpRequest,
    analytics: web::Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    // Progress is not used, we use the quiet progress to avoid logging any steps.
    let progress = Progress::quiet();
    let index_uid = IndexUid::try_from(index_uid.into_inner())?;

    let before_search = time::OffsetDateTime::now_utc();

    let permit = search_queue.try_get_search_permit(&progress).await?;

    let mut query = params.into_inner();
    debug!(parameters = ?query, "Facet search");

    // Tenant token search_rules.
    // NOTE: must be applied **BEFORE** proxying the query so that the tenant token sent to the original machine is taken into account
    let (index_scheduler, auth_filter) = index_scheduler.into_inner();
    if let Some(search_rules) = auth_filter.get_index_search_rules(&index_uid) {
        add_search_rules(&mut query.filter, search_rules);
    }

    let mut aggregate = FacetSearchAggregator::from_query(&query);
    let features = index_scheduler.features();
    let network_partitioner = NetworkPartitioner::new(&index_scheduler);

    let queries = vec![(index_uid.clone(), query)];
    let (_, mut queries, remote_errors) = preprocess_filters(
        index_scheduler.clone(),
        &network_partitioner,
        queries,
        features,
        false,
        &progress,
        &auth_filter,
        Code::InvalidSearchFilter,
    )
    .await
    .map_err(|(err, _)| err)?;
    // we only have one query, so we can pop it
    let mut query = queries.pop().unwrap();

    let search_result = if query.must_use_network(&network_partitioner, &features)? {
        search_federated(
            index_scheduler.clone(),
            query,
            remote_errors,
            index_uid,
            before_search,
            progress,
            auth_filter,
            features,
            &network_partitioner,
        )
        .await
    } else {
        search_local(index_scheduler.clone(), query, before_search, progress, auth_filter, features)
            .await
            .map(|(results, _)| results)
    };

    permit.drop().await;

    if let Ok(ref search_result) = search_result {
        aggregate.succeed(search_result);
    }
    analytics.publish(aggregate, &req);

    let search_result = search_result?;

    debug!(returns = ?search_result, "Facet search");
    Ok(HttpResponse::Ok().json(search_result))
}

#[allow(clippy::too_many_arguments)]
async fn search_federated(
    index_scheduler: Data<IndexScheduler>,
    query: PreprocessedQuery<(IndexUid, FacetSearchQuery)>,
    mut remote_errors: RemoteErrors,
    index_uid: IndexUid,
    before_search: time::OffsetDateTime,
    progress: Progress,
    auth_filter: AuthFilter,
    features: RoFeatures,
    network_partitioner: &NetworkPartitioner,
) -> Result<FacetSearchResult, ResponseError> {
    let params =
        ProxySearchParams::new_with_deadline_from_env(index_scheduler.web_client().clone());

    let (local_queries, remote_queries): (Vec<_>, Vec<_>) =
        network_partitioner.to_partition(&query)?.partition(
            // true is left, false is right
            |(remote, _)| Some(remote.as_str()) == network_partitioner.local(),
        );

    let mut results: Vec<FacetSearchResult> = Vec::with_capacity(remote_queries.len() + 1);

    let mut errors: BTreeMap<String, ResponseError> = BTreeMap::new();

    const MAX_IN_FLIGHT_REQUESTS: usize = 40;
    let mut in_flight_requests = VecDeque::with_capacity(MAX_IN_FLIGHT_REQUESTS);

    let PreprocessedQuery { query: (_, mut query), filter: original_filter } = query;

    for (remote_name, shard_filter) in remote_queries {
        let Some(remote) = network_partitioner.get_remote(&remote_name) else {
            errors.insert(
                remote_name.clone(),
                ProxySearchError::UnknownRemote { remote: remote_name }.as_response_error(),
            );
            continue;
        };

        let path_and_query = match meilisearch_types::network::route::facet_search_path(&index_uid)
        {
            Ok(path_and_query) => path_and_query,
            Err(err) => {
                errors.insert(
                    remote_name,
                    ProxySearchError::InvalidRemoteUrl { cause: err.to_string() }
                        .as_response_error(),
                );
                continue;
            }
        };

        // manually serialize the filter to a string due to the special case of facet-search
        let fused_filter = intersect_index_filters(original_filter.clone(), shard_filter);
        query.filter = fused_filter
            .and_then(|f| serialize_index_filter_to_filter_string(&f).ok())
            .map(serde_json::Value::String);

        let request = match json_proxy(
            path_and_query,
            http_client::reqwest::Method::POST,
            remote,
            &query,
            &params,
            false, // no metadata on facet-search
        ) {
            Ok(request) => request,
            Err(err) => {
                errors.insert(remote_name, err.as_response_error());
                continue;
            }
        };

        if in_flight_requests.len() == MAX_IN_FLIGHT_REQUESTS {
            // unwrap: MAX_IN_FLIGHT_REQUESTS > 0
            let task: tokio::task::JoinHandle<(
                Result<FacetSearchResult, ProxySearchError>,
                String,
            )> = in_flight_requests.pop_front().unwrap();
            match task.await.unwrap() {
                (Ok(result), _) => results.push(result),
                (Err(err), remote_name) => {
                    errors.insert(remote_name, err.as_response_error());
                    continue;
                }
            }
        }
        in_flight_requests.push_back(tokio::spawn(async move { (request.await, remote_name) }));
    }

    let query = PreprocessedQuery { query: (index_uid, query), filter: original_filter };
    let (mut local_results, order) = search_multi_local(
        local_queries,
        index_scheduler,
        query,
        before_search,
        progress,
        auth_filter,
        features,
    )
    .await?;

    for task in in_flight_requests {
        match task.await.unwrap() {
            (Ok(result), _) => results.push(result),
            (Err(err), remote_name) => {
                remote_errors.insert(remote_name, err.as_response_error());
            }
        }
    }

    let facet_query = local_results.facet_query.take();
    let processing_time_ms = local_results.processing_time_ms;
    results.push(local_results);

    let facet_hits = match order {
        OrderBy::Lexicographic => lexicographic_merge(results),
        OrderBy::Count | OrderBy::SampledCount => count_merge(results),
    };

    Ok(FacetSearchResult {
        facet_hits,
        facet_query,
        processing_time_ms,
        remote_errors: Some(remote_errors),
    })
}

fn count_merge(mut results: Vec<FacetSearchResult>) -> Vec<FacetValueHit> {
    // sort lexicographically so we can merge results, then sort again by the new hit count
    results
        .iter_mut()
        .for_each(|v| v.facet_hits.sort_unstable_by(|left, right| left.value.cmp(&right.value)));
    let mut hits = lexicographic_merge(results);
    hits.sort_unstable_by_key(|hit| std::cmp::Reverse(hit.count));
    hits
}

// Precondition: all `FacetSearchResult::facet_hits` in `results` are sorted lexicographically
fn lexicographic_merge(results: Vec<FacetSearchResult>) -> Vec<FacetValueHit> {
    itertools::kmerge_by(
        results.into_iter().map(|results| results.facet_hits.into_iter()),
        |left: &FacetValueHit, right: &FacetValueHit| left.value <= right.value,
    )
    .coalesce(|left, right| {
        if left.value == right.value {
            Ok(FacetValueHit { value: right.value, count: left.count + right.count })
        } else {
            Err((left, right))
        }
    })
    .collect()
}

async fn search_multi_local(
    local_queries: Vec<(String, Option<IndexFilter>)>,
    index_scheduler: Data<IndexScheduler>,
    mut query: PreprocessedQuery<(IndexUid, FacetSearchQuery)>,
    before_search: time::OffsetDateTime,
    progress: Progress,
    auth_filter: AuthFilter,
    features: RoFeatures,
) -> Result<(FacetSearchResult, OrderBy), ResponseError> {
    // we need to fuse the shard filters from the local queries into the query
    // inner array is OR, which is what we want
    let shard_filters =
        local_queries.into_iter().map(|(_, filter)| filter).reduce(union_index_filters).flatten();

    query.filter = intersect_index_filters(query.filter.take(), shard_filters);

    search_local(index_scheduler, query, before_search, progress, auth_filter, features).await
}

async fn search_local(
    index_scheduler: Data<IndexScheduler>,
    query: PreprocessedQuery<(IndexUid, FacetSearchQuery)>,
    before_search: time::OffsetDateTime,
    progress: Progress,
    auth_filter: AuthFilter,
    features: RoFeatures,
) -> Result<(FacetSearchResult, OrderBy), ResponseError> {
    let PreprocessedQuery { query: (index_uid, query), filter } = query;
    let facet_name = query.facet_name.clone();
    let facet_query = query.facet_query.clone();
    let locales = query.locales.clone().map(|l| l.into_iter().map(Into::into).collect());
    let search_query = SearchQuery::from(query);

    let progress_clone = progress.clone();
    let search_result = tokio::task::spawn_blocking(move || {
        let index = index_scheduler.user_index(&index_uid, &auth_filter)?;
        let rtxn = index.read_txn()?;
        let deadline = index.search_deadline(&rtxn)?;
        let fields_ids_map = index.fields_ids_map(&rtxn)?;
        let search_kind =
            search_kind(&search_query, &index_scheduler, index_uid.to_string(), &index)?;

        let (search, _, _, _) = prepare_search(
            &index,
            &rtxn,
            &fields_ids_map,
            index_uid.as_str(),
            before_search,
            &search_query,
            filter,
            &search_kind,
            deadline,
            features,
            &progress_clone,
        )?;

        perform_facet_search(
            &index,
            &rtxn,
            &fields_ids_map,
            search,
            facet_query,
            facet_name,
            search_kind,
            locales,
        )
    })
    .await;
    search_result?
}

impl From<FacetSearchQuery> for SearchQuery {
    fn from(value: FacetSearchQuery) -> Self {
        let FacetSearchQuery {
            facet_query: _,
            facet_name: _,
            q,
            vector,
            media,
            filter,
            matching_strategy,
            attributes_to_search_on,
            hybrid,
            ranking_score_threshold,
            locales,
            exhaustive_facet_count,
            use_network,
        } = value;

        // If exhaustive_facet_count is true, we need to set the page to 0
        // because the facet search is not exhaustive by default.
        let page = if exhaustive_facet_count.is_some_and(|exhaustive| exhaustive) {
            // setting the page to 0 will force the search to be exhaustive when computing the number of hits,
            // but it will skip the bucket sort saving time.
            Some(0)
        } else {
            None
        };

        SearchQuery {
            q,
            media,
            offset: DEFAULT_SEARCH_OFFSET(),
            limit: DEFAULT_SEARCH_LIMIT(),
            page,
            hits_per_page: None,
            attributes_to_retrieve: None,
            retrieve_vectors: false,
            attributes_to_crop: None,
            crop_length: DEFAULT_CROP_LENGTH(),
            attributes_to_highlight: None,
            show_matches_position: false,
            show_ranking_score: false,
            show_ranking_score_details: false,
            show_performance_details: false,
            filter,
            sort: None,
            distinct: None,
            facets: None,
            highlight_pre_tag: DEFAULT_HIGHLIGHT_PRE_TAG(),
            highlight_post_tag: DEFAULT_HIGHLIGHT_POST_TAG(),
            crop_marker: DEFAULT_CROP_MARKER(),
            matching_strategy,
            vector,
            attributes_to_search_on,
            hybrid,
            ranking_score_threshold,
            locales,
            personalize: None,
            use_network,
            inline_rule: None,
        }
    }
}
