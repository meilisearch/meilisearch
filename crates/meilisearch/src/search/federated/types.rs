use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::fmt;
use std::vec::Vec;

use indexmap::IndexMap;
use meilisearch_types::deserr::DeserrJsonError;
use meilisearch_types::error::deserr_codes::{
    InvalidMultiSearchFacetsByIndex, InvalidMultiSearchMaxValuesPerFacet,
    InvalidMultiSearchMergeFacets, InvalidMultiSearchQueryPosition, InvalidMultiSearchRemote,
    InvalidMultiSearchWeight, InvalidSearchDistinct, InvalidSearchHitsPerPage, InvalidSearchLimit,
    InvalidSearchOffset, InvalidSearchPage, InvalidSearchPersonalize,
    InvalidSearchShowPerformanceDetails,
};
use meilisearch_types::error::ResponseError;
use meilisearch_types::index_uid::IndexUid;
use meilisearch_types::milli::order_by_map::OrderByMap;
use meilisearch_types::milli::{
    serialize_index_filter_to_filter_string, AttributePatterns, IndexFilter, OrderBy,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;
use uuid::Uuid;

use super::super::{ComputedFacets, FacetStats, HitsInfo, SearchHit, SearchQueryWithIndex};
use crate::milli::vector::Embedding;
use crate::search::{NetworkableQuery, Personalize, SearchMetadata, SearchResult};

pub const DEFAULT_FEDERATED_WEIGHT: f64 = 1.0;

// fields in the response
pub const FEDERATION_HIT: &str = "_federation";
pub const INDEX_UID: &str = "indexUid";
pub const QUERIES_POSITION: &str = "queriesPosition";
pub const WEIGHTED_RANKING_SCORE: &str = "weightedRankingScore";
pub const WEIGHTED_SCORE_VALUES: &str = "weightedScoreValues";
pub const PINNED_POSITION: &str = "pinnedPosition";
pub const PINNED_PRECEDENCE: &str = "pinnedPrecedence";
pub const FEDERATION_REMOTE: &str = "remote";
pub const FEDERATION_EXTRA_DOCUMENT: &str = "extra_document";
pub const FEDERATION_EXTERNAL_DOCUMENT_ID: &str = "id";

/// Options for federated multi-search queries
#[routes::request(proxied)]
#[derive(Debug, Default, Clone, PartialEq)]
pub struct FederationOptions {
    /// A multiplicative factor applied to the ranking score for hits from this query.
    ///
    /// Values less than 1.0 make hits from this query less likely to appear in final results; values greater than 1.0 make them more likely.
    ///
    /// Must be a positive number.
    ///
    ///
    /// Default: `1.0`.
    #[request(default, error = DeserrJsonError<InvalidMultiSearchWeight>, schema_type = f64)]
    pub weight: Weight,

    /// Remote server to send this query to
    ///
    /// Requires the `network` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
    #[request(default, error = DeserrJsonError<InvalidMultiSearchRemote>)]
    pub remote: Option<String>,

    /// Position of this query in the list of queries
    ///
    /// Requires the `network` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
    #[request(default, error = DeserrJsonError<InvalidMultiSearchQueryPosition>)]
    pub query_position: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, deserr::Deserr)]
#[deserr(try_from(f64) = TryFrom::try_from -> InvalidMultiSearchWeight)]
pub struct Weight(f64);

impl Default for Weight {
    fn default() -> Self {
        Weight(DEFAULT_FEDERATED_WEIGHT)
    }
}

impl std::convert::TryFrom<f64> for Weight {
    type Error = InvalidMultiSearchWeight;

    fn try_from(f: f64) -> Result<Self, Self::Error> {
        if f < 0.0 {
            Err(InvalidMultiSearchWeight)
        } else {
            Ok(Weight(f))
        }
    }
}

impl std::ops::Deref for Weight {
    type Target = f64;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Configuration for federated multi-search
#[routes::request(proxied)]
#[derive(Debug, Clone)]
pub struct Federation {
    /// Maximum number of results to return across all queries
    #[request(default = super::super::DEFAULT_SEARCH_LIMIT(), error = DeserrJsonError<InvalidSearchLimit>)]
    pub limit: usize,
    /// Number of results to skip
    #[request(default = super::super::DEFAULT_SEARCH_OFFSET(), error = DeserrJsonError<InvalidSearchOffset>)]
    pub offset: usize,
    #[request(default, error = DeserrJsonError<InvalidSearchPage>, skip_serializing_if = "Option::is_none")]
    pub page: Option<usize>,
    #[request(default, error = DeserrJsonError<InvalidSearchHitsPerPage>, skip_serializing_if = "Option::is_none")]
    pub hits_per_page: Option<usize>,
    /// Facets to retrieve per index
    // We hide the fact that it's possible to define facets as null because utoipa::Schema doesn't support BTreeMap<_, Option<_>>.
    #[request(default, schema_type = BTreeMap<IndexUid, AttributePatterns>, error = DeserrJsonError<InvalidMultiSearchFacetsByIndex>)]
    pub facets_by_index: BTreeMap<IndexUid, Option<AttributePatterns>>,
    /// Options for merging facets from multiple indexes
    #[request(default, error = DeserrJsonError<InvalidMultiSearchMergeFacets>, skip_serializing_if = "Option::is_none")]
    pub merge_facets: Option<MergeFacets>,

    /// Restrict search to documents with unique values of the specified attribute across all queries.
    ///
    /// 1. This applies across all queries in the request, regardless of index or remote of origin.
    /// 2. This overrides the index-level distinct attribute.
    /// 3. This requires that the passed field can be set as distinct in all the participating indexes.
    #[request(default, error = DeserrJsonError<InvalidSearchDistinct>, skip_serializing_if = "Option::is_none")]
    pub distinct: Option<String>,

    /// Whether to include performance details in the response
    #[request(default, error = DeserrJsonError<InvalidSearchShowPerformanceDetails>)]
    pub show_performance_details: bool,

    /// Personalize search results
    #[request(default, error = DeserrJsonError<InvalidSearchPersonalize>, skip_serializing_if = "Option::is_none")]
    pub personalize: Option<Personalize>,
}

impl Default for Federation {
    fn default() -> Self {
        Self {
            limit: super::super::DEFAULT_SEARCH_LIMIT(),
            offset: super::super::DEFAULT_SEARCH_OFFSET(),
            page: Default::default(),
            hits_per_page: Default::default(),
            facets_by_index: Default::default(),
            merge_facets: Default::default(),
            distinct: Default::default(),
            show_performance_details: Default::default(),
            personalize: Default::default(),
        }
    }
}

impl Federation {
    pub fn is_exhaustive(&self) -> bool {
        self.page.is_some() || self.hits_per_page.is_some()
    }
}

/// Options for merging facets from multiple indexes in federated search.
/// When multiple indexes are queried, this controls how their facet values
/// are combined into a single facet distribution.
#[routes::request(proxied, override_error = DeserrJsonError<InvalidMultiSearchMergeFacets>)]
#[derive(Copy, Clone, Debug, Default)]
pub struct MergeFacets {
    /// The maximum number of facet values to return for each facet after
    /// merging. Values from all indexes are combined and sorted before
    /// truncation. If not specified, uses the default limit from the index
    /// settings.
    #[request(default, error = DeserrJsonError<InvalidMultiSearchMaxValuesPerFacet>)]
    pub max_values_per_facet: Option<usize>,
}

/// Request body for federated multi-search across multiple indexes. This
/// allows you to execute multiple search queries in a single request and
/// optionally combine their results into a unified response. Use this for
/// cross-index search scenarios or to reduce network round-trips.
#[routes::request(proxied)]
#[derive(Debug)]
pub struct FederatedSearch {
    /// An array of search queries to execute. Each query can target a
    /// different index and have its own parameters. When `federation` is
    /// `null`, results are returned separately for each query. When
    /// `federation` is set, results are merged.
    ///
    /// Each query object must include `indexUid` to specify which index to search.
    #[request(required)]
    pub queries: Vec<SearchQueryWithIndex>,
    /// Configuration for combining results from multiple queries into a
    /// single response. When set, results are merged and ranked together.
    /// When `null`, each query's results are returned separately in an
    /// array.
    #[request(default)]
    pub federation: Option<Federation>,
}

/// Response from a federated multi-search query
#[derive(Serialize, Deserialize, Clone, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(rename_all = "camelCase")]
pub struct FederatedSearchResult {
    /// Combined search results from all queries
    pub hits: Vec<SearchHit>,

    /// List of vectors per query, if `retrieveVectors` is set to `true`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_vectors: Option<BTreeMap<usize, Embedding>>,
    /// Total processing time in milliseconds
    pub processing_time_ms: u128,
    /// Pagination information
    #[serde(flatten)]
    pub hits_info: HitsInfo,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<BTreeMap<String, BTreeMap<String, u64>>>)]
    pub facet_distribution: Option<BTreeMap<String, IndexMap<String, u64>>>,
    /// Merged facet statistics across all indexes
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facet_stats: Option<BTreeMap<String, FacetStats>>,
    /// Facets grouped by index
    #[serde(default, skip_serializing_if = "FederatedFacets::is_empty")]
    pub facets_by_index: FederatedFacets,
    /// Unique identifier for the request
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_uid: Option<Uuid>,
    /// Metadata for each query
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Vec<SearchMetadata>>,

    /// Errors from remote servers
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_errors: Option<BTreeMap<String, ResponseError>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_hit_count: Option<u32>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Value>)]
    pub performance_details: Option<IndexMap<String, String>>,

    // These fields are only used for analytics purposes
    #[serde(skip)]
    pub degraded: bool,
    #[serde(skip)]
    pub used_negative_operator: bool,
}

impl FederatedSearchResult {
    pub fn into_search_result(self, query: String, index_uid: &str) -> SearchResult {
        let Self {
            hits,
            query_vectors,
            processing_time_ms,
            hits_info,
            mut facet_distribution,
            mut facet_stats,
            facets_by_index,
            request_uid,
            metadata,
            remote_errors,
            semantic_hit_count,
            degraded,
            used_negative_operator,
            performance_details,
        } = self;
        let query_vector =
            query_vectors.and_then(|mut query_vectors| query_vectors.pop_last().map(|(_, v)| v));
        let metadata = metadata.and_then(|mut metadata| metadata.pop());
        let FederatedFacets(mut facets) = facets_by_index;
        if let Some(ComputedFacets { mut distribution, mut stats }) = facets.remove(index_uid) {
            let facet_distribution = facet_distribution.get_or_insert_default();
            facet_distribution.append(&mut distribution);
            let facet_stats = facet_stats.get_or_insert_default();
            facet_stats.append(&mut stats);
        }
        SearchResult {
            hits,
            query,
            query_vector,
            processing_time_ms,
            hits_info,
            facet_distribution,
            facet_stats,
            request_uid,
            metadata,
            remote_errors,
            semantic_hit_count,
            degraded,
            used_negative_operator,
            performance_details,
        }
    }
}

impl fmt::Debug for FederatedSearchResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let FederatedSearchResult {
            hits,
            processing_time_ms,
            hits_info,
            query_vectors,
            semantic_hit_count,
            degraded,
            used_negative_operator,
            facet_distribution,
            facet_stats,
            facets_by_index,
            remote_errors,
            request_uid,
            metadata,
            performance_details: _, // not part of the debug output because it's an Option and is always displayed in a dedicated log.
        } = self;

        let mut debug = f.debug_struct("SearchResult");
        // The most important thing when looking at a search result is the time it took to process
        debug.field("processing_time_ms", &processing_time_ms);
        debug.field("hits", &format!("[{} hits returned]", hits.len()));
        debug.field("hits_info", &hits_info);
        if let Some(query_vectors) = query_vectors {
            let known = query_vectors.len();
            debug.field("query_vectors", &format!("[{known} known vectors]"));
        }
        if *used_negative_operator {
            debug.field("used_negative_operator", used_negative_operator);
        }
        if *degraded {
            debug.field("degraded", degraded);
        }
        if let Some(facet_distribution) = facet_distribution {
            debug.field("facet_distribution", &facet_distribution);
        }
        if let Some(facet_stats) = facet_stats {
            debug.field("facet_stats", &facet_stats);
        }
        if let Some(semantic_hit_count) = semantic_hit_count {
            debug.field("semantic_hit_count", &semantic_hit_count);
        }
        if !facets_by_index.is_empty() {
            debug.field("facets_by_index", &facets_by_index);
        }
        if let Some(remote_errors) = remote_errors {
            debug.field("remote_errors", &remote_errors);
        }
        if let Some(request_uid) = request_uid {
            debug.field("request_uid", &request_uid);
        }
        if let Some(metadata) = metadata {
            debug.field("metadata", &metadata);
        }

        debug.finish()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct FederatedFacets(pub BTreeMap<String, ComputedFacets>);

impl FederatedFacets {
    pub fn insert(&mut self, index: String, facets: Option<ComputedFacets>) {
        if let Some(facets) = facets {
            self.0.insert(index, facets);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn merge(
        self,
        MergeFacets { max_values_per_facet }: MergeFacets,
        facet_order: BTreeMap<String, (String, OrderBy)>,
    ) -> Option<ComputedFacets> {
        if self.is_empty() {
            return None;
        }

        let mut distribution: BTreeMap<String, _> = Default::default();
        let mut stats: BTreeMap<String, FacetStats> = Default::default();

        for facets_by_index in self.0.into_values() {
            for (facet, index_distribution) in facets_by_index.distribution {
                match distribution.entry(facet) {
                    Entry::Vacant(entry) => {
                        entry.insert(index_distribution);
                    }
                    Entry::Occupied(mut entry) => {
                        let distribution = entry.get_mut();

                        for (value, index_count) in index_distribution {
                            distribution
                                .entry(value)
                                .and_modify(|count| *count += index_count)
                                .or_insert(index_count);
                        }
                    }
                }
            }

            for (facet, index_stats) in facets_by_index.stats {
                match stats.entry(facet) {
                    Entry::Vacant(entry) => {
                        entry.insert(index_stats);
                    }
                    Entry::Occupied(mut entry) => {
                        let stats = entry.get_mut();

                        stats.min = f64::min(stats.min, index_stats.min);
                        stats.max = f64::max(stats.max, index_stats.max);
                    }
                }
            }
        }

        // fixup order
        for (facet, values) in &mut distribution {
            let order_by = facet_order.get(facet).map(|(_, order)| *order).unwrap_or_default();

            match order_by {
                OrderBy::Lexicographic => {
                    values.sort_unstable_by(|left, _, right, _| left.cmp(right))
                }
                OrderBy::Count | OrderBy::SampledCount => {
                    values.sort_unstable_by(|_, left, _, right| {
                        left.cmp(right)
                            // biggest first
                            .reverse()
                    })
                }
            }

            if let Some(max_values_per_facet) = max_values_per_facet {
                values.truncate(max_values_per_facet)
            };
        }

        Some(ComputedFacets { distribution, stats })
    }

    pub(crate) fn append(&mut self, FederatedFacets(remote_facets_by_index): FederatedFacets) {
        for (index, remote_facets) in remote_facets_by_index {
            let merged_facets = self.0.entry(index).or_default();

            for (remote_facet, remote_stats) in remote_facets.stats {
                match merged_facets.stats.entry(remote_facet) {
                    Entry::Vacant(vacant_entry) => {
                        vacant_entry.insert(remote_stats);
                    }
                    Entry::Occupied(mut occupied_entry) => {
                        let stats = occupied_entry.get_mut();
                        stats.min = f64::min(stats.min, remote_stats.min);
                        stats.max = f64::max(stats.max, remote_stats.max);
                    }
                }
            }

            for (remote_facet, remote_values) in remote_facets.distribution {
                let merged_facet = merged_facets.distribution.entry(remote_facet).or_default();
                for (remote_value, remote_count) in remote_values {
                    let count = merged_facet.entry(remote_value).or_default();
                    *count += remote_count;
                }
            }
        }
    }

    pub fn sort_and_truncate(&mut self, facet_order: BTreeMap<String, (OrderByMap, usize)>) {
        for (index, facets) in &mut self.0 {
            let Some((order_by, max_values_per_facet)) = facet_order.get(index) else {
                continue;
            };
            for (facet, values) in &mut facets.distribution {
                match order_by.get(facet) {
                    OrderBy::Lexicographic => {
                        values.sort_unstable_by(|left, _, right, _| left.cmp(right))
                    }
                    OrderBy::Count | OrderBy::SampledCount => {
                        values.sort_unstable_by(|_, left, _, right| {
                            left.cmp(right)
                                // biggest first
                                .reverse()
                        })
                    }
                }
                values.truncate(*max_values_per_facet);
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ShowFederationInfo {
    OnNetworkOnly,
    Always,
}

/// A trait for queries that can be preprocessed
pub trait PreprocessableQuery {
    fn index_uid(&self) -> &IndexUid;

    fn filter_field(&mut self) -> &mut Option<Value>;
}

impl PreprocessableQuery for SearchQueryWithIndex {
    fn index_uid(&self) -> &IndexUid {
        &self.index_uid
    }

    fn filter_field(&mut self) -> &mut Option<Value> {
        &mut self.filter
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreprocessedQuery<Q: PreprocessableQuery> {
    pub query: Q,
    pub filter: Option<IndexFilter>,
}

impl<Q: PreprocessableQuery> PreprocessedQuery<Q> {
    pub fn into_inner_preprocessed(self) -> Q {
        let Self { mut query, filter } = self;

        *query.filter_field() = filter.map(|f| {
            serde_json::Value::String(serialize_index_filter_to_filter_string(&f).unwrap())
        });

        query
    }
}

impl<Q: NetworkableQuery + PreprocessableQuery> NetworkableQuery for PreprocessedQuery<Q> {
    fn use_network_field(&mut self) -> &mut Option<bool> {
        self.query.use_network_field()
    }

    fn has_remote(&self) -> bool {
        self.query.has_remote()
    }
}
