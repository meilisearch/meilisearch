use std::collections::BTreeSet;
use std::convert::Infallible;

use actix_web::web::Data;
use actix_web::{web, HttpRequest, HttpResponse};
use deserr::actix_web::{AwebJson, AwebQueryParameter};
use deserr::{DeserializeError, Deserr, ValuePointerRef};
use index_scheduler::IndexScheduler;
use meilisearch_types::deserr::query_params::Param;
use meilisearch_types::deserr::{immutable_field_error, DeserrJsonError, DeserrQueryParamError};
use meilisearch_types::error::{deserr_codes::*, AuthenticationError};
use meilisearch_types::error::{Code, ResponseError};
use meilisearch_types::index_uid::IndexUid;
use meilisearch_types::milli::{self, FieldDistribution, Index};
use meilisearch_types::tasks::KindWithContent;
use serde::Serialize;
use time::OffsetDateTime;
use tracing::debug;
use utoipa::{IntoParams, ToSchema};

use super::{Pagination, PaginationView, SummarizedTaskView, PAGINATION_DEFAULT_LIMIT};
use crate::analytics::{Aggregate, Analytics};
use crate::extractors::authentication::policies::*;
use crate::extractors::authentication::GuardedData;
use crate::nested_log;
use crate::proxy::{proxy, task_network_and_check_leader_and_version, Body};

pub mod compact;
pub mod documents;

pub mod facet_search;
mod fields;
pub use fields::{ListFields, ListFieldsFilter};
pub mod search;
mod search_analytics;
#[cfg(test)]
mod search_test;
pub mod settings;
mod settings_analytics;
pub mod similar;
mod similar_analytics;

#[routes::routes(
    routes(
        "" => [get(list_indexes), post(create_index)],
        "/{index_uid}" => [get(get_index), patch(update_index), delete(delete_index)],
        "/{index_uid}/documents" => sub(documents::DocumentsApi),
        "/{index_uid}/facet-search" => sub(facet_search::FacetSearchApi),
        "/{index_uid}/similar" => sub(similar::SimilarApi),
        "/{index_uid}/settings" => sub(settings::SettingsApi),
        "/{index_uid}/compact" => sub(compact::CompactApi),
        "/{index_uid}/search" => sub(search::SearchApi),
        "/{index_uid}/stats" => get(get_index_stats),
        "/{index_uid}/fields" => post(fields::post_index_fields),
    ),
    tag = "Indexes",
    tags(
        (
            name = "Indexes",
            description = "Manage indexes, each gathering a set of documents with its own settings.",
        ),
    ),
)]
pub struct IndexesApi;

#[derive(Debug, Serialize, Clone, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct IndexView {
    /// Unique identifier for the index. Once created, it cannot be changed
    pub uid: String,
    /// Creation date of the index, represented in RFC 3339 format
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    /// Latest date of index update, represented in RFC 3339 format
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
    /// [Primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key) of the index
    pub primary_key: Option<String>,
}

impl IndexView {
    fn new(uid: String, index: &Index) -> Result<IndexView, milli::Error> {
        // It is important that this function does not keep the Index handle or a clone of it, because
        // `list_indexes` relies on this property to avoid opening all indexes at once.
        let rtxn = index.read_txn()?;
        Ok(IndexView {
            uid,
            created_at: index.created_at(&rtxn)?,
            updated_at: index.updated_at(&rtxn)?,
            primary_key: index.primary_key(&rtxn)?.map(String::from),
        })
    }
}

#[derive(Deserr, Debug, Clone, Copy, IntoParams)]
#[deserr(error = DeserrQueryParamError, rename_all = camelCase, deny_unknown_fields)]
#[into_params(rename_all = "camelCase", parameter_in = Query)]
pub struct ListIndexes {
    /// The number of indexes to skip before starting to retrieve anything.
    #[param(required = false, value_type = Option<usize>, default, example = 100)]
    #[deserr(default, error = DeserrQueryParamError<InvalidIndexOffset>)]
    pub offset: Param<usize>,
    /// The number of indexes to retrieve.
    #[param(required = false, value_type = Option<usize>, default = 20, example = 3)]
    #[deserr(default = Param(PAGINATION_DEFAULT_LIMIT), error = DeserrQueryParamError<InvalidIndexLimit>)]
    pub limit: Param<usize>,
}

impl ListIndexes {
    fn as_pagination(self) -> Pagination {
        Pagination { offset: self.offset.0, limit: self.limit.0 }
    }
}

/// List indexes
///
/// Returns a paginated list of indexes. Use the `offset` and `limit` query parameters to page through results.
#[routes::path(
    summary = "List all indexes",
    description = "Returns a paginated list of indexes. Use the `offset` and `limit` query parameters to page through results.",
    security(("Bearer" = ["indexes.get", "indexes.*", "*"])),
    params(ListIndexes),
    responses(
        (status = 200, description = "Returns the list of indexes with pagination metadata.", body = PaginationView<IndexView>, content_type = "application/json", example = json!(
            {
                "results": [
                    {
                        "uid": "movies",
                        "primaryKey": "movie_id",
                        "createdAt": "2019-11-20T09:40:33.711324Z",
                        "updatedAt": "2019-11-20T09:40:33.711324Z"
                    },
                    {
                        "uid": "books",
                        "primaryKey": "book_id",
                        "createdAt": "2019-11-20T09:40:33.711324Z",
                        "updatedAt": "2019-11-20T09:40:33.711324Z"
                    },
                    {
                        "uid": "clothes",
                        "primaryKey": "clothes_id",
                        "createdAt": "2019-11-20T09:40:33.711324Z",
                        "updatedAt": "2019-11-20T09:40:33.711324Z"
                    }
                ],
                "limit": 3,
                "offset": 0,
                "total": 3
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
pub async fn list_indexes(
    index_scheduler: GuardedData<ActionPolicy<{ actions::INDEXES_GET }>, Data<IndexScheduler>>,
    paginate: AwebQueryParameter<ListIndexes, DeserrQueryParamError>,
) -> Result<HttpResponse, ResponseError> {
    debug!(parameters = ?paginate, "List indexes");
    let filters = index_scheduler.filters();
    let (total, indexes) =
        index_scheduler.paginated_user_indexes_stats(filters, *paginate.offset, *paginate.limit)?;
    let indexes = indexes
        .into_iter()
        .map(|(name, stats)| IndexView {
            uid: name,
            created_at: stats.created_at,
            updated_at: stats.updated_at,
            primary_key: stats.primary_key,
        })
        .collect::<Vec<_>>();
    let ret = paginate.as_pagination().format_with(total, indexes);

    debug!(returns = nested_log!(&ret), "List indexes");
    Ok(HttpResponse::Ok().json(ret))
}

/// Request body for creating a new index
#[routes::request(proxied)]
#[derive(Debug)]
pub struct IndexCreateRequest {
    /// Unique identifier for the index
    #[request(required, example = "movies", error = DeserrJsonError<InvalidIndexUid>, missing_field_error = DeserrJsonError::missing_index_uid)]
    uid: IndexUid,
    /// [Primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key) of the index
    #[request(default, example = "id", error = DeserrJsonError<InvalidIndexPrimaryKey>)]
    primary_key: Option<String>,
}

#[derive(Serialize)]
struct IndexCreatedAggregate {
    primary_key: BTreeSet<String>,
}

impl Aggregate for IndexCreatedAggregate {
    fn event_name(&self) -> &'static str {
        "Index Created"
    }

    fn aggregate(self: Box<Self>, new: Box<Self>) -> Box<Self> {
        Box::new(Self { primary_key: self.primary_key.union(&new.primary_key).cloned().collect() })
    }

    fn into_event(self: Box<Self>) -> serde_json::Value {
        serde_json::to_value(*self).unwrap_or_default()
    }
}

/// Create index
///
/// Create a new index with an optional [primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key).
///
/// If no primary key is provided, Meilisearch will [infer one](https://www.meilisearch.com/docs/learn/getting_started/primary_key#meilisearch-guesses-your-primary-key) from the first batch of documents.
///
/// Retrying is safe: if the index already exists, the task of the second request fails with
/// `index_already_exists`.
#[routes::path(
    security(("Bearer" = ["indexes.create", "indexes.*", "*"])),
    request_body = IndexCreateRequest,
    responses(
        (status = 202, description = "Task successfully enqueued.", body = SummarizedTaskView, content_type = "application/json", example = json!(
            {
                "taskUid": 147,
                "indexUid": "movies",
                "status": "enqueued",
                "type": "indexCreation",
                "enqueuedAt": "2024-08-08T17:05:55.791772Z"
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
pub async fn create_index(
    index_scheduler: GuardedData<ActionPolicy<{ actions::INDEXES_CREATE }>, Data<IndexScheduler>>,
    body: AwebJson<IndexCreateRequest, DeserrJsonError>,
    req: HttpRequest,
    analytics: web::Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    debug!(parameters = nested_log!(&body.0), "Create index");

    let network = index_scheduler.network();
    let task_network = task_network_and_check_leader_and_version(&req, &network)?;

    let IndexCreateRequest { primary_key, uid } = body.into_inner();

    let allow_index_creation = index_scheduler.filters().allow_index_creation(&uid);
    if allow_index_creation {
        analytics.publish(
            IndexCreatedAggregate { primary_key: primary_key.iter().cloned().collect() },
            &req,
        );

        let task = KindWithContent::IndexCreation {
            index_uid: uid.to_string(),
            primary_key: primary_key.clone(),
        };
        let scheduler = index_scheduler.clone();
        let mut task = tokio::task::spawn_blocking(move || {
            scheduler.register_with_custom_metadata(task, None, task_network)
        })
        .await??;

        if let Some(task_network) = task.network.take() {
            proxy(
                &index_scheduler,
                None,
                &req,
                task_network,
                network,
                Body::inline(IndexCreateRequest { primary_key, uid }),
                &task,
            )
            .await?;
        }

        let task = SummarizedTaskView::from(task);
        debug!(returns = nested_log!(&task), "Create index");

        Ok(HttpResponse::Accepted().json(task))
    } else {
        Err(AuthenticationError::InvalidToken.into())
    }
}

fn deny_immutable_fields_index(
    field: &str,
    accepted: &[&str],
    location: ValuePointerRef,
) -> DeserrJsonError {
    match field {
        "createdAt" => immutable_field_error(field, accepted, Code::ImmutableIndexCreatedAt),
        "updatedAt" => immutable_field_error(field, accepted, Code::ImmutableIndexUpdatedAt),
        _ => deserr::take_cf_content(DeserrJsonError::<BadRequest>::error::<Infallible>(
            None,
            deserr::ErrorKind::UnknownKey { key: field, accepted },
            location,
        )),
    }
}

/// Get index
///
/// Retrieve the metadata of a single index: its uid, [primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key), and creation/update timestamps.
#[routes::path(
    security(("Bearer" = ["indexes.get", "indexes.*", "*"])),
    params(("index_uid" = String, example = "movies", description = "Unique identifier of the index.", nullable = false)),
    responses(
        (status = 200, description = "The index is returned.", body = IndexView, content_type = "application/json", example = json!(
            {
                "uid": "movies",
                "primaryKey": "movie_id",
                "createdAt": "2019-11-20T09:40:33.711324Z",
                "updatedAt": "2019-11-20T09:40:33.711324Z"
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
pub async fn get_index(
    index_scheduler: GuardedData<ActionPolicy<{ actions::INDEXES_GET }>, Data<IndexScheduler>>,
    index_uid: web::Path<String>,
) -> Result<HttpResponse, ResponseError> {
    let index_uid = IndexUid::try_from(index_uid.into_inner())?;

    let auth_filter = index_scheduler.filters();
    let index = index_scheduler.user_index(&index_uid, auth_filter)?;
    let index_view = IndexView::new(index_uid.into_inner(), &index)?;

    debug!(returns = nested_log!(&index_view), "Get index");

    Ok(HttpResponse::Ok().json(index_view))
}

#[derive(Serialize)]
struct IndexUpdatedAggregate {
    primary_key: BTreeSet<String>,
}

impl Aggregate for IndexUpdatedAggregate {
    fn event_name(&self) -> &'static str {
        "Index Updated"
    }

    fn aggregate(self: Box<Self>, new: Box<Self>) -> Box<Self> {
        Box::new(Self { primary_key: self.primary_key.union(&new.primary_key).cloned().collect() })
    }

    fn into_event(self: Box<Self>) -> serde_json::Value {
        serde_json::to_value(*self).unwrap_or_default()
    }
}

/// Request body for updating an existing index
#[routes::request(deny_unknown_fields = deny_immutable_fields_index, proxied)]
#[derive(Debug)]
pub struct UpdateIndexRequest {
    /// New [primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key) of the index
    #[request(default, error = DeserrJsonError<InvalidIndexPrimaryKey>)]
    primary_key: Option<String>,
    /// New uid for the index (for renaming)
    #[request(default, error = DeserrJsonError<InvalidIndexUid>)]
    uid: Option<String>,
}

/// Update index
///
/// Update the [primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key) or uid of an index.
///
/// Returns an error if the index does not exist or if it already contains documents ([primary key](https://www.meilisearch.com/docs/learn/getting_started/primary_key) cannot be changed in that case).
///
/// Returns an error if the API Key doesn't have access to the new provided uid.
///
/// Retrying with the same primary key gives the same result. After a rename, the task of a second
/// request fails because the index no longer exists under its previous uid.
#[routes::path(
    security(("Bearer" = ["indexes.update", "indexes.*", "*"])),
    params(("index_uid" = String, example = "movies", description = "Unique identifier of the index.", nullable = false)),
    request_body = UpdateIndexRequest,
    responses(
        (status = ACCEPTED, description = "Task successfully enqueued.", body = SummarizedTaskView, content_type = "application/json", example = json!(
            {
                "taskUid": 0,
                "indexUid": "movies",
                "status": "enqueued",
                "type": "indexUpdate",
                "enqueuedAt": "2021-01-01T09:39:00.000000Z"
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
        (status = 404, description = "Index not found.", body = ResponseError, content_type = "application/json", example = json!(
            {
                "message": "Index `movies` not found.",
                "code": "index_not_found",
                "type": "invalid_request",
                "link": "https://docs.meilisearch.com/errors#index_not_found"
            }
        )),
    )
)]
pub async fn update_index(
    index_scheduler: GuardedData<ActionPolicy<{ actions::INDEXES_UPDATE }>, Data<IndexScheduler>>,
    index_uid: web::Path<String>,
    body: AwebJson<UpdateIndexRequest, DeserrJsonError>,
    req: HttpRequest,
    analytics: web::Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    debug!(parameters = nested_log!(&body.0), "Update index");

    let network = index_scheduler.network();
    let task_network = task_network_and_check_leader_and_version(&req, &network)?;

    let index_uid = IndexUid::try_from(index_uid.into_inner())?;
    let body = body.into_inner();

    // Validate new uid if provided
    if let Some(ref new_uid) = body.uid {
        let new_uid = IndexUid::try_from(new_uid.clone())?;

        let filters = index_scheduler.filters();
        if !filters.is_index_authorized(new_uid.as_str()) {
            return Err(AuthenticationError::InvalidToken.into());
        }
    }

    analytics.publish(
        IndexUpdatedAggregate { primary_key: body.primary_key.iter().cloned().collect() },
        &req,
    );

    let task = KindWithContent::IndexUpdate {
        index_uid: index_uid.clone().into_inner(),
        primary_key: body.primary_key.clone(),
        new_index_uid: body.uid.clone(),
    };

    let scheduler = index_scheduler.clone();
    let mut task = tokio::task::spawn_blocking(move || {
        scheduler.register_with_custom_metadata(task, None, task_network)
    })
    .await??;

    if let Some(task_network) = task.network.take() {
        proxy(
            &index_scheduler,
            Some(&index_uid),
            &req,
            task_network,
            network,
            Body::inline(body),
            &task,
        )
        .await?;
    }

    let task = SummarizedTaskView::from(task);

    debug!(returns = nested_log!(&task), "Update index");
    Ok(HttpResponse::Accepted().json(task))
}

/// Delete index
///
/// Permanently delete an index and all its documents, settings, and task history.
#[routes::path(
    security(("Bearer" = ["indexes.delete", "indexes.*", "*"])),
    params(("index_uid" = String, example = "movies", description = "Unique identifier of the index.", nullable = false)),
    responses(
        (status = ACCEPTED, description = "Task successfully enqueued.", body = SummarizedTaskView, content_type = "application/json", example = json!(
            {
                "taskUid": 0,
                "indexUid": "movies",
                "status": "enqueued",
                "type": "indexDeletion",
                "enqueuedAt": "2021-01-01T09:39:00.000000Z"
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
        (status = 404, description = "Index not found.", body = ResponseError, content_type = "application/json", example = json!(
            {
                "message": "Index `movies` not found.",
                "code": "index_not_found",
                "type": "invalid_request",
                "link": "https://docs.meilisearch.com/errors#index_not_found"
            }
        )),
    )
)]
pub async fn delete_index(
    index_scheduler: GuardedData<ActionPolicy<{ actions::INDEXES_DELETE }>, Data<IndexScheduler>>,
    index_uid: web::Path<String>,
    req: HttpRequest,
) -> Result<HttpResponse, ResponseError> {
    let network = index_scheduler.network();
    let task_network = task_network_and_check_leader_and_version(&req, &network)?;

    let index_uid = IndexUid::try_from(index_uid.into_inner())?;
    let task = KindWithContent::IndexDeletion { index_uid: index_uid.clone().into_inner() };
    let scheduler = index_scheduler.clone();

    let mut task = tokio::task::spawn_blocking(move || {
        scheduler.register_with_custom_metadata(task, None, task_network)
    })
    .await??;

    if let Some(task_network) = task.network.take() {
        proxy(&index_scheduler, Some(&index_uid), &req, task_network, network, Body::none(), &task)
            .await?;
    }

    let task = SummarizedTaskView::from(task);

    debug!(returns = nested_log!(&task), "Delete index");

    Ok(HttpResponse::Accepted().json(task))
}

#[derive(Serialize, Debug, ToSchema)]
#[serde(untagged, rename_all = "camelCase")]
#[schema(rename_all = "camelCase")]
pub enum Size {
    /// Size as an integer, in bytes
    Raw(u64),
    /// Size as a human-readable string with an appropriate unit.
    Human(String),
}

impl From<Size> for serde_json::Value {
    fn from(value: Size) -> Self {
        match value {
            Size::Raw(bytes) => serde_json::Value::Number(serde_json::Number::from(bytes)),
            Size::Human(human) => serde_json::Value::String(human),
        }
    }
}

impl Size {
    pub fn new(bytes: u64, format: SizeFormat) -> Self {
        use byte_unit::Byte;
        use byte_unit::UnitType::Binary;

        match format {
            SizeFormat::Human => {
                let size = Byte::from_u64(bytes).get_appropriate_unit(Binary);
                Self::Human(format!("{size:#.2}"))
            }
            SizeFormat::Raw => Self::Raw(bytes),
        }
    }
}

#[derive(Serialize, Debug, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(rename_all = "camelCase")]
pub struct IndexStats {
    /// Number of documents in the index
    pub number_of_documents: u64,
    /// Size of the index' DB, in bytes.
    pub index_size: Size,
    /// Size of the used pages of the index' DB, in bytes.
    pub used_index_size: Size,
    /// Size of the documents database, in bytes.
    pub raw_document_db_size: Size,
    /// Average size of a document in the documents database.
    pub avg_document_size: Size,
    /// Whether or not the index is currently ingesting document
    pub is_indexing: bool,
    /// Size of all the internal databases for the index.
    ///
    /// Database names can change from version to version.
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    #[schema(value_type = HashMap<String, Size>)]
    // serde_json::Map<String, Size> is not Serialize, so we convert the Size to a serde_json::Value
    pub internal_database_sizes: serde_json::Map<String, serde_json::Value>,
    /// Number of embeddings in the index
    #[serde(skip_serializing_if = "Option::is_none")]
    pub number_of_embeddings: Option<u64>,
    /// Number of embedded documents in the index
    #[serde(skip_serializing_if = "Option::is_none")]
    pub number_of_embedded_documents: Option<u64>,
    /// Association of every field name with the number of times it occurs in
    /// the documents.
    #[schema(value_type = HashMap<String, u64>)]
    pub field_distribution: FieldDistribution,
}

#[derive(Copy, Clone, Debug, Serialize, Deserr, ToSchema)]
#[serde(rename_all = "camelCase")]
#[deserr(rename_all = camelCase)]
#[schema(rename_all = "camelCase")]
pub enum SizeFormat {
    /// Format sizes as a human-readable string with an appropriate unit.
    Human,
    /// Format sizes as a number of bytes.
    Raw,
}

impl IndexStats {
    pub fn from_db_index_stats(
        db_index_stats: index_scheduler::IndexStats,
        format: SizeFormat,
        with_internal_database_sizes: bool,
    ) -> Self {
        let index_scheduler::IndexStats {
            is_indexing,
            inner_stats:
                index_scheduler::InnerIndexStats {
                    documents_database_stats,
                    number_of_documents,
                    database_size,
                    internal_database_sizes,
                    number_of_embeddings,
                    number_of_embedded_documents,
                    used_database_size,
                    primary_key: _,
                    field_distribution,
                    created_at: _,
                    updated_at: _,
                },
        } = db_index_stats;

        Self {
            number_of_documents: number_of_documents
                .unwrap_or(documents_database_stats.number_of_entries()),
            index_size: Size::new(database_size, format),
            used_index_size: Size::new(used_database_size, format),
            raw_document_db_size: Size::new(documents_database_stats.total_size(), format),
            avg_document_size: Size::new(documents_database_stats.average_value_size(), format),
            internal_database_sizes: if with_internal_database_sizes {
                internal_database_sizes
                    .into_iter()
                    .map(|(dbname, size)| (dbname, Size::new(size, format).into()))
                    .collect()
            } else {
                Default::default()
            },
            is_indexing,
            number_of_embeddings,
            number_of_embedded_documents,
            field_distribution,
        }
    }
}

/// Get stats of index
///
/// Return statistics for a single index: document count, database size, indexing status, and field distribution.
#[routes::path(
    security(("Bearer" = ["stats.get", "stats.*", "*"])),
    params(("index_uid" = String, example = "movies", description = "Unique identifier of the index.", nullable = false), GetIndexStatsParams),
    responses(
        (status = OK, description = "The stats of the index.", body = IndexStats, content_type = "application/json", example = json!(
            {
                "numberOfDocuments": 10,
                "indexSize": 1572864,
                "usedIndexSize": 524288,
                "rawDocumentDbSize": 10,
                "avgDocumentSize": 10,
                "numberOfEmbeddings": 10,
                "numberOfEmbeddedDocuments": 10,
                "isIndexing": true,
                "fieldDistribution": {
                    "genre": 10,
                    "author": 9
                }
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
pub async fn get_index_stats(
    index_scheduler: GuardedData<ActionPolicy<{ actions::STATS_GET }>, Data<IndexScheduler>>,
    params: AwebQueryParameter<GetIndexStatsParams, DeserrQueryParamError>,
    index_uid: web::Path<String>,
) -> Result<HttpResponse, ResponseError> {
    let index_uid = IndexUid::try_from(index_uid.into_inner())?;

    let GetIndexStatsParams {
        show_internal_database_sizes: Param(show_internal_database_sizes),
        size_format,
    } = params.into_inner();

    let stats = IndexStats::from_db_index_stats(
        index_scheduler.user_index_stats(&index_uid)?,
        size_format.unwrap_or(SizeFormat::Raw), // default to `raw` for backcompat.
        show_internal_database_sizes,
    );

    debug!(returns = ?stats, "Get index stats");
    Ok(HttpResponse::Ok().json(stats))
}

#[derive(Debug, Deserr, IntoParams)]
#[deserr(error = DeserrQueryParamError, rename_all = camelCase, deny_unknown_fields)]
#[into_params(rename_all = "camelCase", parameter_in = Query)]
pub struct GetIndexStatsParams {
    /// If `true`, adds `internalDatabaseSizes` to the response.
    #[deserr(default, error = DeserrQueryParamError<InvalidStatsShowInternalDatabaseSizes>)]
    #[param(required = false, value_type = bool, example = false)]
    pub show_internal_database_sizes: Param<bool>,

    /// Specify how to format the sizes:
    ///
    /// - `"raw"` (default): format sizes as a number of bytes
    /// - `"human"`: format sizes as a human-readable string with an appropriate unit.
    #[deserr(default, error = DeserrQueryParamError<InvalidStatsSizeFormat>)]
    #[param(required = false, example = "human")]
    pub size_format: Option<SizeFormat>,
}
