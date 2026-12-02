use actix_web::web::{self, Data};
use actix_web::{HttpRequest, HttpResponse};
use deserr::actix_web::AwebJson;
use index_scheduler::IndexScheduler;
use meilisearch_types::deserr::DeserrJsonError;
use meilisearch_types::error::ResponseError;
use meilisearch_types::keys::actions;
use serde::Serialize;
use tracing::debug;

use crate::analytics::{Aggregate, Analytics};
use crate::extractors::authentication::policies::ActionPolicy;
use crate::extractors::authentication::GuardedData;

#[routes::routes(
    routes(
        "" => [get(get_features), patch(patch_features)],
    ),
    tag = "Experimental features",
    tags((
        name = "Experimental features",
        description = "Activate or deactivate Meilisearch's experimental features.",
    )),
)]
pub struct ExperimentalFeaturesApi;

/// List experimental features
///
/// Return all experimental features that can be toggled via this API, and whether each one is currently enabled or disabled.
#[routes::path(
    security(("Bearer" = ["experimental_features.get", "experimental_features.*", "*"])),
    responses(
        (status = OK, description = "Experimental features are returned.", body = RuntimeTogglableFeatures, content_type = "application/json", example = json!(RuntimeTogglableFeatures {
            metrics: Some(true),
            logs_route: Some(false),
            edit_documents_by_function: Some(false),
            contains_filter: Some(false),
            dynamic_search_rules: Some(false),
            network: Some(false),
            get_task_documents_route: Some(false),
            task_queue_compaction_route: Some(false),
            composite_embedders: Some(false),
            chat_completions: Some(false),
            multimodal: Some(false),
            foreign_keys: Some(false),
            disable_documents_fetch_queue: Some(false),
            legacy_search: Some(false),
            render_route: Some(false),
            tasks_streaming_route: Some(false),
            mcp_route: Some(false),
            ignore_embedder_failure: Some(false),
        })),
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
async fn get_features(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::EXPERIMENTAL_FEATURES_GET }>,
        Data<IndexScheduler>,
    >,
) -> HttpResponse {
    let features = index_scheduler.features();

    let features = features.runtime_features();
    let features: RuntimeTogglableFeatures = features.into();
    debug!(returns = ?features, "Get features");
    HttpResponse::Ok().json(features)
}

/// Experimental features that can be toggled at runtime
#[routes::request(response)]
#[derive(Debug)]
pub struct RuntimeTogglableFeatures {
    /// Enable the /metrics endpoint for Prometheus metrics
    #[request(default)]
    pub metrics: Option<bool>,
    /// Enable the /logs route for log configuration
    #[request(default)]
    pub logs_route: Option<bool>,
    /// Enable the `GET /tasks/stream` and `GET /batches/stream` SSE-based routes
    #[request(default)]
    pub tasks_streaming_route: Option<bool>,
    /// Enable document editing via JavaScript functions
    #[request(default)]
    pub edit_documents_by_function: Option<bool>,
    /// Enable the CONTAINS filter operator
    #[request(default)]
    pub contains_filter: Option<bool>,
    /// Enable dynamic search rules and the `/dynamic-search-rules` routes
    #[request(default)]
    pub dynamic_search_rules: Option<bool>,
    /// Enable network features for distributed search
    #[request(default)]
    pub network: Option<bool>,
    /// Enable the route to get documents from tasks
    #[request(default)]
    pub get_task_documents_route: Option<bool>,
    /// Enable the route to compact the task queue database
    #[request(default)]
    pub task_queue_compaction_route: Option<bool>,
    /// Enable composite embedders for multi-source embeddings
    #[request(default)]
    pub composite_embedders: Option<bool>,
    /// Enable chat completion capabilities
    #[request(default)]
    pub chat_completions: Option<bool>,
    /// Enable multimodal search with images and other media
    #[request(default)]
    pub multimodal: Option<bool>,
    /// Enable foreign key support for document hydration
    #[request(default)]
    pub foreign_keys: Option<bool>,
    /// Disable documents fetch queue
    #[request(default)]
    pub disable_documents_fetch_queue: Option<bool>,
    /// Enable legacy search pipeline
    #[request(default)]
    pub legacy_search: Option<bool>,
    /// Enable the `POST /render-template` route
    #[request(default)]
    pub render_route: Option<bool>,
    /// Enable the `POST /mcp` route
    #[request(default)]
    pub mcp_route: Option<bool>,
    /// Ignore embedder failure
    #[request(default)]
    pub ignore_embedder_failure: Option<bool>,
}

impl From<meilisearch_types::features::RuntimeTogglableFeatures> for RuntimeTogglableFeatures {
    fn from(value: meilisearch_types::features::RuntimeTogglableFeatures) -> Self {
        let meilisearch_types::features::RuntimeTogglableFeatures {
            metrics,
            logs_route,
            edit_documents_by_function,
            contains_filter,
            dynamic_search_rules,
            network,
            get_task_documents_route,
            task_queue_compaction_route,
            composite_embedders,
            chat_completions,
            multimodal,
            foreign_keys,
            disable_documents_fetch_queue,
            legacy_search,
            render_route,
            tasks_streaming_route,
            mcp_route,
            ignore_embedder_failure,
        } = value;

        Self {
            metrics: Some(metrics),
            logs_route: Some(logs_route),
            edit_documents_by_function: Some(edit_documents_by_function),
            contains_filter: Some(contains_filter),
            dynamic_search_rules: Some(dynamic_search_rules),
            network: Some(network),
            get_task_documents_route: Some(get_task_documents_route),
            task_queue_compaction_route: Some(task_queue_compaction_route),
            composite_embedders: Some(composite_embedders),
            chat_completions: Some(chat_completions),
            multimodal: Some(multimodal),
            foreign_keys: Some(foreign_keys),
            disable_documents_fetch_queue: Some(disable_documents_fetch_queue),
            legacy_search,
            render_route: Some(render_route),
            tasks_streaming_route: Some(tasks_streaming_route),
            mcp_route: Some(mcp_route),
            ignore_embedder_failure: Some(ignore_embedder_failure),
        }
    }
}

#[derive(Serialize)]
pub struct PatchExperimentalFeatureAnalytics {
    metrics: bool,
    logs_route: bool,
    tasks_streaming_route: bool,
    edit_documents_by_function: bool,
    contains_filter: bool,
    dynamic_search_rules: bool,
    network: bool,
    get_task_documents_route: bool,
    task_queue_compaction_route: bool,
    composite_embedders: bool,
    chat_completions: bool,
    multimodal: bool,
    foreign_keys: bool,
    disable_documents_fetch_queue: bool,
    legacy_search: bool,
    render_route: bool,
    mcp_route: bool,
    ignore_embedder_failure: bool,
}

impl Aggregate for PatchExperimentalFeatureAnalytics {
    fn event_name(&self) -> &'static str {
        "Experimental features Updated"
    }

    fn aggregate(self: Box<Self>, new: Box<Self>) -> Box<Self> {
        Box::new(Self {
            metrics: new.metrics,
            logs_route: new.logs_route,
            tasks_streaming_route: new.tasks_streaming_route,
            edit_documents_by_function: new.edit_documents_by_function,
            contains_filter: new.contains_filter,
            dynamic_search_rules: new.dynamic_search_rules,
            network: new.network,
            get_task_documents_route: new.get_task_documents_route,
            task_queue_compaction_route: new.task_queue_compaction_route,
            composite_embedders: new.composite_embedders,
            chat_completions: new.chat_completions,
            multimodal: new.multimodal,
            foreign_keys: new.foreign_keys,
            disable_documents_fetch_queue: new.disable_documents_fetch_queue,
            legacy_search: new.legacy_search,
            render_route: new.render_route,
            mcp_route: new.mcp_route,
            ignore_embedder_failure: new.ignore_embedder_failure,
        })
    }

    fn into_event(self: Box<Self>) -> serde_json::Value {
        serde_json::to_value(*self).unwrap_or_default()
    }
}

/// Configure experimental features
///
/// Enable or disable experimental features at runtime.
#[routes::path(
    security(("Bearer" = ["experimental_features.update", "experimental_features.*", "*"])),
    request_body = RuntimeTogglableFeatures,
    responses(
        (status = OK, description = "Experimental features are returned.", body = RuntimeTogglableFeatures, content_type = "application/json", example = json!(RuntimeTogglableFeatures {
            metrics: Some(true),
            logs_route: Some(false),
            tasks_streaming_route: Some(false),
            edit_documents_by_function: Some(false),
            contains_filter: Some(false),
            dynamic_search_rules: Some(false),
            network: Some(false),
            get_task_documents_route: Some(false),
            task_queue_compaction_route: Some(false),
            composite_embedders: Some(false),
            chat_completions: Some(false),
            multimodal: Some(false),
            foreign_keys: Some(false),
            disable_documents_fetch_queue: Some(false),
            legacy_search: Some(false),
            render_route: Some(false),
            mcp_route: Some(false),
            ignore_embedder_failure: Some(false),
         })),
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
async fn patch_features(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::EXPERIMENTAL_FEATURES_UPDATE }>,
        Data<IndexScheduler>,
    >,
    new_features: AwebJson<RuntimeTogglableFeatures, DeserrJsonError>,
    req: HttpRequest,
    analytics: Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    let features = index_scheduler.features();
    debug!(parameters = ?new_features, "Patch features");

    let old_features = features.runtime_features();
    let new_features = meilisearch_types::features::RuntimeTogglableFeatures {
        metrics: new_features.0.metrics.unwrap_or(old_features.metrics),
        logs_route: new_features.0.logs_route.unwrap_or(old_features.logs_route),
        edit_documents_by_function: new_features
            .0
            .edit_documents_by_function
            .unwrap_or(old_features.edit_documents_by_function),
        contains_filter: new_features.0.contains_filter.unwrap_or(old_features.contains_filter),
        dynamic_search_rules: new_features
            .0
            .dynamic_search_rules
            .unwrap_or(old_features.dynamic_search_rules),
        network: new_features.0.network.unwrap_or(old_features.network),
        get_task_documents_route: new_features
            .0
            .get_task_documents_route
            .unwrap_or(old_features.get_task_documents_route),
        task_queue_compaction_route: new_features
            .0
            .task_queue_compaction_route
            .unwrap_or(old_features.task_queue_compaction_route),
        composite_embedders: new_features
            .0
            .composite_embedders
            .unwrap_or(old_features.composite_embedders),
        chat_completions: new_features.0.chat_completions.unwrap_or(old_features.chat_completions),
        multimodal: new_features.0.multimodal.unwrap_or(old_features.multimodal),
        foreign_keys: new_features.0.foreign_keys.unwrap_or(old_features.foreign_keys),
        disable_documents_fetch_queue: new_features
            .0
            .disable_documents_fetch_queue
            .unwrap_or(old_features.disable_documents_fetch_queue),
        legacy_search: new_features.0.legacy_search.or(old_features.legacy_search),
        render_route: new_features.0.render_route.unwrap_or(old_features.render_route),
        tasks_streaming_route: new_features
            .0
            .tasks_streaming_route
            .unwrap_or(old_features.tasks_streaming_route),
        mcp_route: new_features.0.mcp_route.unwrap_or(old_features.mcp_route),
        ignore_embedder_failure: new_features
            .0
            .ignore_embedder_failure
            .unwrap_or(old_features.ignore_embedder_failure),
    };

    // explicitly destructure for analytics rather than using the `Serialize` implementation, because
    // it renames to camelCase, which we don't want for analytics.
    // **Do not** ignore fields with `..` or `_` here, because we want to add them in the future.
    let meilisearch_types::features::RuntimeTogglableFeatures {
        metrics,
        logs_route,
        edit_documents_by_function,
        contains_filter,
        dynamic_search_rules,
        network,
        get_task_documents_route,
        task_queue_compaction_route,
        composite_embedders,
        chat_completions,
        multimodal,
        foreign_keys,
        disable_documents_fetch_queue,
        legacy_search,
        render_route,
        tasks_streaming_route,
        mcp_route,
        ignore_embedder_failure,
    } = new_features;

    analytics.publish(
        PatchExperimentalFeatureAnalytics {
            metrics,
            logs_route,
            edit_documents_by_function,
            contains_filter,
            dynamic_search_rules,
            network,
            get_task_documents_route,
            task_queue_compaction_route,
            composite_embedders,
            chat_completions,
            multimodal,
            foreign_keys,
            disable_documents_fetch_queue,
            legacy_search: legacy_search.unwrap_or(false),
            render_route,
            tasks_streaming_route,
            mcp_route,
            ignore_embedder_failure,
        },
        &req,
    );
    index_scheduler.put_runtime_features(new_features)?;
    let new_features: RuntimeTogglableFeatures = new_features.into();
    debug!(returns = ?new_features, "Patch features");
    Ok(HttpResponse::Ok().json(new_features))
}
