use std::collections::BTreeMap;

use actix_web::{
    web::{Data, Path},
    HttpRequest, HttpResponse,
};
use bumpalo::Bump;
use deserr::{
    actix_web::{AwebJson, AwebQueryParameter},
    Deserr,
};
use index_scheduler::IndexScheduler;
use meilisearch_types::{
    deserr::{query_params::Param, DeserrJsonError, DeserrQueryParamError},
    error::ResponseError,
    events::VerbUpdateRequest,
    keys::actions,
    milli::{self, personalization::VerbUid},
    tasks::{KindWithContent, VerbUpdate},
};
use meilisearch_types::{
    error::{
        deserr_codes::{InvalidPersonalizationRuleLimit, InvalidPersonalizationRuleOffset},
        Code, ErrorCode,
    },
    milli::personalization::VerbRuleFromDb,
};
use serde_json::value::RawValue;
use utoipa::{IntoParams, ToSchema};

use crate::{
    extractors::authentication::{policies::ActionPolicy, GuardedData},
    proxy::{proxy, task_network_and_check_leader_and_version, Body, EmptyBody, FixedBody},
    routes::{
        events::EventsApi, indexes::documents::CustomMetadataQuery, Pagination, PaginationView,
        SummarizedTaskView, PAGINATION_DEFAULT_LIMIT,
    },
};

use actix_web::web;

#[routes::routes(
    routes(
        "/rules/{uid}" => [patch(patch_verb), delete(delete_verb), get(get_verb)],
        "/rules" => [get(list_verbs), delete(clear_rules)],
        "/events" => [sub(EventsApi)],
    ),
    tag = "Personalize",
    tags((
        name = "Personalize",
        description = "The `/personalize/rules/` route allows you to create, update and delete personalization rules",
    ))
)]
pub struct PersonalizeApi;

/// Create or update a personalization rule
///
/// Partially update a personalization rule by replacing the provided fields. If the rule doesn't exist, it will be created.
#[routes::path(
    security(("Bearer" = ["dynamicSearchRules.update", "dynamicSearchRules.*", "*"])),
    request_body = VerbUpdateRequest,
    params(("uid" = String, Path, example = "black-friday", description = "Unique identifier of the search rule.", nullable = false)),
    responses(
        (status = ACCEPTED, description = "Task enqueued to update the personalization rule.", body = SummarizedTaskView, content_type = "application/json", example = json!(
            {
                "taskUid": 147,
                "indexUid": null,
                "status": "enqueued",
                "type": "psrUpdate",
                "enqueuedAt": "2024-08-08T17:05:55.791772Z"
            }
        )),
        (status = 401, description = "The authorization header is missing.", body = ResponseError, content_type = "application/json", example = json!({
            "message": "The Authorization header is missing. It must use the bearer authorization method.",
            "code": "missing_authorization_header",
            "type": "auth",
            "link": "https://docs.meilisearch.com/errors#missing_authorization_header"
        }))
    ),
)]
async fn patch_verb(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::DYNAMIC_SEARCH_RULES_UPDATE }>,
        Data<IndexScheduler>,
    >,
    query: AwebQueryParameter<CustomMetadataQuery, DeserrQueryParamError>,
    body: AwebJson<VerbUpdateRequest, DeserrJsonError>,
    uid: Path<String>,
    req: HttpRequest,
) -> Result<HttpResponse, ResponseError> {
    index_scheduler
        .features()
        .check_personalization("Using the `PATCH /personalize/rules/{:ruleUid}` route")?;
    let rule = body.into_inner();

    check_rule(&rule)?;

    let uid = uid.into_inner();
    let task = verb_update(
        index_scheduler.into_inner().0,
        query,
        KindWithContent::VerbUpdate(VerbUpdate::CreateOrUpdate {
            rule_id: uid,
            update: rule.clone(),
        }),
        Body::inline(rule),
        req,
    )
    .await?;

    tracing::debug!(returns = ?task, "Update PSR");
    Ok(HttpResponse::Accepted().json(task))
}

async fn verb_update<T: serde::Serialize>(
    index_scheduler: Data<IndexScheduler>,
    query: AwebQueryParameter<CustomMetadataQuery, DeserrQueryParamError>,
    kind: KindWithContent,
    body: FixedBody<T>,
    req: HttpRequest,
) -> Result<SummarizedTaskView, ResponseError> {
    let network = index_scheduler.network();

    let CustomMetadataQuery { custom_metadata } = query.into_inner();

    let task_network = task_network_and_check_leader_and_version(&req, &network)?;
    let mut task = {
        let index_scheduler = index_scheduler.clone();
        tokio::task::spawn_blocking(move || {
            index_scheduler.register_with_custom_metadata(kind, custom_metadata, task_network)
        })
        .await??
    };

    if let Some(task_network) = task.network.take() {
        proxy(&index_scheduler, None, &req, task_network, network, body, &task).await?;
    }

    Ok(task.into())
}

fn check_rule(rule: &VerbUpdateRequest) -> Result<(), ResponseError> {
    for (object_field_name, object_field) in &rule.object_fields {
        if object_field.weights.is_empty() {
            return Err(ResponseError::from_msg(format!(".objectFields.{object_field_name}.weights: weights should contain at least one weight"), Code::InvalidPersonalizationRuleWeights));
        }
        for (index, weight) in object_field.weights.iter().enumerate() {
            if weight.is_sign_negative() {
                return Err(ResponseError::from_msg(
                    format!(".objectFields.{object_field_name}.weights[{index}]: weights must be positive or null"),
                    Code::InvalidPersonalizationRuleWeights,
                ));
            }
        }
    }
    Ok(())
}

/// Delete a personalization rule
///
/// Delete a personalization rule by its unique identifier.
#[routes::path(
    security(("Bearer" = ["dynamicSearchRules.delete", "dynamicSearchRules.*", "*.delete", "*"])),
    params(("uid" = String, Path, example = "black-friday", description = "Unique identifier of the search rule.", nullable = false)),
    responses(
        (status = ACCEPTED, description = "Personalization rule task deletion.", body = SummarizedTaskView, content_type = "application/json", example = json!(
            {
                "taskUid": 147,
                "indexUid": null,
                "status": "enqueued",
                "type": "psrUpdate",
                "enqueuedAt": "2024-08-08T17:05:55.791772Z"
            }
        )),
        (status = 401, description = "The authorization header is missing.", body = ResponseError, content_type = "application/json", example = json!({
            "message": "The Authorization header is missing. It must use the bearer authorization method.",
            "code": "missing_authorization_header",
            "type": "auth",
            "link": "https://docs.meilisearch.com/errors#missing_authorization_header"
        }))
    ),
)]
async fn delete_verb(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::DYNAMIC_SEARCH_RULES_DELETE }>,
        Data<IndexScheduler>,
    >,
    query: AwebQueryParameter<CustomMetadataQuery, DeserrQueryParamError>,
    uid: Path<String>,
    req: HttpRequest,
) -> Result<HttpResponse, ResponseError> {
    index_scheduler
        .features()
        .check_personalization("Using the `DELETE /personalize/rules/{:ruleUid}` route")?;

    let uid = uid.into_inner();
    let task = verb_update(
        index_scheduler.into_inner().0,
        query,
        KindWithContent::VerbUpdate(VerbUpdate::Deletion(uid)),
        EmptyBody::none(),
        req,
    )
    .await?;

    tracing::debug!(returns = ?task, "Delete PSR");
    Ok(HttpResponse::Accepted().json(task))
}

#[derive(ToSchema, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct PersonalizationRule<'a> {
    uid: &'a str,
    object_fields: BTreeMap<&'a str, ObjectField<'a>>,
}

impl<'a> PersonalizationRule<'a> {
    fn from_db(verb: VerbRuleFromDb<'a>, bump: &'a Bump) -> Result<Self, milli::Error> {
        let mut object_fields = BTreeMap::new();
        let uid = verb.verb(bump)?.unprefixed_str();
        verb.try_visit_object_fields(bump, |db_object_field| {
            let facet = db_object_field.object_field();
            let index_uid = db_object_field.index_uid(bump)?;
            let target_facet = db_object_field.target_facet(bump)?;
            let log_count = db_object_field.log_count()?;
            let weights = db_object_field.weights();
            let object_field = ObjectField { weights, index_uid, target_facet, log_count };
            object_fields.insert(facet, object_field);
            Ok(())
        })?;
        Ok(Self { uid, object_fields })
    }
}

#[derive(ToSchema, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ObjectField<'a> {
    // we don't really care about deserializing the weights for display
    #[schema(value_type = Vec<f64>)]
    weights: &'a RawValue,
    index_uid: Option<&'a str>,
    target_facet: Option<&'a str>,
    log_count: Option<u64>,
}

/// Get a personalization rule
///
/// Retrieve a single personalization rule by its unique identifier.
#[routes::path(
    security(("Bearer" = ["dynamicSearchRules.get", "dynamicSearchRules.*", "*.get", "*"])),
    params(("uid" = String, Path, example = "black-friday", description = "Unique identifier of the search rule.", nullable = false)),
    responses(
        (status = OK, description = "Personalization rule returned.", body = PersonalizationRule, content_type = "application/json", example = json!({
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
        })),
        (status = 401, description = "The authorization header is missing.", body = ResponseError, content_type = "application/json", example = json!({
            "message": "The Authorization header is missing. It must use the bearer authorization method.",
            "code": "missing_authorization_header",
            "type": "auth",
            "link": "https://docs.meilisearch.com/errors#missing_authorization_header"
        })),
        (status = 404, description = "Personalization rule not found.", body = ResponseError, content_type = "application/json", example = json!({
            "message": "Personalization rule `black-friday` not found.",
            "code": "personalization_rule_not_found",
            "type": "invalid_request",
            "link": "https://docs.meilisearch.com/errors#personalization_rule_not_found"
        })),
    ),
)]
async fn get_verb(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::DYNAMIC_SEARCH_RULES_GET }>,
        Data<IndexScheduler>,
    >,
    uid: Path<String>,
) -> Result<HttpResponse, ResponseError> {
    let uid = uid.into_inner();

    let features = index_scheduler.features();
    let psrs = index_scheduler
        .personalization(features, "calling the `GET /personalize/rules/{:uid}` route")?
        .ok_or_else(|| Error::NotFound(uid.clone()))?;

    let bump = bumpalo::Bump::new();

    let verb = VerbUid::new_in(&uid, &bump);

    let verb = psrs.as_view().verb(verb)?.ok_or_else(|| Error::NotFound(uid))?;
    let rule = PersonalizationRule::from_db(verb, &bump)?;

    Ok(HttpResponse::Ok().json(&rule))
}

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("Personalization rule `{0}` not found.")]
    NotFound(String),
}

impl ErrorCode for Error {
    fn error_code(&self) -> Code {
        match self {
            Error::NotFound(_) => Code::PersonalizationRuleNotFound,
        }
    }
}

#[derive(Debug, Deserr, IntoParams)]
#[deserr(error = DeserrQueryParamError, rename_all = camelCase, deny_unknown_fields)]
#[into_params(rename_all = "camelCase", parameter_in = Query)]
pub struct ListRulesQuery {
    /// Maximum number of rules to return
    #[deserr(default = Param(PAGINATION_DEFAULT_LIMIT as u32), error = DeserrQueryParamError<InvalidPersonalizationRuleLimit>)]
    #[param(required = false, value_type = u32, example = 12, default = json!(PAGINATION_DEFAULT_LIMIT))]
    pub limit: Param<u32>,
    /// Number of rules to skip
    #[deserr(default, error = DeserrQueryParamError<InvalidPersonalizationRuleOffset>)]
    #[param(required = false, value_type = Option<u32>, example = 12421)]
    pub offset: Option<Param<u32>>,
}

/// List personalization rules
///
/// A paginated view of the personalization rules configured for this instance.
#[routes::path(
    security(("Bearer" = ["dynamicSearchRules.get", "dynamicSearchRules.*", "*.get", "*"])),
    params(ListRulesQuery),
    responses(
        (status = OK, description = "Personalization rules are returned.", body = PaginationView<PersonalizationRule>, content_type = "application/json", example = json!({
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
async fn list_verbs(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::DYNAMIC_SEARCH_RULES_GET }>,
        Data<IndexScheduler>,
    >,
    params: AwebQueryParameter<ListRulesQuery, DeserrQueryParamError>,
) -> Result<HttpResponse, ResponseError> {
    let ListRulesQuery { limit: Param(limit), offset } = params.into_inner();
    let offset = offset.map(|offset| offset.0).unwrap_or(0) as usize;
    let pagination = Pagination { offset, limit: limit as usize };
    let features = index_scheduler.features();
    let Some(psrs) = index_scheduler
        .personalization(features, "calling the `GET /personalize/rules/{:uid}` route")?
    else {
        return Ok(HttpResponse::Ok().json(&pagination.empty()));
    };
    let bump = Bump::new();

    let verbs = psrs.as_view().verbs()?;
    let verbs = verbs.iter().map(|verb| match verb {
        Ok(verb) => PersonalizationRule::from_db(verb, &bump),
        Err(err) => Err(err),
    });
    let view = pagination.try_auto_paginate_sized(verbs)?;
    Ok(HttpResponse::Ok().json(&view))
}

/// Delete all personalization rules and collected profiles.
///
/// This will delete **all** the currently defined personalization rules as well as all profiles.
#[routes::path(
    security(("Bearer" = ["dynamicSearchRules.delete", "dynamicSearchRules.*", "*.delete", "*"])),
    responses(
        (status = ACCEPTED, description = "Enqueued a task to delete all personalization rules.", body = SummarizedTaskView, content_type = "application/json", example = json!(
            {
                "taskUid": 147,
                "indexUid": null,
                "status": "enqueued",
                "type": "psrClear",
                "enqueuedAt": "2024-08-08T17:05:55.791772Z"
            }
        )),
        (status = 401, description = "The authorization header is missing.", body = ResponseError, content_type = "application/json", example = json!({
            "message": "The Authorization header is missing. It must use the bearer authorization method.",
            "code": "missing_authorization_header",
            "type": "auth",
            "link": "https://docs.meilisearch.com/errors#missing_authorization_header"
        }))
    ),
)]
async fn clear_rules(
    index_scheduler: GuardedData<
        ActionPolicy<{ actions::DYNAMIC_SEARCH_RULES_DELETE }>,
        Data<IndexScheduler>,
    >,
    query: AwebQueryParameter<CustomMetadataQuery, DeserrQueryParamError>,
    req: HttpRequest,
) -> Result<HttpResponse, ResponseError> {
    index_scheduler
        .features()
        .check_personalization("Using the `DELETE /personalize/rules` route")?;

    let task = verb_update(
        index_scheduler.into_inner().0,
        query,
        KindWithContent::ProfileClear {},
        EmptyBody::none(),
        req,
    )
    .await?;

    tracing::debug!(returns = ?task, "Delete PSR");
    Ok(HttpResponse::Accepted().json(task))
}
