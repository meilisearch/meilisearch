// Copyright © 2025 Meilisearch Some Rights Reserved
// This file is part of Meilisearch Enterprise Edition (EE).
// Use of this source code is governed by the Business Source License 1.1,
// as found in the LICENSE-EE file or at <https://mariadb.com/bsl11>

use std::collections::{BTreeMap, BTreeSet};

use actix_http::uri::PathAndQuery;
use actix_web::web::Data;
use actix_web::{HttpRequest, HttpResponse};
use deserr::actix_web::AwebJson;
use futures::TryStreamExt;
use index_scheduler::error::HeedResultExt;
use index_scheduler::{IndexScheduler, Query, RoFeatures};
use itertools::{EitherOrBoth, Itertools};
use meilisearch_auth::AuthFilter;
use meilisearch_types::deserr::DeserrJsonError;
use meilisearch_types::error::{Code, ResponseError};
use meilisearch_types::features::RuntimeTogglableFeatures;
use meilisearch_types::keys::actions;
use meilisearch_types::milli::update::Setting;
use meilisearch_types::network::{
    route, Network as DbNetwork, Remote as DbRemote, Shard as DbShard,
};
use meilisearch_types::tasks::network::{headers, NetworkTopologyChange, Origin, TaskNetwork};
use meilisearch_types::tasks::KindWithContent;
use tracing::debug;

use super::{merge_networks, Network, PatchNetworkAnalytics, Remote, Shard};
use crate::analytics::Analytics;
use crate::error::MeilisearchHttpError;
use crate::extractors::authentication::policies::ActionPolicy;
use crate::extractors::authentication::GuardedData;
use crate::nested_log;
use crate::proxy::{self, proxy, Body, ProxyError};
use crate::routes::tasks::AllTasks;
use crate::routes::SummarizedTaskView;

pub async fn patch_network(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_UPDATE }>, Data<IndexScheduler>>,
    new_network: AwebJson<Network, DeserrJsonError>,
    req: HttpRequest,
    analytics: Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    match (
        proxy::origin_from_req(&req)?,
        proxy::import_data_from_req(&req)?,
        proxy::import_metadata_from_req(&req)?,
    ) {
        (Some(origin), None, None) => {
            patch_network_with_origin(index_scheduler, new_network, req, origin, analytics).await
        }
        (None, None, None) => {
            patch_network_without_origin(index_scheduler, new_network, req, analytics).await
        }
        (Some(origin), Some(import_data), Some(metadata)) => {
            if metadata.index_count == 0 {
                tokio::task::spawn_blocking(move || {
                    index_scheduler.network_no_index_for_remote(import_data.remote_name, origin)
                })
                .await
                .map_err(|e| ResponseError::from_msg(e.to_string(), Code::Internal))??;
                Ok(HttpResponse::Ok().finish())
            } else {
                Err(MeilisearchHttpError::InvalidHeaderValue {
                    header_name: headers::PROXY_IMPORT_INDEX_COUNT_HEADER,
                    msg: format!("Expected 0 indexes, got `{}`", metadata.index_count),
                }
                .into())
            }
        }
        (origin, import_data, metadata) => {
            Err(MeilisearchHttpError::InconsistentTaskNetworkHeaders {
                is_missing_origin: origin.is_none(),
                is_missing_import: import_data.is_none(),
                is_missing_import_metadata: metadata.is_none(),
            }
            .into())
        }
    }
}

async fn patch_network_without_origin(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_UPDATE }>, Data<IndexScheduler>>,
    new_network: AwebJson<Network, DeserrJsonError>,
    req: HttpRequest,
    analytics: Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    let new_network = new_network.0;
    let old_network = index_scheduler.network();
    debug!(
        parameters = nested_log!(&new_network, redact:"searchApiKey", redact:"writeApiKey"),
        "Patch network"
    );

    if !matches!(new_network.previous_remotes, Setting::NotSet) {
        return Err(MeilisearchHttpError::UnexpectedNetworkPreviousRemotes.into());
    }

    let mut merged_network = merge_networks(old_network.clone(), new_network)?;

    // When a network task must be created, perform some sanity checks against common errors:
    // - missing experimental feature on an host from the network
    // - a network task is already enqueued
    //
    // These checks are by no mean perfect (they are not atomic since the network is involved), but they should
    // help preventing a bad situation.
    if let Some(merged_leader) = &merged_network.leader {
        let query = Query {
            statuses: Some(vec![
                meilisearch_types::tasks::Status::Enqueued,
                meilisearch_types::tasks::Status::Processing,
            ]),
            types: Some(vec![meilisearch_types::tasks::Kind::NetworkTopologyChange]),
            limit: Some(1),
            ..Default::default()
        };

        let filters = AuthFilter::default();
        let (tasks, _) = index_scheduler.get_task_ids_from_authorized_indexes(&query, &filters)?;

        if let Some(first) = tasks.min() {
            return Err(MeilisearchHttpError::UnprocessedNetworkTask {
                remote: None,
                task_uid: first,
            }
            .into());
        }

        let mut kept_leader = false;

        futures::stream::iter(
            old_network
                .remotes
                .iter()
                .merge_join_by(merged_network.remotes.iter(), |(left, _), (right, _)| {
                    left.cmp(right)
                })
                .map(|eob| -> Result<_, ResponseError> {
                    match eob {
                        EitherOrBoth::Both(_, (remote_name, remote))
                        | EitherOrBoth::Right((remote_name, remote)) => {
                            kept_leader |= remote_name == merged_leader;
                            Ok((remote_name, remote, false))
                        }
                        EitherOrBoth::Left((remote_name, remote)) => {
                            Ok((remote_name, remote, true))
                        }
                    }
                }),
        )
        .try_for_each_concurrent(Some(40), |(remote_name, remote, allow_unreachable)| {
            let index_scheduler = index_scheduler.clone();
            async move {
                {
                    // 1. check that the experimental feature is enabled
                    let remote_features: RuntimeTogglableFeatures = match proxy::send_request(
                        &index_scheduler,
                        PathAndQuery::from_static("/experimental-features"),
                        http_client::reqwest::Method::GET,
                        None,
                        Body::none(),
                        remote_name,
                        remote,
                    )
                    .await
                    {
                        Ok(remote_features) => remote_features,
                        Err(ProxyError::Timeout | ProxyError::CouldNotSendRequest(_))
                            if allow_unreachable =>
                        {
                            return Ok(())
                        }
                        Err(err) => return Err(err.as_response_error()),
                    };
                    let remote_features = RoFeatures::from_runtime_features(remote_features);
                    remote_features.check_network("receiving a proxied network task").map_err(
                        |error| MeilisearchHttpError::RemoteIndexScheduler {
                            remote: remote_name.to_owned(),
                            error,
                        },
                    )?;

                    // 2. check whether there are any unfinished network task
                    let network_tasks: AllTasks = match proxy::send_request(
                        &index_scheduler,
                        PathAndQuery::from_static("/tasks?types=networkTopologyChange&statuses=enqueued,processing&limit=1"),
                        http_client::reqwest::Method::GET,
                        None,
                        Body::none(),
                        remote_name,
                        remote,
                    )
                    .await
                    {
                        Ok(network_tasks) => network_tasks,
                        Err(ProxyError::Timeout | ProxyError::CouldNotSendRequest(_))
                            if allow_unreachable =>
                        {
                            return Ok(())
                        }
                        Err(err) => return Err(err.as_response_error()),
                    };

                    if let [first, ..] = network_tasks.results.as_slice() {
                        return Err(ResponseError::from(
                            MeilisearchHttpError::UnprocessedNetworkTask {
                                remote: Some(remote_name.to_owned()),
                                task_uid: first.uid,
                            },
                        ));
                    }
                }

                Ok(())
            }
        })
        .await?;

        if !kept_leader {
            return Err(ResponseError::from_msg(
                format!("leader `{merged_leader}` is missing from remotes"),
                Code::InvalidNetworkRemotes,
            ));
        }
    }

    analytics.publish(
        PatchNetworkAnalytics {
            network_size: merged_network.remotes.len(),
            network_has_self: merged_network.local.is_some(),
        },
        &req,
    );

    if merged_network.leader.is_some() {
        let network_topology_change =
            NetworkTopologyChange::new(old_network.clone(), merged_network.clone());
        let task = KindWithContent::NetworkTopologyChange(network_topology_change);
        let mut task = {
            let index_scheduler = index_scheduler.clone();
            let merged_network = merged_network.clone();
            tokio::task::spawn_blocking(move || {
                index_scheduler.register_with_custom_metadata_and_network(
                    task,
                    None,
                    Some(TaskNetwork::Remotes {
                        remote_tasks: Default::default(),
                        network_version: merged_network.version,
                    }),
                    Some(merged_network),
                )
            })
            .await??
        };

        let mut proxied_network = Network {
            remotes: Setting::Set(to_settings_remotes(&merged_network.remotes)),
            local: Setting::NotSet,
            leader: Setting::some_or_not_set(merged_network.leader.clone()),
            previous_remotes: Setting::Set(to_settings_remotes(&old_network.remotes)),
            previous_shards: Setting::Set(to_settings_shards(&old_network.shards)),
            shards: Setting::Set(to_settings_shards(&merged_network.shards)),
        };
        let mut deleted_network = old_network;

        // only keep the deleted remotes, to inform them that they're deleted.
        // deleted remotes are remotes that appear in the old version of the network, but not the new version.
        let deleted_remotes = &mut deleted_network.remotes;
        deleted_remotes.retain(|node, _| !merged_network.remotes.contains_key(node));

        // proxy network change to the remaining remotes.
        let updated_task = proxy(
            &index_scheduler,
            None,
            &req,
            task.network.take().unwrap(), // set in register
            merged_network,
            Body::generated(proxied_network.clone(), |name, _remote, network| {
                network.local = Setting::Set(name.to_string());
            }),
            &task,
        )
        .await?;
        // unwrap: network was set by `proxy`
        let task_network = updated_task.network.unwrap();

        proxied_network.previous_remotes = Setting::NotSet;

        if deleted_network.leader.is_some() {
            // proxy network change to the deleted remotes
            proxy(
                &index_scheduler,
                None,
                &req,
                task_network,
                deleted_network,
                Body::generated(proxied_network.clone(), |_name, _remote, network| {
                    network.local = Setting::Reset;
                }),
                &task,
            )
            .await?;
        }

        let task: SummarizedTaskView = task.into();
        debug!(returns = nested_log!(&task));
        Ok(HttpResponse::Accepted().json(task))
    } else {
        tokio::task::spawn_blocking({
            let merged_network = merged_network.clone();
            move || {
                let wtxn = index_scheduler.env.write_txn().scheduler_context()?;
                index_scheduler.put_network(wtxn, merged_network)
            }
        })
        .await??;

        merged_network.hide_secrets();

        Ok(HttpResponse::Ok().json(merged_network))
    }
}

async fn patch_network_with_origin(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_UPDATE }>, Data<IndexScheduler>>,
    merged_network: AwebJson<Network, DeserrJsonError>,
    req: HttpRequest,
    origin: Origin,
    analytics: Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    let merged_network = merged_network.into_inner();
    debug!(
        parameters = nested_log!(&merged_network, redact:"searchApiKey", redact:"writeApiKey"),
        ?origin,
        "Patch network"
    );
    let mut remotes = BTreeMap::new();
    let mut shards = BTreeMap::new();
    let mut old_network = index_scheduler.network();

    for (name, remote) in merged_network.remotes.set().into_iter().flat_map(|x| x.into_iter()) {
        let Some(remote) = remote else { continue };
        let remote = remote.try_into_db_node(&name)?;
        remotes.insert(name, remote);
    }
    for (name, shard) in merged_network.shards.set().into_iter().flat_map(|x| x.into_iter()) {
        let Some(shard) = shard else { continue };
        let shard = shard.into_db_shard(BTreeSet::new());
        shards.insert(name, shard);
    }
    let mut previous_remotes = BTreeMap::new();
    for (name, remote) in
        merged_network.previous_remotes.set().into_iter().flat_map(|x| x.into_iter())
    {
        let Some(remote) = remote else {
            continue;
        };
        let remote = remote.try_into_db_node(&name)?;
        previous_remotes.insert(name, remote);
    }

    let mut previous_shards = BTreeMap::new();
    for (name, shard) in
        merged_network.previous_shards.set().into_iter().flat_map(|x| x.into_iter())
    {
        let Some(shard) = shard else {
            continue;
        };
        let shard = shard.into_db_shard(BTreeSet::new());
        previous_shards.insert(name, shard);
    }

    old_network.remotes = previous_remotes;
    old_network.shards = previous_shards;

    let new_leader = merged_network.leader.set().ok_or_else(|| {
        ResponseError::from_msg("Duplicated task without leader".into(), Code::InvalidNetworkLeader)
    })?;

    let new_network = DbNetwork {
        local: merged_network.local.set(),
        remotes,
        leader: Some(new_leader),
        version: origin.network_version,
        shards,
    };

    analytics.publish(
        PatchNetworkAnalytics {
            network_size: new_network.remotes.len(),
            network_has_self: new_network.local.is_some(),
        },
        &req,
    );

    let network_topology_change = NetworkTopologyChange::new(old_network, new_network.clone());
    let task = KindWithContent::NetworkTopologyChange(network_topology_change);
    let task = {
        tokio::task::spawn_blocking(move || {
            index_scheduler.register_with_custom_metadata_and_network(
                task,
                None,
                Some(TaskNetwork::Origin { origin }),
                Some(new_network),
            )
        })
        .await??
    };

    let task: SummarizedTaskView = task.into();
    debug!(returns = nested_log!(&task));
    Ok(HttpResponse::Accepted().json(task))
}

pub async fn post_network_change(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_UPDATE }>, Data<IndexScheduler>>,
    payload: route::NetworkChange,
) -> Result<HttpResponse, ResponseError> {
    tokio::task::spawn_blocking(move || match payload.message {
        route::Message::ExportNoIndexForRemote { remote } => {
            index_scheduler.network_no_index_for_remote(remote, payload.origin)
        }
        route::Message::ImportFinishedForRemote { remote, successful } => {
            index_scheduler.network_import_finished_for_remote(remote, successful, payload.origin)
        }
        route::Message::StatusChangeForRemote { remote, status } => {
            index_scheduler.network_status_change_for_remote(remote, status)
        }
    })
    .await
    .map_err(|e| ResponseError::from_msg(e.to_string(), Code::Internal))??;
    Ok(HttpResponse::Ok().finish())
}

fn to_settings_remotes(
    db_remotes: &BTreeMap<String, DbRemote>,
) -> BTreeMap<String, Option<Remote>> {
    db_remotes
        .iter()
        .map(|(name, remote)| {
            (
                name.clone(),
                Some(Remote {
                    url: Setting::Set(remote.url.clone()),
                    search_api_key: Setting::some_or_not_set(remote.search_api_key.clone()),
                    write_api_key: Setting::some_or_not_set(remote.write_api_key.clone()),
                }),
            )
        })
        .collect()
}

fn to_settings_shards(db_shards: &BTreeMap<String, DbShard>) -> BTreeMap<String, Option<Shard>> {
    db_shards
        .iter()
        .map(|(name, shard)| {
            (
                name.clone(),
                Some(Shard {
                    remotes: Some(shard.remotes.clone()),
                    add_remotes: None,
                    remove_remotes: None,
                }),
            )
        })
        .collect()
}
