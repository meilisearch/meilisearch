use std::collections::{BTreeMap, BTreeSet};

use actix_web::web::{self, Data, Json};
use actix_web::{HttpRequest, HttpResponse};
use deserr::actix_web::AwebJson;
use index_scheduler::IndexScheduler;
use itertools::{EitherOrBoth, Itertools};
use meilisearch_types::deserr::DeserrJsonError;
use meilisearch_types::error::deserr_codes::{
    InvalidNetworkLeader, InvalidNetworkRemotes, InvalidNetworkSearchApiKey, InvalidNetworkSelf,
    InvalidNetworkShards, InvalidNetworkUrl, InvalidNetworkWriteApiKey,
};
use meilisearch_types::error::{Code, ResponseError};
use meilisearch_types::keys::actions;
use meilisearch_types::milli::update::Setting;
use meilisearch_types::network::{
    route, Network as DbNetwork, Remote as DbRemote, Shard as DbShard,
};
use serde::Serialize;
use tracing::debug;

use crate::analytics::{Aggregate, Analytics};
use crate::error::MeilisearchHttpError;
use crate::extractors::authentication::policies::ActionPolicy;
use crate::extractors::authentication::GuardedData;
use crate::nested_log;

#[cfg(not(feature = "enterprise"))]
mod community_edition;

#[cfg(feature = "enterprise")]
mod enterprise_edition;
#[cfg(not(feature = "enterprise"))]
use community_edition as current_edition;
#[cfg(feature = "enterprise")]
use enterprise_edition as current_edition;

#[routes::routes(
    routes(
        "" => [get(get_network), patch(patch_network)],
        "/control" => post(post_network_change),
    ),
    tag = "Experimental features",
)]
pub struct NetworkApi;

/// Get network topology
///
/// Return the list of Meilisearch instances currently known to this node (self and remotes).
///
/// This route requires the `network` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
#[routes::path(
    security(("Bearer" = ["network.get", "*"])),
    responses(
        (status = OK, description = "Known nodes are returned.", body = Network, content_type = "application/json", example = json!(
            {
            "self": "ms-0",
            "remotes": {
                "ms-0": Remote { url: Setting::Set("http://localhost:7700".into()), search_api_key: Setting::Reset, write_api_key: Setting::Reset },
                "ms-1": Remote { url: Setting::Set("http://localhost:7701".into()), search_api_key: Setting::Set("foo".into()), write_api_key: Setting::Set("bar".into()) },
                "ms-2": Remote { url: Setting::Set("http://localhost:7702".into()), search_api_key: Setting::Set("bar".into()), write_api_key: Setting::Set("foo".into()) },
        }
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
async fn get_network(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_GET }>, Data<IndexScheduler>>,
) -> Result<HttpResponse, ResponseError> {
    index_scheduler.features().check_network("Using the /network route")?;

    let mut network = index_scheduler.network();
    debug!(
        returns = nested_log!(&network, redact:"searchApiKey", redact:"writeApiKey"),
        "Get network"
    );
    network.hide_secrets();
    Ok(HttpResponse::Ok().json(network))
}

/// Configuration for a remote Meilisearch instance
#[routes::request(proxied, override_error = DeserrJsonError<InvalidNetworkRemotes>)]
#[derive(Clone, Debug)]
pub struct Remote {
    /// URL of the remote instance
    ///
    /// - If the URL of the remote instance is resolving to a non-global IP, make sure that
    ///   `--experimental-allowed-ip-networks` allows it. For details on how use this parameter,
    ///   refer to [this documentation](https://www.meilisearch.com/docs/learn/self_hosted/configure_meilisearch_at_launch#allow-requests-to-private-networks).
    #[request(default, error = DeserrJsonError<InvalidNetworkUrl>, schema_type = Option<String>, example = "http://localhost:7700")]
    pub url: Setting<String>,
    /// API key for search operations on this remote
    #[request(default, error = DeserrJsonError<InvalidNetworkSearchApiKey>, schema_type = Option<String>, example = json!("XWnBI8QHUc-4IlqbKPLUDuhftNq19mQtjc6JvmivzJU"))]
    pub search_api_key: Setting<String>,
    /// API key for write operations on this remote
    #[request(default, error = DeserrJsonError<InvalidNetworkWriteApiKey>, schema_type = Option<String>, example = json!("XWnBI8QHUc-4IlqbKPLUDuhftNq19mQtjc6JvmivzJU"))]
    pub write_api_key: Setting<String>,
}

/// Configuration for a named shard of the network
///
/// Documents are distributed among the various declared shards.
/// Remotes own shards, meaning they own the documents that belong to these shards.
#[routes::request(proxied, override_error = DeserrJsonError<InvalidNetworkShards>)]
#[derive(Clone, Debug)]
pub struct Shard {
    /// List of remotes that own this shard.
    ///
    /// - The remotes must be part of the network's configuration
    /// - Setting this to a non-`null` value will replace all existing remotes for this shard.
    /// - `addRemotes` and `removeRemotes` are applied after `remotes` if multiple options are present.
    #[request(default, error = DeserrJsonError<InvalidNetworkRemotes>)]
    pub remotes: Option<BTreeSet<String>>,
    /// Remotes to add to the list of owners of this shard.
    ///
    /// - The remotes must be part of the network's configuration
    /// - Setting this to non-`null` will append the listed remotes to the list of owners of this shard.
    /// - `remotes` is applied before `addRemotes`
    /// - `removeRemotes` is applied after `addRemotes`
    #[request(default, error = DeserrJsonError<InvalidNetworkRemotes>)]
    pub add_remotes: Option<BTreeSet<String>>,
    /// Remotes to remove from the list of owners of this shard.
    ///
    /// - The remotes may or may not be part of the network's configuration
    /// - Setting this to non-`null` will remove the listed remotes from the list of owners of this shard.
    /// - `remotes` and `addRemotes` are applied before `removeRemotes`
    /// - Remotes removed from the configuration are automatically removed from all shards and it is not necessary
    ///   to explicitly pass them as `removeRemotes`.
    #[request(default, error = DeserrJsonError<InvalidNetworkRemotes>)]
    pub remove_remotes: Option<BTreeSet<String>>,
}

impl Shard {
    fn into_db_shard(self, old_remotes: BTreeSet<String>) -> DbShard {
        let Shard { remotes: new_remotes, add_remotes, remove_remotes } = self;
        let mut merged_remotes = match new_remotes {
            Some(remotes) => remotes,
            None => old_remotes,
        };
        if let Some(add_remotes) = add_remotes {
            merged_remotes = &merged_remotes | &add_remotes;
        }
        if let Some(remove_remotes) = remove_remotes {
            merged_remotes = &merged_remotes - &remove_remotes;
        }
        DbShard { remotes: merged_remotes }
    }
}

/// Network topology configuration for distributed Meilisearch
#[routes::request(proxied)]
#[derive(Clone, Debug)]
pub struct Network {
    /// Map of remote instance names to their configurations
    ///
    /// - Pass `null` as a value for a remote to remove it from the configuration.
    /// - Removing a remote will also remove it from all shards.
    /// - Remotes that don't appear in this list will be unmodified by the network call.
    #[request(default, error = DeserrJsonError<InvalidNetworkRemotes>, schema_type = Option<BTreeMap<String, Remote>>, example = json!({
        "ms-00": {
            "url": "http://localhost:7700"
        },
        "ms-01": {
            "url": "http://localhost:7701"
        }
    }))]
    pub remotes: Setting<BTreeMap<String, Option<Remote>>>,
    /// Map of shard names to their configurations.
    ///
    /// - Pass `null` as a value for a shard to remove it from the configuration.
    /// - Shards that don't appear in this list will be unmodified by the network call.
    #[request(default, error = DeserrJsonError<InvalidNetworkShards>, schema_type = Option<BTreeMap<String, Shard>>, example = json!({
        "shard-00": {
            "remotes": ["ms-00", "ms-01"]
        }
    }))]
    pub shards: Setting<BTreeMap<String, Option<Shard>>>,
    /// Previous shard configurations
    ///
    /// This field should not be passed by end-users. It is used in internal communications between Meilisearch instances
    #[request(default, error = DeserrJsonError<InvalidNetworkShards>, schema_type = Option<BTreeMap<String, Shard>>, example = json!({
        "shard-00": {
            "remotes": ["ms-00", "ms-01"]
        }
    }))]
    pub previous_shards: Setting<BTreeMap<String, Option<Shard>>>,
    /// Name of this instance in the network
    #[request(default, error = DeserrJsonError<InvalidNetworkSelf>, schema_type = Option<String>, example = json!("ms-00"), rename = "self")]
    pub local: Setting<String>,
    /// Name of the leader instance in the network
    #[request(default, error = DeserrJsonError<InvalidNetworkLeader>, schema_type = Option<String>, example = json!("ms-00"))]
    pub leader: Setting<String>,
    /// Previous remote configurations
    ///
    /// This field should not be passed by end-users. It is used in internal communications between Meilisearch instances
    #[request(default, error = DeserrJsonError<InvalidNetworkRemotes>, schema_type = Option<BTreeMap<String, Remote>>, example = json!({
        "ms-00": {
            "url": "http://localhost:7700"
        },
        "ms-01": {
            "url": "http://localhost:7701"
        }
    }))]
    pub previous_remotes: Setting<BTreeMap<String, Option<Remote>>>,
}

impl Remote {
    pub fn try_into_db_node(self, name: &str) -> Result<DbRemote, ResponseError> {
        Ok(DbRemote {
            url: self
                .url
                .set()
                .ok_or(ResponseError::from_msg(
                    format!("Missing field `.remotes.{name}.url`"),
                    meilisearch_types::error::Code::MissingNetworkUrl,
                ))
                .and_then(|url| {
                    if let Err(error) = url::Url::parse(&url) {
                        return Err(ResponseError::from_msg(
                            format!("Invalid `.remotes.{name}.url` (`{url}`): {error}"),
                            meilisearch_types::error::Code::InvalidNetworkUrl,
                        ));
                    }
                    Ok(url)
                })?,
            search_api_key: self.search_api_key.set(),
            write_api_key: self.write_api_key.set(),
            status: route::Status::default(),
        })
    }
}

#[derive(Serialize)]
pub struct PatchNetworkAnalytics {
    network_size: usize,
    network_has_self: bool,
}

impl Aggregate for PatchNetworkAnalytics {
    fn event_name(&self) -> &'static str {
        "Network Updated"
    }

    fn aggregate(self: Box<Self>, new: Box<Self>) -> Box<Self> {
        Box::new(Self { network_size: new.network_size, network_has_self: new.network_has_self })
    }

    fn into_event(self: Box<Self>) -> serde_json::Value {
        serde_json::to_value(*self).unwrap_or_default()
    }
}

/// Configure network topology
///
/// Add or remove remote nodes from the network. Changes apply to the current instance’s view of the cluster.
///
/// This route requires the `network` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
///
/// Without a leader, retrying with the same body gives the same result. With a leader, the request
/// enqueues a network topology change, and a second request fails with `unprocessed_network_task`
/// while that task is enqueued or processing.
#[routes::path(
    request_body = Network,
    security(("Bearer" = ["network.update", "*"])),
    responses(
        (status = OK, description = "New network state is returned.",  body = Network, content_type = "application/json", example = json!(
            {
                "self": "ms-0",
                "remotes": {
                    "ms-0": Remote { url: Setting::Set("http://localhost:7700".into()), search_api_key: Setting::Reset, write_api_key: Setting::Reset },
                    "ms-1": Remote { url: Setting::Set("http://localhost:7701".into()), search_api_key: Setting::Set("foo".into()), write_api_key: Setting::Set("bar".into()) },
                    "ms-2": Remote { url: Setting::Set("http://localhost:7702".into()), search_api_key: Setting::Set("bar".into()), write_api_key: Setting::Set("foo".into()) },
            }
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
async fn patch_network(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_UPDATE }>, Data<IndexScheduler>>,
    new_network: AwebJson<Network, DeserrJsonError>,
    req: HttpRequest,
    analytics: Data<Analytics>,
) -> Result<HttpResponse, ResponseError> {
    index_scheduler.features().check_network("Using the /network route")?;
    current_edition::patch_network(index_scheduler, new_network, req, analytics).await
}

/// Network control
///
/// Send messages to control the progress of a network topology change task.
///
/// The route is mostly used internally when sending a PATCH to the network, but is accessible for manual control as well.
///
/// This route requires the `network` experimental feature. See [how to enable experimental features](https://www.meilisearch.com/docs/capabilities/platform/management/experimental_features).
///
/// Sending the same message again does not change the network task further.
#[routes::path(
    request_body = route::NetworkChange,
    security(("Bearer" = ["network.update", "*"])),
    responses(
        (status = OK, description = "Empty response."),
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
async fn post_network_change(
    index_scheduler: GuardedData<ActionPolicy<{ actions::NETWORK_UPDATE }>, Data<IndexScheduler>>,
    payload: Json<route::NetworkChange>,
) -> Result<HttpResponse, ResponseError> {
    index_scheduler.features().check_network("Using the /network/control route")?;
    current_edition::post_network_change(index_scheduler, payload.into_inner()).await
}

/// Merges existing network from the DB with the incoming network patch.
///
/// **If the resulting network has a leader**, then it verifies the following post-conditions
///
/// 1. One of the remotes is the leader
/// 2. There exists at least one shard.
/// 3. Any shard has at least one remote.
/// 4. Any remote owning a shard is in the list of remotes.
fn merge_networks(
    old_network: DbNetwork,
    new_network: Network,
) -> Result<DbNetwork, ResponseError> {
    let DbNetwork {
        local: old_local,
        remotes: old_remotes,
        shards: old_shards,
        leader: old_leader,
        version: _,
    } = old_network;
    let Network {
        remotes: new_remotes,
        shards: new_shards,
        local: new_local,
        leader: new_leader,
        previous_remotes: _,
        previous_shards: _,
    } = new_network;

    let (renamed_from_to, merged_self) = match (new_local, old_local) {
        (Setting::Set(new_self), Some(old_local)) => {
            ((new_self != old_local).then_some((old_local, new_self.clone())), Some(new_self))
        }
        (Setting::Set(new_self), None) => (None, Some(new_self)),
        (Setting::Reset, _) => (None, None),
        (Setting::NotSet, old_local) => (None, old_local),
    };
    let merged_leader = match new_leader {
        Setting::Set(new_leader) => Some(new_leader),
        Setting::Reset => None,
        Setting::NotSet => old_leader,
    };
    match (merged_leader.as_deref(), merged_self.as_deref()) {
        // 1. Always allowed if there is no leader
        (None, _) => (),
        // 2. Allowed if the leader is self
        (Some(leader), Some(this)) if leader == this => {
            // renaming is forbidden when there is a leader
            if let Some((old_self, new_self)) = renamed_from_to {
                return Err(MeilisearchHttpError::RenamedSelf { old_self, new_self }.into());
            }
        }
        // 3. Any other change is disallowed
        (Some(leader), _) => {
            return Err(MeilisearchHttpError::NotLeader { leader: leader.to_string() }.into())
        }
    }
    let new_version = uuid::Uuid::now_v7();

    let mut merged_shards = match new_shards {
        Setting::Set(new_shards) => {
            let mut merged_shards = BTreeMap::new();
            for either_or_both in
                old_shards.into_iter().merge_join_by(new_shards, |left, right| left.0.cmp(&right.0))
            {
                match either_or_both {
                    EitherOrBoth::Both((name, old_shard), (_, Some(new_shard))) => {
                        merged_shards.insert(name, new_shard.into_db_shard(old_shard.remotes));
                    }
                    EitherOrBoth::Both((_, _), (_, None)) | EitherOrBoth::Right((_, None)) => {}
                    EitherOrBoth::Left((name, shard)) => {
                        merged_shards.insert(name, shard);
                    }
                    EitherOrBoth::Right((name, Some(shard))) => {
                        merged_shards.insert(name, shard.into_db_shard(Default::default()));
                    }
                }
            }
            merged_shards
        }
        Setting::Reset => BTreeMap::new(),
        Setting::NotSet => old_shards,
    };

    let merged_remotes = match new_remotes {
        Setting::Set(new_remotes) => {
            let mut merged_remotes = BTreeMap::new();
            for either_or_both in old_remotes
                .into_iter()
                .merge_join_by(new_remotes, |left, right| left.0.cmp(&right.0))
            {
                match either_or_both {
                    EitherOrBoth::Both((key, old), (_, Some(new))) => {
                        let DbRemote {
                            url: old_url,
                            search_api_key: old_search_api_key,
                            write_api_key: old_write_api_key,
                            status: _,
                        } = old;

                        let Remote {
                            url: new_url,
                            search_api_key: new_search_api_key,
                            write_api_key: new_write_api_key,
                        } = new;

                        'missing_apikey: {
                            let Setting::Set(new_url) = new_url.as_ref() else {
                                break 'missing_apikey;
                            };

                            if new_url == &old_url {
                                break 'missing_apikey;
                            }
                            // url changed

                            if old_search_api_key.is_none() && old_write_api_key.is_none() {
                                break 'missing_apikey;
                            }
                            // old network contains apikeys

                            // at least one api key was not reset
                            if new_search_api_key.is_not_set() || new_write_api_key.is_not_set() {
                                return Err(ResponseError::from_msg(
                                    "changing the `url` requires setting the api keys".into(),
                                    Code::MissingNetworkApiKey,
                                ));
                            }
                        }

                        let merged = DbRemote {
                            url: match new_url {
                                Setting::Set(new_url) => {
                                    if let Err(error) = url::Url::parse(&new_url) {
                                        return Err(ResponseError::from_msg(
                                            format!("Invalid `.remotes.{key}.url` (`{new_url}`): {error}"),
                                            meilisearch_types::error::Code::InvalidNetworkUrl,
                                        ));
                                    }
                                    new_url
                                }
                                Setting::Reset => {
                                    return Err(ResponseError::from_msg(
                                        format!(
                                            "Field `.remotes.{key}.url` cannot be set to `null`"
                                        ),
                                        meilisearch_types::error::Code::InvalidNetworkUrl,
                                    ))
                                }
                                Setting::NotSet => old_url,
                            },
                            search_api_key: match new_search_api_key {
                                Setting::Set(new_search_api_key) => Some(new_search_api_key),
                                Setting::Reset => None,
                                Setting::NotSet => old_search_api_key,
                            },
                            write_api_key: match new_write_api_key {
                                Setting::Set(new_write_api_key) => Some(new_write_api_key),
                                Setting::Reset => None,
                                Setting::NotSet => old_write_api_key,
                            },
                            status: Default::default(),
                        };
                        merged_remotes.insert(key, merged);
                    }
                    EitherOrBoth::Both((removed_remote, _), (_, None))
                    | EitherOrBoth::Right((removed_remote, None)) => {
                        // remove removed remotes from all shards
                        for shard in merged_shards.values_mut() {
                            shard.remotes.remove(&removed_remote);
                        }
                    }
                    EitherOrBoth::Left((key, node)) => {
                        merged_remotes.insert(key, node);
                    }
                    EitherOrBoth::Right((key, Some(node))) => {
                        let node = node.try_into_db_node(&key)?;
                        merged_remotes.insert(key, node);
                    }
                }
            }
            merged_remotes
        }
        Setting::Reset => BTreeMap::new(),
        Setting::NotSet => old_remotes,
    };

    // enforce (3) by removing any shard without remotes
    merged_shards.retain(|_, shard| !shard.remotes.is_empty());

    if let Some(merged_leader) = &merged_leader {
        // (1): the leader is a remote
        if !merged_remotes.contains_key(merged_leader) {
            return Err(ResponseError::from_msg(
                format!("leader `{merged_leader}` is missing from remotes"),
                Code::InvalidNetworkRemotes,
            ));
        }
        // (2): there exists at least one shard
        if merged_shards.is_empty() {
            return Err(ResponseError::from_msg(
                "there must be at least one shard owned by at least one remote".into(),
                Code::InvalidNetworkShards,
            ));
        }
        // (3): any shard has at least one remote
        // enforced above
        // 4. Any remote owning a shard is in the list of remotes.
        for (shard_name, shard) in &merged_shards {
            for remote in &shard.remotes {
                if !merged_remotes.contains_key(remote) {
                    return Err(ResponseError::from_msg(
                        format!("unknown remote `{remote}` in `.{shard_name}.remotes`"),
                        Code::InvalidNetworkShards,
                    ));
                }
            }
        }
    }

    let merged_network = DbNetwork {
        local: merged_self,
        remotes: merged_remotes,
        leader: merged_leader,
        version: new_version,
        shards: merged_shards,
    };
    Ok(merged_network)
}
