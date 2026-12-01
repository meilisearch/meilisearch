use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap};
use std::io::Read as _;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Context as _};
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use milli::vector::json_template::JsonTemplate;
use plotters::style::full_palette::AMBER_800;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tracing::warn;

use crate::common::args::fetch_env_variables;
use crate::common::assets::{self, fetch_asset, Asset, AssetFormat};
use crate::common::client::Client;
use crate::common::command::{run_commands, Command};
use crate::common::instance::Binary;
use crate::common::process::{self, delete_temporary_db, start_meili};
use crate::common::workload::EngineType;
use crate::relevancy::RelevancyArgs;

/// A relevancy workload.
/// Not to be confused with [a bench workload](crate::bench::workload::Workload).
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelevancyWorkload {
    pub name: String,
    #[serde(default)]
    pub engine: EngineType,
    #[serde(default)]
    pub binary: Binary,
    pub extra_cli_args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assets: BTreeMap<String, Asset>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub precommands: Vec<Command>,
    pub query_template: QueryTemplate,
}

impl EngineType {
    pub fn search_route(self, index_name: &str) -> String {
        match self {
            EngineType::Meilisearch => format!("indexes/{index_name}/search"),
            EngineType::ElasticSearch => format!("{index_name}/_search"),
        }
    }

    fn setup_search_offset_and_limit(self, query: &mut Value, offset: usize, limit: usize) {
        match self {
            EngineType::Meilisearch => {
                query["offset"] = offset.into();
                query["limit"] = limit.into();
            }
            EngineType::ElasticSearch => {
                query["from"] = offset.into();
                query["size"] = limit.into();
            }
        }
    }

    fn fetch_hits(self, response: &Map<String, Value>) -> anyhow::Result<&Vec<Value>> {
        match self {
            EngineType::Meilisearch => Ok(response
                .get("hits")
                .context("`hits` must be present")?
                .as_array()
                .context("`hits` must be an array")?),
            EngineType::ElasticSearch => Ok(response
                .get("hits")
                .context("`hits` must be present")?
                .get("hits")
                .context("`hits.hits` must be present")?
                .as_array()
                .context("`hits` must be an array")?),
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct QueryTemplate {
    query_set_asset: String,
    template: Value,
    primary_key: String,
}

pub async fn execute(
    assets_client: &Client,
    engine: EngineType,
    meili_client: &Arc<Client>,
    master_key: Option<&str>,
    workload: RelevancyWorkload,
    args: &RelevancyArgs,
    binary_path: Option<&Path>,
) -> anyhow::Result<()> {
    assets::fetch_assets(assets_client, &workload.assets, &args.common.asset_folder).await?;
    tracing::info!(workload = workload.name, "Successful workload");

    execute_run(meili_client, engine, master_key, &workload, args, binary_path).await?;
    tracing::info!(workload = workload.name, "Workload done and reports written");

    Ok(())
}

#[allow(clippy::too_many_arguments)] // not best code quality, but this is a benchmark runner
#[tracing::instrument(skip(meili_client, workload, master_key, args), fields(workload = %workload.name))]
async fn execute_run(
    meili_client: &Arc<Client>,
    engine: EngineType,
    master_key: Option<&str>,
    workload: &RelevancyWorkload,
    args: &RelevancyArgs,
    binary_path: Option<&Path>,
) -> anyhow::Result<()> {
    let db_path = delete_temporary_db(args.common.reuse_db.as_deref()).await?;

    let assets = Arc::new(workload.assets.clone());
    let asset_folder = args.common.asset_folder.clone().leak();
    let env_registered = Arc::new(fetch_env_variables(args.common.env_variables.clone())?);

    let binary = match binary_path {
        Some(binary_path) => Binary {
            description: Some("initial binary for the workload".into()),
            source: crate::common::instance::BinarySource::Path { path: binary_path.to_owned() },
            extra_cli_args: workload.extra_cli_args.clone(),
        },
        None => Binary {
            description: Some("initial binary for the workloard".into()),
            source: crate::common::instance::BinarySource::Build {
                edition: crate::common::instance::Edition::Community,
            },
            extra_cli_args: workload.extra_cli_args.clone(),
        },
    };

    let report_folder = &args.report_folder;
    std::fs::create_dir_all(report_folder)
        .with_context(|| format!("could not create report directory at {report_folder}"))?;

    let meilisearch =
        start_meili(meili_client, engine, master_key, &binary, &args.common.asset_folder, &db_path)
            .await?;

    run_commands(
        meili_client,
        engine,
        &workload.precommands,
        0,
        &assets,
        asset_folder,
        &mut HashMap::new(),
        &env_registered,
        false,
    )
    .await?;

    run_query_template(
        meili_client,
        workload.engine,
        &workload.query_template,
        &env_registered,
        &assets,
        asset_folder,
        &Path::new(&args.report_folder),
        &workload.name,
    )
    .await?;

    process::kill_meili(meilisearch).await;

    Ok(())
}

async fn run_query_template(
    meili_client: &Arc<Client>,
    engine: EngineType,
    query_template: &QueryTemplate,
    env_registered: &Arc<HashMap<String, String>>,
    assets: &Arc<BTreeMap<String, Asset>>,
    asset_folder: &'static str,
    report_folder: &Path,
    workload_name: &str,
) -> anyhow::Result<()> {
    let template = JsonTemplate::new(query_template.template.clone())
        .map_err(|err| anyhow::anyhow!(err.parsing_error("template")))?;
    let (query_set, format) = {
        let name = &query_template.query_set_asset;
        let context = || format!("while getting body from asset '{name}'");
        let (mut file, _format) = fetch_asset(name, assets, asset_folder).with_context(context)?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf).with_context(context)?;
        (buf, AssetFormat::auto_detect(name))
    };

    let QuerySet(query_set) = match format {
        assets::AssetFormat::Json => serde_json::from_slice(&query_set)
            .context("while trying to deserialize querySet as a JSON object")?,
        assets::AssetFormat::NdJson => {
            let de =
                serde_json::StreamDeserializer::new(serde_json::de::SliceRead::new(&query_set));
            let queries: Result<Vec<QueryEntry>, _> = de.collect();
            QuerySet(queries.context("while deserializeing querySet as a NDJSON")?)
        }
        assets::AssetFormat::Raw | assets::AssetFormat::Auto => {
            bail!("unsupported querySet format")
        }
    };

    async fn send_query(
        meili_client: Arc<Client>,
        engine: EngineType,
        query_entry: QueryEntry,
        template: Arc<JsonTemplate>,
        primary_key: Arc<String>,
        env_registered: Arc<HashMap<String, String>>,
        assets: Arc<BTreeMap<String, Asset>>,
        asset_folder: &'static str,
    ) -> anyhow::Result<RelevancyResult> {
        let mut query: Value = template
            .render_search(Some(query_entry.query.as_str()), None)
            .map_err(|err| anyhow::anyhow!(err.rendering_error("template")))?;

        engine.setup_search_offset_and_limit(&mut query, 0, 50);

        let ideal_hits = query_entry.ideal_hits();

        let ips_at_1 = query_entry.ideal_precision_score_for(1);
        let irs_at_1 = query_entry.ideal_recall_for(1);
        let idcg_at_1 = query_entry.ideal_discounted_cumulative_gain_for(1);

        let ips_at_5 = query_entry.ideal_precision_score_for(5);
        let irs_at_5 = query_entry.ideal_recall_for(5);
        let idcg_at_5 = query_entry.ideal_discounted_cumulative_gain_for(5);

        let ips_at_20 = query_entry.ideal_precision_score_for(20);
        let irs_at_20 = query_entry.ideal_recall_for(20);
        let idcg_at_20 = query_entry.ideal_discounted_cumulative_gain_for(20);

        let ips_at_50 = query_entry.ideal_precision_score_for(50);
        let irs_at_50 = query_entry.ideal_recall_for(50);
        let idcg_at_50 = query_entry.ideal_discounted_cumulative_gain_for(50);

        let command = Command {
            description: query_entry.description,
            route: engine.search_route("relevancy"),
            method: crate::common::client::Method::Post,
            body: crate::common::command::Body::Inline { inline: query },
            expected_status: Some(200),
            expected_response: None,
            register: Default::default(),
            api_key_variable: None,
            synchronous: crate::common::command::SyncMode::WaitForResponse,
        };

        let Some((response, _code)) = crate::common::command::run(
            &meili_client,
            engine,
            &command,
            0,
            &assets,
            Default::default(),
            &env_registered,
            asset_folder,
            true,
        )
        .await?
        else {
            anyhow::bail!("missing response for query `{}`", query_entry.id);
        };

        let primary_key = match engine {
            EngineType::Meilisearch => primary_key.as_str(),
            EngineType::ElasticSearch => "_id",
        };

        let response = response.as_object().context("response must be an object")?;
        let hits = engine.fetch_hits(response)?;
        let hits: anyhow::Result<Vec<_>> = hits
            .iter()
            .map(|hit| {
                hit.as_object()
                    .context("`hit` must be an object")?
                    .get(primary_key)
                    .context(
                        "the primary key must be present, check the declared pk in your workload",
                    )
                    .and_then(|pk| pk.as_str().context("docid must be a string"))
            })
            .collect();
        let hits = hits?;

        let score_sum = std::cell::Cell::new(0.0);
        let dcg_score_sum = std::cell::Cell::new(0.0);
        let mut it = hits.iter().enumerate().map(|(i, hit)| {
            let score = ideal_hits.get(*hit).copied().unwrap_or(0.0);
            score_sum.update(|score_sum| score_sum + score);
            dcg_score_sum.update(|dcg_score_sum| dcg_score_sum + (score / ((i + 2) as f64).log2()));
        });

        it.next();

        // We track when a page of result is empty to ignore empty pages when computing the precision
        let hits_len = NonZeroUsize::new(hits.len());
        if hits_len.is_none() {
            warn!("Query `{}` returned no result, ignored for precision", query_entry.query);
        }

        let ps_at_1: Option<f64> =
            hits_len.map(|hits_len| score_sum.get() / usize::min(hits_len.get(), 1) as f64);
        let rs_at_1: f64 = score_sum.get();
        let dcg_at_1: f64 = dcg_score_sum.get();

        it.nth(3);

        let ps_at_5: Option<f64> =
            hits_len.map(|hits_len| score_sum.get() / usize::min(hits_len.get(), 5) as f64);
        let rs_at_5: f64 = score_sum.get();
        let dcg_at_5: f64 = dcg_score_sum.get();

        it.nth(14);

        let ps_at_20: Option<f64> =
            hits_len.map(|hits_len| score_sum.get() / usize::min(hits_len.get(), 20) as f64);
        let rs_at_20: f64 = score_sum.get();
        let dcg_at_20: f64 = dcg_score_sum.get();

        it.nth(29);

        let ps_at_50: Option<f64> =
            hits_len.map(|hits_len| score_sum.get() / usize::min(hits_len.get(), 50) as f64);
        let rs_at_50: f64 = score_sum.get();
        let dcg_at_50: f64 = dcg_score_sum.get();

        Ok(RelevancyResult {
            q_id: query_entry.id,
            query: query_entry.query,

            precision_at_1: ps_at_1.map(|ps_at| ps_at / ips_at_1),
            precision_at_5: ps_at_5.map(|ps_at| ps_at / ips_at_5),
            precision_at_20: ps_at_20.map(|ps_at| ps_at / ips_at_20),
            precision_at_50: ps_at_50.map(|ps_at| ps_at / ips_at_50),

            recall_at_1: rs_at_1 / irs_at_1,
            recall_at_5: rs_at_5 / irs_at_5,
            recall_at_20: rs_at_20 / irs_at_20,
            recall_at_50: rs_at_50 / irs_at_50,

            ndcg_at_1: dcg_at_1 / idcg_at_1,
            ndcg_at_5: dcg_at_5 / idcg_at_5,
            ndcg_at_20: dcg_at_20 / idcg_at_20,
            ndcg_at_50: dcg_at_50 / idcg_at_50,
        })
    }

    let template = Arc::new(template);
    let primary_key = query_template.primary_key.clone();
    let primary_key = Arc::new(primary_key);

    let mut unordered: FuturesUnordered<_> = query_set
        .into_iter()
        .map({
            move |query_entry| {
                tokio::spawn(send_query(
                    meili_client.clone(),
                    engine,
                    query_entry,
                    template.clone(),
                    primary_key.clone(),
                    env_registered.clone(),
                    assets.clone(),
                    asset_folder,
                ))
            }
        })
        .collect();

    let mut relevancy_results = Vec::new();
    let report_csv_file = report_folder.join(workload_name).with_extension("csv");
    let mut csv_writer = csv::Writer::from_path(report_csv_file)?;
    while let Some(result) = unordered.next().await {
        let result = result.unwrap()?;
        csv_writer.serialize(&result)?;
        relevancy_results.push(result);
    }
    csv_writer.flush()?;

    plot(report_folder, workload_name, relevancy_results)?;

    Ok(())
}

fn plot(
    report_folder: &Path,
    workload_name: &str,
    relevancy_results: Vec<RelevancyResult>,
) -> anyhow::Result<()> {
    use plotters::prelude::full_palette::GREEN_800;
    use plotters::prelude::*;

    let report_file = report_folder.join(workload_name).with_extension("svg");
    let root = SVGBackend::new(&report_file, (1500, 850)).into_drawing_area();
    root.fill(&WHITE)?;

    let quartiles_precision_at_1 = Quartiles::new(
        &relevancy_results.iter().flat_map(|rr| rr.precision_at_1).collect::<Vec<_>>(),
    );
    let quartiles_recall_at_1 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.recall_at_1).collect::<Vec<_>>());
    let quartiles_ndcg_at_1 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.ndcg_at_1).collect::<Vec<_>>());

    let quartiles_precision_at_5 = Quartiles::new(
        &relevancy_results.iter().flat_map(|rr| rr.precision_at_5).collect::<Vec<_>>(),
    );
    let quartiles_recall_at_5 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.recall_at_5).collect::<Vec<_>>());
    let quartiles_ndcg_at_5 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.ndcg_at_5).collect::<Vec<_>>());

    let quartiles_precision_at_20 = Quartiles::new(
        &relevancy_results.iter().flat_map(|rr| rr.precision_at_20).collect::<Vec<_>>(),
    );
    let quartiles_recall_at_20 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.recall_at_20).collect::<Vec<_>>());
    let quartiles_ndcg_at_20 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.ndcg_at_20).collect::<Vec<_>>());

    let quartiles_precision_at_50 = Quartiles::new(
        &relevancy_results.iter().flat_map(|rr| rr.precision_at_50).collect::<Vec<_>>(),
    );
    let quartiles_recall_at_50 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.recall_at_50).collect::<Vec<_>>());
    let quartiles_ndcg_at_50 =
        Quartiles::new(&relevancy_results.iter().map(|rr| rr.ndcg_at_50).collect::<Vec<_>>());

    let axis = [
        "zrp",
        "precision@1",
        "recall@1",
        "nDCG@1",
        "precision@5",
        "recall@5",
        "nDCG@5",
        "precision@20",
        "recall@20",
        "nDCG@20",
        "precision@50",
        "recall@50",
        "nDCG@50",
    ];

    let mut chart = ChartBuilder::on(&root)
        .margin(20)
        .x_label_area_size(40)
        .y_label_area_size(40)
        .caption(format!(r#""{workload_name}" Relevancy Boxplot"#), ("sans-serif", 20))
        .build_cartesian_2d(axis[..].into_segmented(), 0_f32..1.0_f32)?;

    chart.configure_mesh().draw()?;
    // Display the box plots
    chart.draw_series(vec![
        Boxplot::new_vertical(SegmentValue::CenterOf(&"precision@1"), &quartiles_precision_at_1)
            .style(&BLUE),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"recall@1"), &quartiles_recall_at_1)
            .style(&RED),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"nDCG@1"), &quartiles_ndcg_at_1)
            .style(&AMBER_800),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"precision@5"), &quartiles_precision_at_5)
            .style(&BLUE),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"recall@5"), &quartiles_recall_at_5)
            .style(&RED),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"nDCG@5"), &quartiles_ndcg_at_5)
            .style(&AMBER_800),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"precision@20"), &quartiles_precision_at_20)
            .style(&BLUE),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"recall@20"), &quartiles_recall_at_20)
            .style(&RED),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"nDCG@20"), &quartiles_ndcg_at_20)
            .style(&AMBER_800),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"precision@50"), &quartiles_precision_at_50)
            .style(&BLUE),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"recall@50"), &quartiles_recall_at_50)
            .style(&RED),
        Boxplot::new_vertical(SegmentValue::CenterOf(&"nDCG@50"), &quartiles_ndcg_at_50)
            .style(&AMBER_800),
    ])?;

    // Display the averages
    chart.draw_series(PointSeries::of_element(
        vec![
            (
                SegmentValue::CenterOf(&"zrp"),
                // any precision@ would be valid
                relevancy_results.iter().filter(|rr| rr.precision_at_1.is_none()).count() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"precision@1"),
                relevancy_results.iter().flat_map(|rr| rr.precision_at_1).sum::<f64>() as f32
                    / relevancy_results.iter().filter(|rr| rr.precision_at_1.is_some()).count()
                        as f32,
            ),
            (
                SegmentValue::CenterOf(&"recall@1"),
                relevancy_results.iter().map(|rr| rr.recall_at_1).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"nDCG@1"),
                relevancy_results.iter().map(|rr| rr.ndcg_at_1).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"precision@5"),
                relevancy_results.iter().flat_map(|rr| rr.precision_at_5).sum::<f64>() as f32
                    / relevancy_results.iter().filter(|rr| rr.precision_at_5.is_some()).count()
                        as f32,
            ),
            (
                SegmentValue::CenterOf(&"recall@5"),
                relevancy_results.iter().map(|rr| rr.recall_at_5).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"nDCG@5"),
                relevancy_results.iter().map(|rr| rr.ndcg_at_5).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"precision@20"),
                relevancy_results.iter().flat_map(|rr| rr.precision_at_20).sum::<f64>() as f32
                    / relevancy_results.iter().filter(|rr| rr.precision_at_20.is_some()).count()
                        as f32,
            ),
            (
                SegmentValue::CenterOf(&"recall@20"),
                relevancy_results.iter().map(|rr| rr.recall_at_20).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"nDCG@20"),
                relevancy_results.iter().map(|rr| rr.ndcg_at_20).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"precision@50"),
                relevancy_results.iter().flat_map(|rr| rr.precision_at_50).sum::<f64>() as f32
                    / relevancy_results.iter().filter(|rr| rr.precision_at_50.is_some()).count()
                        as f32,
            ),
            (
                SegmentValue::CenterOf(&"recall@50"),
                relevancy_results.iter().map(|rr| rr.recall_at_50).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
            (
                SegmentValue::CenterOf(&"nDCG@50"),
                relevancy_results.iter().map(|rr| rr.ndcg_at_50).sum::<f64>() as f32
                    / relevancy_results.len() as f32,
            ),
        ],
        3,
        &GREEN_800,
        &|c, s, st| Circle::new(c, s, st.filled()),
    ))?;

    root.present()
        .with_context(|| format!("while trying to plot into `{}`", report_file.display()))?;

    Ok(())
}

#[derive(Deserialize)]
struct QuerySet(Vec<QueryEntry>);

#[derive(Deserialize)]
struct QueryEntry {
    id: String,
    query: String,
    description: Option<String>,
    hits: Vec<Hit>,
}

impl QueryEntry {
    /// Returns the best possible precision score for a query of `limit` documents.
    fn ideal_precision_score_for(&self, limit: usize) -> f64 {
        assert!(
            self.hits.is_sorted_by_key(|hit| Reverse(hit.score)),
            "hits must be sorted by descending score"
        );

        self.hits.iter().take(limit).map(|h| h.score).sum::<f64>()
            / usize::max(1, usize::min(self.hits.len(), limit)) as f64
    }

    /// Returns the best possible recall score for a query of `limit` documents.
    fn ideal_recall_for(&self, limit: usize) -> f64 {
        assert!(
            self.hits.is_sorted_by_key(|hit| Reverse(hit.score)),
            "hits must be sorted by descending score"
        );

        self.hits.iter().take(limit).map(|h| h.score).sum::<f64>()
    }

    /// <https://en.wikipedia.org/wiki/Discounted_cumulative_gain#Normalized_DCG>
    fn ideal_discounted_cumulative_gain_for(&self, limit: usize) -> f64 {
        assert!(
            self.hits.is_sorted_by_key(|hit| Reverse(hit.score)),
            "hits must be sorted by descending score"
        );

        self.hits
            .iter()
            .enumerate()
            .take(limit)
            // note that i starts at zero but the formula requires i to start at one
            .map(|(i, h)| h.score / ((i + 2) as f64).log2())
            .sum::<f64>()
    }

    fn ideal_hits(&self) -> HashMap<String, f64> {
        self.hits.iter().map(|hit| (hit.id.clone(), hit.score)).collect()
    }
}

#[derive(Deserialize)]
struct Hit {
    id: String,
    #[serde(default = "Hit::default_score")]
    score: f64,
}

impl Hit {
    /// If the hit is listed in the ideal hits but the score is missing, we consider it's one (1).
    fn default_score() -> f64 {
        1.0
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct RelevancyResult {
    q_id: String,
    query: String,

    #[serde(rename = "precision@1")]
    precision_at_1: Option<f64>,
    #[serde(rename = "precision@5")]
    precision_at_5: Option<f64>,
    #[serde(rename = "precision@20")]
    precision_at_20: Option<f64>,
    #[serde(rename = "precision@50")]
    precision_at_50: Option<f64>,

    #[serde(rename = "recall@1")]
    recall_at_1: f64,
    #[serde(rename = "recall@5")]
    recall_at_5: f64,
    #[serde(rename = "recall@20")]
    recall_at_20: f64,
    #[serde(rename = "recall@50")]
    recall_at_50: f64,

    #[serde(rename = "nDCG@1")]
    ndcg_at_1: f64,
    #[serde(rename = "nDCG@5")]
    ndcg_at_5: f64,
    #[serde(rename = "nDCG@20")]
    ndcg_at_20: f64,
    #[serde(rename = "nDCG@50")]
    ndcg_at_50: f64,
}
