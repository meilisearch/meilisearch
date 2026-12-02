use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::Parser;
use meilisearch::routes::MeilisearchApi;
use serde_json::{Map, Value};
use utoipa::OpenApi;

/// HTTP methods supported in OpenAPI specifications.
const HTTP_METHODS: &[&str] = &["get", "post", "put", "patch", "delete"];
const OPENAPI_FILENAME: &str = "meilisearch-openapi.json";
const ERROR_FILENAME: &str = "meilisearch-error-codes.json";

/// Alias for OpenAPI path item or operation object (map of string keys to JSON values).
type JsonObject = Map<String, Value>;

#[derive(Parser)]
#[command(name = "openapi-generator")]
#[command(about = "Generate OpenAPI specification and other metadata about Meilisearch")]
struct Cli {
    /// Output directory for file generation (default: ./)
    #[arg(short, long, value_name = "DIR")]
    output_dir: Option<PathBuf>,

    /// Pretty print the JSON output
    #[arg(short, long)]
    pretty: bool,

    /// Check that all routes have a summary (useful for CI)
    #[arg(long)]
    check_summaries: bool,

    /// Check that all routes have a description (useful for CI)
    #[arg(long)]
    check_descriptions: bool,

    /// Check for duplicate routes and path issues (useful for CI)
    #[arg(long)]
    check_paths: bool,

    /// Check that parameters have descriptions, 2xx responses have examples, and schema properties have descriptions (useful for CI)
    #[arg(long)]
    check_docs: bool,

    /// Check that query and body parameters have explicit required = true/false in code (no utoipa inference)
    #[arg(long)]
    check_params: bool,

    /// Check that no schema property has a `null` default (useful for CI)
    #[arg(long)]
    check_defaults: bool,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    // Generate the OpenAPI specification
    let openapi = MeilisearchApi::openapi();

    // Convert to serde_json::Value for modification
    let mut openapi: Value = serde_json::to_value(&openapi)?;

    // Check that all routes have summaries if requested
    if cli.check_summaries {
        check_all_routes_have_summaries(&openapi)?;
    }

    // Check that all routes have descriptions if requested
    if cli.check_descriptions {
        check_all_routes_have_descriptions(&openapi)?;
    }

    // Check for path issues (duplicates, malformed paths) if requested
    if cli.check_paths {
        check_path_issues(&openapi)?;
    }

    // Check documentation (param descriptions, response examples, schema properties) if requested
    if cli.check_docs {
        check_docs(&openapi)?;
    }

    // Check that query and body parameters have explicit required = true/false in code
    if cli.check_params {
        check_params()?;
    }

    if cli.check_defaults {
        check_no_null_property_default(&openapi)?;
    }

    // Presentation passes run after the checks, so the checks validate what the
    // routes actually declare rather than what post-processing produced.
    mirror_request_body_examples(&mut openapi);
    collapse_single_value_enums(&mut openapi);
    // Last, so the descriptions the passes above build are normalized too.
    normalize_descriptions(&mut openapi);

    // Determine output path
    let output_path = cli.output_dir.unwrap_or_else(|| PathBuf::from("./"));

    // OpenAPI
    let openapi_path = output_path.join(OPENAPI_FILENAME);

    // Serialize to JSON
    let openapi = if cli.pretty {
        serde_json::to_string_pretty(&openapi)
    } else {
        serde_json::to_string(&openapi)
    }
    .context("serializing OpenAPI specification")?;

    std::fs::write(&openapi_path, &openapi)
        .with_context(|| format!("while writing OpenAPI spec to {}", openapi_path.display()))?;

    println!("OpenAPI specification written to: {}", openapi_path.display());

    // Error codes
    let error_path = output_path.join(ERROR_FILENAME);

    let error_codes: BTreeMap<String, &'static str> =
        enum_iterator::all::<meilisearch_types::error::Code>()
            .map(|code| (code.name(), code.description()))
            .collect();

    let error_codes = if cli.pretty {
        serde_json::to_string_pretty(&error_codes)
    } else {
        serde_json::to_string(&error_codes)
    }
    .context("serializing error codes")?;

    std::fs::write(&error_path, &error_codes)
        .with_context(|| format!("writing error codes to {}", error_path.display()))?;

    println!("Error code specification written to: {}", error_path.display());

    Ok(())
}

/// Returns the top-level `paths` object from the OpenAPI spec.
fn get_paths_object(openapi: &Value) -> Result<&JsonObject> {
    openapi.get("paths").and_then(Value::as_object).context("OpenAPI spec missing 'paths' object")
}

/// Returns the routes whose operation is missing a non-empty string `field` (e.g. "summary" or "description").
fn routes_missing_operation_field(paths: &JsonObject, field: &str) -> Vec<String> {
    let mut missing: Vec<String> = paths
        .iter()
        .flat_map(|(path, path_item)| {
            path_item.as_object().map(|path_item| {
                HTTP_METHODS.iter().filter_map(move |method| {
                    let op = path_item.get(*method)?;
                    let has_field =
                        op.get(field).and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty());
                    if has_field {
                        None
                    } else {
                        Some(format!("{} {}", method.to_uppercase(), path))
                    }
                })
            })
        })
        .flatten()
        .collect();
    missing.sort_unstable();
    missing.dedup();
    missing
}

/// Prints the doc-comment example shared by the summary and description checks.
fn print_doc_comment_help() {
    eprintln!("\nTo fix this, add a doc-comment (///) above the route handler function.");
    eprintln!("The first line becomes the summary, subsequent lines become the description.");
    eprintln!("\nExample:");
    eprintln!("  /// List webhooks");
    eprintln!("  ///");
    eprintln!("  /// Get the list of all registered webhooks.");
    eprintln!("  #[utoipa::path(...)]");
    eprintln!("  async fn get_webhooks(...) {{ ... }}");
}

/// Checks that all routes have a summary field.
///
/// Returns an error if any route is missing a summary.
fn check_all_routes_have_summaries(openapi: &Value) -> Result<()> {
    let paths = get_paths_object(openapi)?;
    let missing_summaries = routes_missing_operation_field(paths, "summary");

    if missing_summaries.is_empty() {
        println!("All routes have summaries.");
        return Ok(());
    }

    eprintln!("The following routes are missing a summary:");
    for route in &missing_summaries {
        eprintln!("  - {}", route);
    }
    print_doc_comment_help();
    anyhow::bail!("{} route(s) missing summary", missing_summaries.len());
}

/// Checks that no schema property has `"default": null`.
///
/// `#[routes::request]` gives no default to `Option` and `Setting` fields, but detects them by name
/// only. An undetected one gets the `null` default of its type, which means "reset" for settings.
fn check_no_null_property_default(openapi: &Value) -> Result<()> {
    fn walk(node: &Value, path: &str, errors: &mut Vec<String>) {
        match node {
            Value::Object(map) => {
                if let Some(properties) = map.get("properties").and_then(Value::as_object) {
                    for (name, property) in properties {
                        if property.get("default").is_some_and(Value::is_null) {
                            errors.push(format!("{path}/properties/{name}"));
                        }
                    }
                }
                for (key, value) in map {
                    walk(value, &format!("{path}/{key}"), errors);
                }
            }
            Value::Array(items) => {
                for (i, item) in items.iter().enumerate() {
                    walk(item, &format!("{path}/{i}"), errors);
                }
            }
            _ => {}
        }
    }

    let mut errors = Vec::new();
    walk(openapi, "#", &mut errors);

    if errors.is_empty() {
        println!("No schema property has a null default.");
        return Ok(());
    }

    eprintln!("The following schema properties have a null default:");
    for error in &errors {
        eprintln!("  - {error}");
    }
    eprintln!("\nIf the field type is an alias of `Option` or `Setting`, use the full type name. Otherwise, add `no_schema_default` or `schema_default` to its `#[request]` attribute.");
    anyhow::bail!("{} schema property(ies) with a null default", errors.len());
}

/// Checks that all routes have a description field.
///
/// Returns an error if any route is missing a description.
fn check_all_routes_have_descriptions(openapi: &Value) -> Result<()> {
    let paths = get_paths_object(openapi)?;
    let missing_descriptions = routes_missing_operation_field(paths, "description");

    if missing_descriptions.is_empty() {
        println!("All routes have descriptions.");
        return Ok(());
    }

    eprintln!("The following routes are missing a description:");
    for route in &missing_descriptions {
        eprintln!("  - {}", route);
    }
    print_doc_comment_help();
    anyhow::bail!("{} route(s) missing description", missing_descriptions.len());
}

/// Checks for path issues in the OpenAPI specification.
///
/// Validates that:
/// 1. All paths start with `/`
/// 2. No paths contain double slashes `//`
/// 3. No duplicate paths exist (after normalizing slashes)
fn check_path_issues(openapi: &Value) -> Result<()> {
    let paths = get_paths_object(openapi)?;

    let mut issues: Vec<String> = Vec::new();
    let mut normalized_paths: HashMap<String, String> = HashMap::new();

    for path in paths.keys() {
        if !path.starts_with('/') {
            issues.push(format!("Path does not start with '/': {}", path));
        }
        if path.contains("//") {
            issues.push(format!("Path contains double slashes '//': {}", path));
        }

        let normalized = normalize_path(path);
        match normalized_paths.entry(normalized) {
            Entry::Occupied(entry) if entry.get() != path => {
                issues.push(format!(
                    "Duplicate routes detected (same path after normalization):\n    - {}\n    - {}",
                    entry.get(),
                    path
                ));
            }
            Entry::Vacant(entry) => {
                entry.insert(path.clone());
            }
            _ => {}
        }
    }

    if issues.is_empty() {
        println!("All paths are valid (no duplicates or malformed paths).");
        Ok(())
    } else {
        eprintln!("Path issues found in OpenAPI specification:\n");
        for issue in &issues {
            eprintln!("  - {}", issue);
        }
        eprintln!();
        anyhow::bail!("{} path issue(s) found", issues.len());
    }
}

/// Resolves a `$ref` like `#/components/schemas/Foo` against the OpenAPI root.
fn resolve_ref<'a>(openapi: &'a Value, r#ref: &str) -> Option<&'a Value> {
    let r#ref = r#ref.strip_prefix("#/")?;
    let mut current = openapi;
    for part in r#ref.split('/') {
        current = current.get(part)?;
    }
    Some(current)
}

/// Returns the properties object of a schema, resolving `$ref` if needed.
fn get_schema_properties<'a>(openapi: &'a Value, schema: &'a Value) -> Option<&'a JsonObject> {
    let schema = schema
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|r#ref| resolve_ref(openapi, r#ref))
        .unwrap_or(schema);
    schema.get("properties").and_then(Value::as_object)
}

/// Returns true if the response object has an example (content.application/json.example or .examples).
fn response_has_example(response: &Value) -> bool {
    response
        .get("content")
        .and_then(|c| c.get("application/json"))
        .map(|content| {
            content.get("example").is_some()
                || content
                    .get("examples")
                    .and_then(Value::as_object)
                    .is_some_and(|ex| !ex.is_empty())
        })
        .unwrap_or(false)
}

/// Returns true if the response has a JSON body (content.application/json present).
fn response_has_body(response: &Value) -> bool {
    response.get("content").and_then(|c| c.get("application/json")).is_some()
}

/// Returns true if the route returns a 202 Accepted, i.e. it enqueues an async task.
/// Such routes do not synchronously return a 404 when the resource is missing: the
/// returned task carries the "not found" error instead, so a 404 is not required.
fn returns_async_task(responses: &JsonObject) -> bool {
    responses.contains_key("202")
}

/// Returns true if the path has at least one parameter whose name contains "uid" (case insensitive).
/// E.g. `{indexUid}`, `{taskUid}`, `{batchUid}`, `{uuid}`, `{uidOrKey}`.
fn path_has_uid_parameter(path: &str) -> bool {
    path.split('/')
        .filter_map(|segment| segment.strip_prefix('{').and_then(|s| s.strip_suffix('}')))
        .any(|name| name.to_lowercase().contains("uid"))
}

/// Returns true if the schema value has a non-empty description, either directly or inside a oneOf/anyOf branch
/// (utoipa puts descriptions there for Option-like types like Setting<T>).
fn property_has_description(prop_obj: &JsonObject) -> bool {
    prop_obj.get("description").and_then(Value::as_str).is_some_and(|d| !d.trim().is_empty())
        || ["oneOf", "anyOf"].iter().any(|&key| {
            prop_obj.get(key).and_then(Value::as_array).is_some_and(|arr| {
                arr.iter().filter_map(Value::as_object).any(|obj| {
                    obj.get("description")
                        .and_then(Value::as_str)
                        .is_some_and(|d| !d.trim().is_empty())
                })
            })
        })
}

/// Checks that all properties of a schema have a non-empty description.
fn check_schema_properties_have_description(
    openapi: &Value,
    schema: &Value,
    context: &str,
    errors: &mut Vec<String>,
) {
    let Some(properties) = get_schema_properties(openapi, schema) else {
        return;
    };
    for (prop_name, prop_value) in properties {
        let Some(prop_obj) = prop_value.as_object() else {
            continue;
        };
        if !property_has_description(prop_obj) {
            errors
                .push(format!("{}: property \"{}\" is missing a description", context, prop_name));
        }
        // One level of $ref for nested objects
        if let Some(nested_ref) = prop_obj.get("$ref").and_then(|r| r.as_str()) {
            if let Some(resolved) = resolve_ref(openapi, nested_ref) {
                if let Some(nested_props) = resolved.get("properties").and_then(Value::as_object) {
                    for (nested_name, nested_value) in nested_props {
                        let Some(nested_obj) = nested_value.as_object() else {
                            continue;
                        };
                        if !property_has_description(nested_obj) {
                            errors.push(format!(
                                "{}: property \"{}.{}\" is missing a description",
                                context, prop_name, nested_name
                            ));
                        }
                    }
                }
            }
        }
    }
}

/// Checks documentation: parameters have descriptions, 2xx responses have examples, and schema properties have descriptions.
fn check_docs(openapi: &Value) -> Result<()> {
    let paths = get_paths_object(openapi)?;
    let mut errors: Vec<String> = Vec::new();

    for (path, path_item) in paths.iter() {
        let Some(path_item) = path_item.as_object() else { continue };
        for method in HTTP_METHODS {
            let Some(operation) = path_item.get(*method) else { continue };
            check_operation_docs(openapi, path, method, operation, &mut errors);
        }
    }

    if errors.is_empty() {
        println!("OpenAPI documentation check passed.");
        println!("  - Parameters have descriptions");
        println!("  - Request/response schema properties have descriptions");
        println!("  - 2xx responses have examples where applicable");
        println!("  - 401 (except GET /health), 404 (routes with *Uid param, except async 202 routes), and 400 responses have examples");
        Ok(())
    } else {
        errors.sort();
        eprintln!("OpenAPI documentation check failed:\n");
        for e in &errors {
            eprintln!("  - {}", e);
        }
        eprintln!("\nFix the above and re-run the check.");
        anyhow::bail!("{} documentation issue(s) found", errors.len());
    }
}

fn operation_prefix(operation: &Value, method: &str, path: &str) -> String {
    let op_id = operation
        .get("operationId")
        .and_then(Value::as_str)
        .map(String::from)
        .unwrap_or_else(|| format!("{} {}", method, path));
    format!("{} {} ({})", method.to_uppercase(), path, op_id)
}

fn check_delete_no_body(method: &str, operation: &Value, prefix: &str, errors: &mut Vec<String>) {
    if method == "delete" && operation.get("requestBody").is_some() {
        errors.push(format!("{}: DELETE route must not have a request body", prefix));
    }
}

fn check_parameters_descriptions(operation: &Value, prefix: &str, errors: &mut Vec<String>) {
    let params =
        operation.get("parameters").and_then(Value::as_array).map(|a| a.as_slice()).unwrap_or(&[]);
    for param in params {
        let name = param.get("name").and_then(Value::as_str).unwrap_or("(unnamed)");
        let param_in = param.get("in").and_then(Value::as_str).unwrap_or("unknown");
        if param.get("description").and_then(Value::as_str).is_none_or(|s| s.trim().is_empty()) {
            errors.push(format!(
                "{}: parameter \"{}\" ({}) is missing a description",
                prefix, name, param_in
            ));
        }
    }
}

fn check_request_body_schema(
    openapi: &Value,
    operation: &Value,
    prefix: &str,
    errors: &mut Vec<String>,
) {
    if let Some(schema) = operation
        .get("requestBody")
        .and_then(|b| b.get("content"))
        .and_then(|c| c.get("application/json"))
        .and_then(|j| j.get("schema"))
    {
        check_schema_properties_have_description(
            openapi,
            schema,
            &format!("{} request body", prefix),
            errors,
        );
    }
}

fn success_codes_from_responses(responses: Option<&JsonObject>) -> Vec<String> {
    responses
        .map(|r| r.keys().filter(|k| k.starts_with('2')).cloned().collect())
        .unwrap_or_default()
}

fn has_2xx_response_example(responses: Option<&JsonObject>, success_codes: &[String]) -> bool {
    let Some(resps) = responses else { return false };
    success_codes.iter().any(|code| {
        resps
            .get(code)
            .and_then(|r| r.get("content").and_then(|c| c.get("application/json")))
            .is_some_and(|content| {
                content.get("example").is_some()
                    || content
                        .get("examples")
                        .and_then(Value::as_object)
                        .is_some_and(|ex| !ex.is_empty())
            })
    })
}

fn success_responses_have_body(responses: Option<&JsonObject>, success_codes: &[String]) -> bool {
    responses.is_some_and(|r| {
        success_codes.iter().any(|code| {
            r.get(code)
                .and_then(|res| res.get("content").and_then(|c| c.get("application/json")))
                .is_some()
        })
    })
}

fn check_2xx_has_example(
    responses: Option<&JsonObject>,
    success_codes: &[String],
    prefix: &str,
    errors: &mut Vec<String>,
) {
    let has_body = success_responses_have_body(responses, success_codes);
    let has_example = has_2xx_response_example(responses, success_codes);
    if has_body && !has_example {
        errors.push(format!(
            "{}: at least one 2xx response must have an example (response example required)",
            prefix
        ));
    }
}

fn check_401_response(
    path: &str,
    responses: Option<&JsonObject>,
    prefix: &str,
    errors: &mut Vec<String>,
) {
    if path == "/health" {
        return;
    }
    let Some(resps) = responses else { return };
    match resps.get("401") {
        Some(r401) if !response_has_example(r401) => {
            errors.push(format!(
                "{}: response 401 must have an example (e.g. missing_authorization_header)",
                prefix
            ));
        }
        None => {
            errors.push(format!("{}: response 401 is required with an example", prefix));
        }
        _ => {}
    }
}

fn check_404_response(
    path: &str,
    responses: Option<&JsonObject>,
    prefix: &str,
    errors: &mut Vec<String>,
) {
    if !path_has_uid_parameter(path) {
        return;
    }
    let Some(resps) = responses else { return };
    match resps.get("404") {
        Some(r404) if !response_has_example(r404) => {
            errors.push(format!(
                "{}: response 404 must have an example (e.g. resource not found by uid)",
                prefix
            ));
        }
        None if !returns_async_task(resps) => {
            errors.push(format!(
                "{}: response 404 is required for routes with a uid path parameter (e.g. resource not found)",
                prefix
            ));
        }
        _ => {}
    }
}

fn check_400_response(responses: Option<&JsonObject>, prefix: &str, errors: &mut Vec<String>) {
    let Some(r400) = responses.and_then(|r| r.get("400")) else { return };
    if response_has_body(r400) && !response_has_example(r400) {
        errors.push(format!(
            "{}: response 400 must have an example (e.g. error message and code)",
            prefix
        ));
    }
}

fn check_response_schemas(
    openapi: &Value,
    responses: Option<&JsonObject>,
    success_codes: &[String],
    prefix: &str,
    errors: &mut Vec<String>,
) {
    let Some(resps) = responses else { return };
    for code in success_codes {
        let Some(schema) = resps
            .get(code)
            .and_then(|r| r.get("content"))
            .and_then(|c| c.get("application/json"))
            .and_then(|j| j.get("schema"))
        else {
            continue;
        };
        check_schema_properties_have_description(
            openapi,
            schema,
            &format!("{} response {}", prefix, code),
            errors,
        );
    }
}

fn check_operation_docs(
    openapi: &Value,
    path: &str,
    method: &str,
    operation: &Value,
    errors: &mut Vec<String>,
) {
    let prefix = operation_prefix(operation, method, path);
    let responses = operation.get("responses").and_then(Value::as_object);
    let success_codes = success_codes_from_responses(responses);

    check_delete_no_body(method, operation, &prefix, errors);
    check_parameters_descriptions(operation, &prefix, errors);
    check_request_body_schema(openapi, operation, &prefix, errors);
    check_2xx_has_example(responses, &success_codes, &prefix, errors);
    check_401_response(path, responses, &prefix, errors);
    check_404_response(path, responses, &prefix, errors);
    check_400_response(responses, &prefix, errors);
    check_response_schemas(openapi, responses, &success_codes, &prefix, errors);
}

/// Normalizes a path for duplicate detection.
///
/// - Removes leading and trailing slashes
/// - Collapses multiple consecutive slashes into one
fn normalize_path(path: &str) -> String {
    path.split('/').filter(|s| !s.is_empty()).collect::<Vec<_>>().join("/")
}

/// Checks that query parameters in Rust source have explicit `required = true` or `required = false`.
///
/// Scans crates/meilisearch/src for:
/// - Query: structs with `#[into_params(..., parameter_in = Query, ...)]`: every `#[param(...)]` field must contain `required = true` or `required = false`.
fn check_params() -> Result<()> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").context("CARGO_MANIFEST_DIR not set")?;
    let meilisearch_src = Path::new(&manifest_dir)
        .join("../meilisearch/src")
        .canonicalize()
        .context("resolve meilisearch/src path (run from workspace root)")?;

    let mut errors: Vec<String> = Vec::new();

    for entry in walk_rs_files(&meilisearch_src)? {
        let path = entry.path();
        let content =
            std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        let rel = path.strip_prefix(&meilisearch_src).unwrap_or(&path);
        check_query_params_in_file(&content, rel, &mut errors);
    }

    if errors.is_empty() {
        println!("All query parameters have explicit required = true/false.");
        Ok(())
    } else {
        eprintln!("We do not want utoipa to infer whether a parameter is required or not, as that does not correctly cover our documentation needs. You must define it explicitly with required = true or required = false.\n");
        eprintln!(
            "The following parameters are missing explicit required = true or required = false:\n"
        );
        for e in &errors {
            eprintln!("  - {}", e);
        }
        eprintln!("\nFix the above by adding required = true or required = false in the #[param(...)] attribute.");
        anyhow::bail!("{} parameter(s) missing explicit required", errors.len())
    }
}

fn walk_rs_files(dir: &Path) -> Result<Vec<std::fs::DirEntry>> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk_rs_files(&path)?);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(entry);
        }
    }
    Ok(out)
}

/// Extract the content of an attribute: from `#[attr(` to the matching `)`.
fn extract_attr_content(s: &str, open_pos: usize) -> Option<&str> {
    let rest = s.get(open_pos..)?;
    let start = rest.find('(')? + 1;
    let mut depth = 1u32;
    let mut i = start;
    let bytes = rest.as_bytes();
    while i < bytes.len() && depth > 0 {
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    if depth != 0 {
        return None;
    }
    rest.get(start..i - 1)
}

fn has_required_explicit(content: &str) -> bool {
    let content = content.trim();
    content.contains("required = true") || content.contains("required = false")
}

/// For a struct body, find every field (pub or private). For each, the "block above" is
/// the lines between the previous field and this one. Check that block contains required = true/false.
fn check_struct_fields_have_required(
    body: &str,
    struct_name: &str,
    kind: &str,
    rel_path: &Path,
    errors: &mut Vec<String>,
) {
    let lines: Vec<&str> = body.lines().collect();
    let mut block_above_lines: Vec<&str> = Vec::new();

    for line in &lines {
        let trimmed = line.trim();
        let field_name: Option<&str> = if let Some(after_pub) = trimmed.strip_prefix("pub ") {
            let after_pub = after_pub.trim_start();
            let end = after_pub
                .find(|c: char| !c.is_alphanumeric() && c != '_')
                .unwrap_or(after_pub.len());
            let name = after_pub[..end].trim();
            if !name.is_empty()
                && after_pub.get(end..).is_none_or(|s| s.trim_start().starts_with(':'))
            {
                Some(name)
            } else {
                None
            }
        } else if let Some(colon_pos) = trimmed.find(':') {
            let before_colon = trimmed[..colon_pos].trim();
            if !before_colon.is_empty()
                && before_colon.chars().all(|c| c.is_alphanumeric() || c == '_')
                && !before_colon.eq("pub")
            {
                Some(before_colon)
            } else {
                None
            }
        } else {
            None
        };

        if let Some(name) = field_name {
            let block_above_str = block_above_lines.join("\n");
            let block_above = block_above_str.trim();
            if !has_required_explicit(block_above) {
                errors.push(format!(
                    "{}: {} struct `{}` has parameter `{}` without required = true/false in the attributes above it",
                    rel_path.display(),
                    kind,
                    struct_name,
                    name
                ));
            }
            block_above_lines.clear();
        } else {
            block_above_lines.push(line);
        }
    }
}

/// Check query param structs: #[into_params(..., parameter_in = Query, ...)] and then every #[param(...)] must have required.
fn check_query_params_in_file(content: &str, rel_path: &Path, errors: &mut Vec<String>) {
    let mut i = 0;
    while let Some(pos) = content[i..].find("#[into_params(") {
        let abs_pos = i + pos;
        let attr = match extract_attr_content(content, abs_pos + 2) {
            Some(a) => a,
            None => {
                i = abs_pos + 1;
                continue;
            }
        };
        if !attr.contains("parameter_in") || !attr.contains("Query") {
            i = abs_pos + 1;
            continue;
        }
        let into_params_prefix_len = "#[into_params(".len();
        let after_attr_offset = abs_pos + into_params_prefix_len + attr.len() + 2;
        let after_attr_slice = content.get(after_attr_offset..).unwrap_or("");
        let (struct_start, name_offset) = if let Some(p) = after_attr_slice.find("pub struct ") {
            (after_attr_offset + p, "pub struct ".len())
        } else if let Some(p) = after_attr_slice.find("struct ") {
            (after_attr_offset + p, "struct ".len())
        } else {
            i = abs_pos + 1;
            continue;
        };
        let name_start = struct_start + name_offset;
        let name_end = content[name_start..]
            .find(|c: char| !c.is_alphanumeric() && c != '_')
            .map(|p| name_start + p)
            .unwrap_or(content.len());
        let struct_name = content[name_start..name_end].trim();
        let brace =
            content[struct_start..].find('{').map(|p| struct_start + p).unwrap_or(struct_start);
        let body = match extract_brace_content(content, brace) {
            Some(b) => b,
            None => {
                i = abs_pos + 1;
                continue;
            }
        };
        check_struct_fields_have_required(body, struct_name, "query", rel_path, errors);
        i = struct_start + 1;
    }
}

/// Extract content inside `{ ... }` starting at the opening brace.
fn extract_brace_content(s: &str, open_brace_pos: usize) -> Option<&str> {
    let rest = s.get(open_brace_pos..)?;
    if !rest.starts_with('{') {
        return None;
    }
    let mut depth = 1u32;
    let mut i = 1;
    let bytes = rest.as_bytes();
    while i < bytes.len() && depth > 0 {
        match bytes[i] {
            b'{' => depth += 1,
            b'}' => depth -= 1,
            _ => {}
        }
        i += 1;
    }
    if depth != 0 {
        return None;
    }
    rest.get(1..i - 1)
}

/// Mirrors each request body's media type `example` onto its `schema.example`.
///
/// utoipa emits `request_body(example = ...)` as `content.<mime>.example`. Both
/// locations are valid OpenAPI, but `schema.example` is the one most renderers
/// and code generators read first, so an example that lives only on the media
/// type goes unused by much of the tooling. The original is left in place.
fn mirror_request_body_examples(openapi: &mut Value) {
    let Some(paths) = openapi.get_mut("paths").and_then(Value::as_object_mut) else { return };

    for path_item in paths.values_mut() {
        for method in HTTP_METHODS {
            let Some(content) = path_item
                .get_mut(*method)
                .and_then(|operation| operation.get_mut("requestBody"))
                .and_then(|body| body.get_mut("content"))
                .and_then(Value::as_object_mut)
            else {
                continue;
            };

            for media_type in content.values_mut() {
                let Some(example) = media_type.get("example").cloned() else { continue };
                let Some(schema) = media_type.get_mut("schema").and_then(Value::as_object_mut)
                else {
                    continue;
                };

                schema.entry("example").or_insert(example);
            }
        }
    }
}

/// Collapses `oneOf` branches that are single-value string enums into one branch.
///
/// utoipa emits one `oneOf` branch per unit variant of a Rust enum, each a
/// single-value `enum`. `oneOf: [{enum: ["a"]}, {enum: ["b"]}]` accepts exactly
/// the same values as `enum: ["a", "b"]`, but API reference renderers only
/// expand the first branch, so the reference advertises a single value out of
/// several. `rankingRules` for instance listed `words` as its only option.
fn collapse_single_value_enums(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(collapse_single_value_enums),
        Value::Object(object) => {
            object.values_mut().for_each(collapse_single_value_enums);
            collapse_enum_union(object);
        }
        _ => {}
    }
}

/// Merges the single-value string enum branches of `object`'s `oneOf` into one.
///
/// Branches that are not single-value string enums (`Asc(String)` on
/// `RankingRuleView`, the `null` branch of an `Option`) keep their position
/// relative to the merged one. Per-branch descriptions are kept, merged into a
/// Markdown list.
fn collapse_enum_union(object: &mut JsonObject) {
    let Some(branches) = object.get("oneOf").and_then(Value::as_array) else { return };
    if branches.iter().filter_map(single_value_enum).nth(1).is_none() {
        return;
    }

    let mut values = Vec::new();
    let mut descriptions = Vec::new();
    for (branch, name) in branches.iter().filter_map(|b| Some((b, single_value_enum(b)?))) {
        if let Some(description) = branch.get("description").and_then(Value::as_str).map(str::trim)
        {
            descriptions.push(format!("- `{name}`: {description}"));
        }
        values.push(Value::String(name.to_string()));
    }

    let mut merged = JsonObject::new();
    merged.insert("type".to_string(), Value::String("string".to_string()));
    merged.insert("enum".to_string(), Value::Array(values));
    if !descriptions.is_empty() {
        merged.insert("description".to_string(), Value::String(descriptions.join("\n")));
    }

    // The merged branch takes the place of the first collapsed one; `take` makes
    // every later collapsible branch yield `None` and drop out.
    let mut merged = Some(Value::Object(merged));
    let mut collapsed: Vec<Value> = branches
        .iter()
        .filter_map(|branch| match single_value_enum(branch) {
            Some(_) => merged.take(),
            None => Some(branch.clone()),
        })
        .collect();

    // A single remaining branch no longer needs the `oneOf` wrapper.
    if let [Value::Object(only)] = collapsed.as_mut_slice() {
        let only = std::mem::take(only);
        object.remove("oneOf");
        for (key, branch_value) in only {
            object.entry(key).or_insert(branch_value);
        }
    } else {
        object.insert("oneOf".to_string(), Value::Array(collapsed));
    }
}

/// Returns the single value of a branch shaped like `{"type": "string", "enum": ["x"]}`.
///
/// Branches carrying anything else that constrains the value (`format`,
/// `pattern`, ...) are rejected, so collapsing never drops a constraint.
fn single_value_enum(branch: &Value) -> Option<&str> {
    let branch = branch.as_object()?;
    if branch.keys().any(|key| !matches!(key.as_str(), "type" | "enum" | "description" | "title")) {
        return None;
    }
    if branch.get("type")?.as_str()? != "string" {
        return None;
    }
    match branch.get("enum")?.as_array()?.as_slice() {
        [Value::String(value)] => Some(value),
        _ => None,
    }
}

/// Applies the Markdown line-break rules to every `description` of the spec.
///
/// utoipa copies a doc comment into the spec verbatim, keeping the line breaks
/// that only exist to fit the Rust line-length budget, and the API reference
/// renders each of them literally. A paragraph written over four source lines
/// is then published over four ragged lines. Markdown reads those breaks the
/// other way around: a single break inside a paragraph is a space, and a blank
/// line is what separates two paragraphs, published as one empty line however
/// many blank lines the source has.
///
/// Descriptions under `example` and `default` are left alone: those hold
/// payloads, so a `description` field inside one belongs to the data rather
/// than to the documentation.
fn normalize_descriptions(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(normalize_descriptions),
        Value::Object(object) => {
            for (key, child) in object.iter_mut() {
                match (key.as_str(), child) {
                    ("example" | "default", _) => {}
                    ("description", Value::String(description)) => {
                        *description = reflow_markdown(description)
                    }
                    (_, child) => normalize_descriptions(child),
                }
            }
        }
        _ => {}
    }
}

/// Joins the lines Markdown joins and keeps the breaks Markdown keeps.
///
/// Soft-wrapped lines are joined back into the single line they describe, and
/// any run of blank lines becomes the single empty line that separates two
/// paragraphs in Markdown. Block structure keeps its own lines: list items,
/// headings, tables, blockquotes and fenced code blocks, whose content is left
/// byte for byte as it was written.
fn reflow_markdown(description: &str) -> String {
    let mut reflowed = String::new();
    // Whether a blank line was seen since the last line of text.
    let mut blank_line = false;
    // Whether the block being built is a paragraph the next line can continue.
    let mut open = false;
    let mut in_code_block = false;

    for raw in description.lines() {
        // Inside a fence every line is content, blank ones included, and its
        // indentation is part of the code sample.
        if in_code_block {
            reflowed.push('\n');
            reflowed.push_str(raw);
            in_code_block = !raw.trim_start().starts_with("```");
            continue;
        }

        // A hard break asks for the break explicitly, and is the one case where
        // the trailing whitespace of a line carries a meaning.
        let hard_break = raw.ends_with("  ") || raw.trim_end().ends_with('\\');
        let line = raw.trim_end();
        let content = line.trim_start();

        // A blank line ends the block and separates it from the next one. Those
        // leading the description have nothing to separate.
        if content.is_empty() {
            blank_line |= !reflowed.is_empty();
            open = false;
            continue;
        }

        if open && !opens_block(content) {
            reflowed.push(' ');
            reflowed.push_str(content);
        } else {
            // Blocks separated by blank lines get one empty line between them, and
            // two blocks the author did not separate still get the one break
            // their structure implies.
            if !reflowed.is_empty() {
                reflowed.push_str(if blank_line { "\n\n" } else { "\n" });
            }
            reflowed.push_str(line);
        }
        blank_line = false;

        in_code_block = content.starts_with("```");
        // A fence, a heading and a table row own their line: none of them is
        // continued by whatever follows.
        open = !in_code_block && !hard_break && !owns_its_line(content);
    }

    reflowed
}

/// Returns true when the line opens a block of its own instead of continuing
/// the sentence above it.
fn opens_block(line: &str) -> bool {
    line.starts_with(['#', '|', '>']) || line.starts_with("```") || is_list_item(line)
}

/// Returns true for the lines no following line may be joined onto.
fn owns_its_line(line: &str) -> bool {
    line.starts_with(['#', '|'])
}

/// Returns true for `- item`, `* item`, `+ item`, `1. item` and `1) item`.
fn is_list_item(line: &str) -> bool {
    if let Some(rest) = line.strip_prefix(['-', '*', '+']) {
        return rest.starts_with(' ');
    }
    let rest = line.trim_start_matches(|c: char| c.is_ascii_digit());
    rest.len() < line.len() && (rest.starts_with(". ") || rest.starts_with(") "))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// `FilterableAttributesRule` orders its variants so the object one comes
    /// first; reordering them back silently empties the reference's body
    /// section, so pin the generated shape here where it is observable.
    #[test]
    fn test_filterable_attributes_rule_lists_the_object_variant_first() {
        let openapi: Value = serde_json::to_value(MeilisearchApi::openapi()).unwrap();
        let rule = &openapi["components"]["schemas"]["FilterableAttributesRule"];

        let first = &rule["oneOf"][0];
        assert_eq!(
            first["$ref"], "#/components/schemas/FilterableAttributesPatterns",
            "the object variant must stay first, got {first}"
        );
    }

    #[test]
    fn test_collapse_single_value_enums() {
        let mut schema = json!({
            "oneOf": [
                {"type": "string", "description": "First rule.", "enum": ["words"]},
                {"type": "string", "description": "Second rule.", "enum": ["typo"]},
                {"type": "object", "required": ["asc"], "properties": {"asc": {"type": "string"}}}
            ]
        });

        collapse_single_value_enums(&mut schema);

        let branches = schema["oneOf"].as_array().unwrap();
        // The two single-value enums merge, in place of the first one; the
        // object branch is untouched and keeps its position after them.
        assert_eq!(branches.len(), 2);
        assert_eq!(branches[0]["enum"], json!(["words", "typo"]));
        assert_eq!(branches[0]["description"], "- `words`: First rule.\n- `typo`: Second rule.");
        assert_eq!(branches[1]["properties"]["asc"]["type"], "string");
    }

    #[test]
    fn test_collapse_single_value_enums_drops_the_union_when_alone() {
        let mut schema = json!({
            "oneOf": [
                {"type": "string", "enum": ["byWord"]},
                {"type": "string", "enum": ["byAttribute"]}
            ]
        });

        collapse_single_value_enums(&mut schema);

        assert!(schema.get("oneOf").is_none(), "a lone branch needs no oneOf wrapper");
        assert_eq!(schema["type"], "string");
        assert_eq!(schema["enum"], json!(["byWord", "byAttribute"]));
    }

    #[test]
    fn test_collapse_single_value_enums_leaves_other_unions_alone() {
        // Nullable `Option<T>`: the null branch is not a single-value string enum.
        let nullable = json!({
            "oneOf": [{"type": "null"}, {"$ref": "#/components/schemas/Foo"}]
        });
        // A branch carrying a constraint beyond the value must never be merged.
        let constrained = json!({
            "oneOf": [
                {"type": "string", "enum": ["a"], "format": "date"},
                {"type": "string", "enum": ["b"]}
            ]
        });

        for original in [nullable, constrained] {
            let mut schema = original.clone();
            collapse_single_value_enums(&mut schema);
            assert_eq!(schema, original);
        }
    }

    #[test]
    fn test_collapse_single_value_enums_recurses() {
        let mut openapi = json!({
            "components": {
                "schemas": {
                    "Outer": {
                        "type": "object",
                        "properties": {
                            "inner": {
                                "oneOf": [
                                    {"type": "string", "enum": ["a"]},
                                    {"type": "string", "enum": ["b"]}
                                ]
                            }
                        }
                    }
                }
            }
        });

        collapse_single_value_enums(&mut openapi);

        let inner = &openapi["components"]["schemas"]["Outer"]["properties"]["inner"];
        assert_eq!(inner["enum"], json!(["a", "b"]));
    }

    #[test]
    fn test_mirror_request_body_examples() {
        let mut openapi = json!({
            "paths": {
                "/settings/stop-words": {
                    "put": {
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    "schema": {"type": "array", "items": {"type": "string"}},
                                    "example": ["of", "the"]
                                }
                            }
                        }
                    },
                    "get": { "summary": "no request body" }
                },
                "/settings/pagination": {
                    "patch": {
                        "requestBody": {
                            "content": {
                                "application/json": {
                                    // schema already has an example: it must be preserved
                                    "schema": {"type": "object", "example": {"maxTotalHits": 50}},
                                    "example": {"maxTotalHits": 2000}
                                }
                            }
                        }
                    }
                },
                "/health": { "get": { "summary": "no request body" } }
            }
        });

        mirror_request_body_examples(&mut openapi);

        let media = |path: &str, method: &str| -> Value {
            openapi["paths"][path][method]["requestBody"]["content"]["application/json"].clone()
        };

        // The media type example is copied onto the schema and left in place.
        let stop_words = media("/settings/stop-words", "put");
        assert_eq!(stop_words["schema"]["example"], json!(["of", "the"]));
        assert_eq!(stop_words["example"], json!(["of", "the"]));

        // An example already on the schema is never overwritten.
        let pagination = media("/settings/pagination", "patch");
        assert_eq!(pagination["schema"]["example"], json!({"maxTotalHits": 50}));
    }

    #[test]
    fn test_normalize_path() {
        assert_eq!(normalize_path("/indexes"), "indexes");
        assert_eq!(normalize_path("/indexes/"), "indexes");
        assert_eq!(normalize_path("indexes"), "indexes");
        assert_eq!(normalize_path("/indexes/{indexUid}"), "indexes/{indexUid}");
        assert_eq!(normalize_path("indexes//{indexUid}"), "indexes/{indexUid}");
        assert_eq!(normalize_path("/indexes//{indexUid}/compact"), "indexes/{indexUid}/compact");
        assert_eq!(normalize_path("//indexes///compact//"), "indexes/compact");
    }

    #[test]
    fn test_routes_missing_operation_field() {
        let openapi = json!({
            "paths": {
                "/indexes": {
                    "get": { "summary": "List indexes", "description": "List all indexes." },
                    "post": { "summary": "Create an index" }
                },
                "/health": {
                    "get": { "summary": "Get health", "description": "  " }
                }
            }
        });
        let paths = get_paths_object(&openapi).unwrap();

        assert!(routes_missing_operation_field(paths, "summary").is_empty());
        assert_eq!(
            routes_missing_operation_field(paths, "description"),
            vec!["GET /health", "POST /indexes"]
        );
    }

    #[test]
    fn test_check_path_issues_valid() {
        let openapi = json!({
            "paths": {
                "/indexes": {},
                "/indexes/{indexUid}": {},
                "/indexes/{indexUid}/documents": {},
                "/indexes/{indexUid}/compact": {}
            }
        });

        let result = check_path_issues(&openapi);
        assert!(result.is_ok());
    }

    #[test]
    fn test_check_path_issues_missing_leading_slash() {
        let openapi = json!({
            "paths": {
                "/indexes": {},
                "indexes/{indexUid}": {}
            }
        });

        let result = check_path_issues(&openapi);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("path issue"));
    }

    #[test]
    fn test_check_path_issues_double_slash() {
        let openapi = json!({
            "paths": {
                "/indexes": {},
                "/indexes//{indexUid}/compact": {}
            }
        });

        let result = check_path_issues(&openapi);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("path issue"));
    }

    #[test]
    fn test_check_path_issues_duplicate_routes() {
        let openapi = json!({
            "paths": {
                "/indexes/{indexUid}/compact": {},
                "indexes//{indexUid}/compact": {}
            }
        });

        let result = check_path_issues(&openapi);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        // Should report at least the duplicate issue (and possibly the missing slash and double slash)
        assert!(err.contains("path issue"));
    }

    #[test]
    fn test_check_struct_fields_missing_required() {
        let body = r#"
    /// Doc
    #[deserr(default)]
    pub q: Option<String>,
    #[param(value_type = usize)]
    pub limit: usize,
"#;
        let mut errors = Vec::new();
        check_struct_fields_have_required(
            body,
            "SearchQuery",
            "body",
            Path::new("search/mod.rs"),
            &mut errors,
        );
        assert!(
            !errors.is_empty(),
            "expected errors when no required = true/false in block above pub, got: {:?}",
            errors
        );
        assert!(errors[0].contains("parameter `q`"));
        assert!(errors[1].contains("parameter `limit`"));
    }

    #[test]
    fn test_check_struct_fields_with_required() {
        let body = r#"
    #[schema(required = false)]
    pub q: Option<String>,
    #[param(required = true, value_type = usize)]
    pub limit: usize,
"#;
        let mut errors = Vec::new();
        check_struct_fields_have_required(
            body,
            "SearchQuery",
            "body",
            Path::new("search/mod.rs"),
            &mut errors,
        );
        assert!(errors.is_empty(), "expected no errors when required is explicit: {:?}", errors);
    }

    /// A doc comment wrapped to fit the Rust line-length budget describes one
    /// paragraph, and Markdown reads its breaks as spaces.
    #[test]
    fn test_reflow_markdown_joins_a_wrapped_paragraph() {
        let wrapped = "Precedence of the rule. Lower numeric values take precedence over higher\nones. If omitted, the rule has the lowest precedence.";

        assert_eq!(
            reflow_markdown(wrapped),
            "Precedence of the rule. Lower numeric values take precedence over higher ones. If omitted, the rule has the lowest precedence."
        );
    }

    /// A blank line separates two paragraphs, and Markdown reads any number of
    /// them as that single separation.
    #[test]
    fn test_reflow_markdown_separates_paragraphs_with_one_empty_line() {
        for spaced in [
            "First paragraph.\n\nSecond one.",
            "First paragraph.\n\n\nSecond one.",
            "First paragraph.\n\n\n\n\nSecond one.",
        ] {
            assert_eq!(reflow_markdown(spaced), "First paragraph.\n\nSecond one.");
        }
    }

    /// The blank lines around the description separate it from nothing.
    #[test]
    fn test_reflow_markdown_drops_the_surrounding_blank_lines() {
        assert_eq!(reflow_markdown("\n\n\nOne sentence.\n\n\n"), "One sentence.");
    }

    /// Breaks that Markdown gives a meaning to must survive, or the reference
    /// would publish lists and code samples flattened into prose.
    #[test]
    fn test_reflow_markdown_keeps_block_structure() {
        for description in [
            "One sentence on a single line.",
            "Conflicts are resolved like this:\n- the smallest number wins\n- ties are ordered by precedence",
            "Steps:\n1. first\n2. second",
            "# Heading\nBody of the section.",
            "| column | other |\n| --- | --- |\n| a | b |",
            "Example:\n```json\n{\n  \"precedence\": 10,\n\n  \"position\": 1\n}\n```",
            "> a quoted line\n> a second quoted line",
        ] {
            assert_eq!(
                reflow_markdown(description),
                description,
                "a deliberate break was dropped in {description:?}"
            );
        }
    }

    /// Two trailing spaces are a hard break, the one case where the trailing
    /// whitespace of a line carries a meaning.
    #[test]
    fn test_reflow_markdown_keeps_a_hard_break() {
        assert_eq!(
            reflow_markdown("An explicit line break  \nfollowed by its continuation."),
            "An explicit line break\nfollowed by its continuation."
        );
    }

    /// A list item wrapped over two lines is a wrapped sentence like any other:
    /// the renderer would otherwise break the bullet in half.
    #[test]
    fn test_reflow_markdown_joins_a_wrapped_list_item() {
        let wrapped = "Conflicts:\n- if the same document is selected by several rules, the smallest\n  number wins\n- otherwise the order is stable";

        assert_eq!(
            reflow_markdown(wrapped),
            "Conflicts:\n- if the same document is selected by several rules, the smallest number wins\n- otherwise the order is stable"
        );
    }

    /// `example` and `default` hold request and response payloads: a
    /// `description` field inside one is the data's, not the reference's.
    #[test]
    fn test_normalize_descriptions_leaves_payloads_alone() {
        let mut spec = json!({
            "components": {
                "schemas": {
                    "Rule": {
                        "description": "A rule.\nWrapped over two lines.",
                        "properties": {
                            "description": {"description": "Human readable name of\nthe rule."}
                        },
                        "example": {"description": "Black Friday\nrules"},
                        "default": {"description": "None\nset"}
                    }
                }
            }
        });

        normalize_descriptions(&mut spec);

        let rule = &spec["components"]["schemas"]["Rule"];
        assert_eq!(rule["description"], "A rule. Wrapped over two lines.");
        assert_eq!(
            rule["properties"]["description"]["description"],
            "Human readable name of the rule."
        );
        assert_eq!(rule["example"]["description"], "Black Friday\nrules");
        assert_eq!(rule["default"]["description"], "None\nset");
    }

    /// Descriptions sit in three distant regions of the document, and the
    /// reference publishes all three. A walk that stops short of one of them
    /// leaves its descriptions ragged without failing anything else.
    #[test]
    fn test_generated_spec_is_reflowed_in_every_region() {
        let mut before: Value = serde_json::to_value(MeilisearchApi::openapi()).unwrap();
        // Tag descriptions are single sentences, so one is wrapped to give the
        // pass something to reflow there.
        before["tags"][0]["description"] = "A tag description\nwrapped over two lines.".into();
        let mut after = before.clone();
        normalize_descriptions(&mut after);

        for region in ["paths", "components", "tags"] {
            assert_ne!(
                after[region], before[region],
                "the pass left `{region}` untouched, so it never walked into it"
            );
        }
    }
}
