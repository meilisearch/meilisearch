use std::sync::atomic::{AtomicUsize, Ordering};

use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::common::Server;
use crate::json;

fn sse_response(chunks: &[serde_json::Value]) -> ResponseTemplate {
    let mut body = String::new();
    for chunk in chunks {
        body.push_str("data: ");
        body.push_str(&serde_json::to_string(chunk).unwrap());
        body.push_str("\n\n");
    }
    body.push_str("data: [DONE]\n\n");
    ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")
}

fn chat_chunk(delta: serde_json::Value, finish_reason: Option<&str>) -> serde_json::Value {
    serde_json::json!({
        "id": "chatcmpl-regression",
        "object": "chat.completion.chunk",
        "created": 1700000000,
        "model": "gpt-4o-mini",
        "choices": [{
            "index": 0,
            "delta": delta,
            "finish_reason": finish_reason,
        }],
    })
}

async fn configure_chat_workspace(server: &Server, mock_server: &MockServer) {
    let (response, code) = server.set_features(json!({ "chatCompletions": true })).await;
    assert_eq!(200, code, "could not enable the `chatCompletions` feature: {response}");

    // `Config::new` appends `/chat/completions` to the configured base URL, so the mock
    // endpoint is served at `/v1/chat/completions`.
    let (response, code) = server
        .service
        .patch(
            "/chats/my-workspace/settings",
            json!({
                "source": "openAi",
                "apiKey": "sk-fake",
                "baseUrl": format!("{}/v1", mock_server.uri()),
            }),
        )
        .await;
    assert_eq!(200, code, "could not configure the chat workspace: {response}");
}

/// Regression test for <https://github.com/meilisearch/meilisearch/issues/6803>.
///
/// Without a master key, requests without an `Authorization` header are accepted by the
/// authentication extractor with the default filters. The streamed chat completions endpoint
/// must then not panic when it cannot extract a bearer token, and the request must still be
/// forwarded to the configured LLM endpoint.
#[actix_rt::test]
async fn chat_completions_without_master_key_and_authorization_header() {
    let mock_server = MockServer::start().await;

    // Minimal valid OpenAI SSE stream: a chunk containing both the content and a `stop`
    // finish reason, followed by the `[DONE]` sentinel so that the background task ends
    // and closes the response stream.
    let sse_body = concat!(
        "data: {\"id\":\"chatcmpl-regression\",\"object\":\"chat.completion.chunk\",",
        "\"created\":1700000000,\"model\":\"gpt-4o-mini\",",
        "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"},",
        "\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(sse_body.as_bytes().to_vec(), "text/event-stream"),
        )
        .expect(1)
        .mount(&mock_server)
        .await;

    // `Server::new()` does not configure a master key.
    let server = Server::new().await;

    configure_chat_workspace(&server, &mock_server).await;

    // Deliberately do not set an `Authorization` header: without a master key this request
    // is authorized, and the handler must not unwrap the absent token.
    let (response, code) = server
        .service
        .post(
            "/chats/my-workspace/chat/completions",
            json!({
                "model": "gpt-4o-mini",
                "stream": true,
                "messages": [{ "role": "user", "content": "hello" }],
            }),
        )
        .await;
    assert_eq!(
        200, code,
        "unauthenticated chat completions failed without a master key: {response}"
    );

    // Prove the request actually reached the LLM endpoint (rather than failing before the
    // call) and that the workspace configuration was applied to it.
    mock_server.verify().await;
    let requests = mock_server.received_requests().await.expect("request recording is enabled");
    assert_eq!(1, requests.len(), "expected exactly one request to the LLM endpoint");

    let request = &requests[0];
    assert_eq!("POST", request.method.as_str());
    assert_eq!("/v1/chat/completions", request.url.path());
    assert_eq!(
        Some("Bearer sk-fake"),
        request.headers.get("authorization").and_then(|value| value.to_str().ok()),
        "the workspace API key must be forwarded to the LLM endpoint"
    );

    let body: serde_json::Value =
        request.body_json().expect("the request sent to the LLM endpoint must be valid JSON");
    assert_eq!(serde_json::json!("gpt-4o-mini"), body["model"]);
    assert_eq!(serde_json::json!(true), body["stream"]);
    let messages = body["messages"].as_array().expect("`messages` must be an array");
    assert!(
        messages.iter().any(|message| message["role"] == "user" && message["content"] == "hello"),
        "the original user message must be forwarded to the LLM endpoint: {messages:?}"
    );
}

/// A non-streamed request on an instance without a master key or an `Authorization` header
/// must take the explicit unimplemented response path instead of panicking or contacting
/// the configured LLM.
///
/// `non_streamed_chat` currently returns before it reads the optional bearer token, so this
/// guards the routing behavior while that branch remains unimplemented.
#[actix_rt::test]
async fn chat_completions_non_streamed_without_master_key_and_authorization_header() {
    let mock_server = MockServer::start().await;
    // `Server::new()` does not configure a master key.
    let server = Server::new().await;
    configure_chat_workspace(&server, &mock_server).await;

    // Deliberately do not set an `Authorization` header and explicitly select the
    // non-streamed path.
    let (response, code) = server
        .service
        .post(
            "/chats/my-workspace/chat/completions",
            json!({
                "model": "gpt-4o-mini",
                "stream": false,
                "messages": [{ "role": "user", "content": "hello" }],
            }),
        )
        .await;
    assert_eq!(
        501, code,
        "a non-streamed chat request must return the explicit unimplemented error: {response}"
    );
    assert_eq!(
        "unimplemented_non_streaming_chat_completions", response["code"],
        "unexpected error response: {response}"
    );
    assert_eq!(
        "Non-streamed chat completions is not implemented", response["message"],
        "unexpected error response: {response}"
    );
    assert_eq!("invalid_request", response["type"], "unexpected error response: {response}");

    let requests = mock_server.received_requests().await.expect("request recording is enabled");
    assert!(requests.is_empty(), "a non-streamed request must not reach the LLM: {requests:?}");
}

/// An unauthenticated request on an instance without a master key must also be able to
/// complete an internal search when the LLM responds with a `_meiliSearchInIndex` tool call.
#[actix_rt::test]
async fn chat_completions_search_tool_call_without_master_key_and_authorization_header() {
    const CALL_ID: &str = "call_meili_search";

    let search_arguments = serde_json::json!({
        "index_uid": "movies",
        "q": "godfather",
        "filter": "",
    })
    .to_string();

    // The first response asks Meilisearch to search. The second call receives the search
    // result as a `tool` message and must be the final assistant answer.
    let tool_call_response = sse_response(&[
        chat_chunk(
            serde_json::json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "index": 0,
                    "id": CALL_ID,
                    "type": "function",
                    "function": {
                        "name": "_meiliSearchInIndex",
                        "arguments": search_arguments,
                    },
                }],
            }),
            None,
        ),
        chat_chunk(serde_json::json!({}), Some("tool_calls")),
    ]);
    let final_response = sse_response(&[chat_chunk(
        serde_json::json!({
            "role": "assistant",
            "content": "The Godfather is a 1972 crime film.",
        }),
        Some("stop"),
    )]);

    let mock_server = MockServer::start().await;
    let request_count = AtomicUsize::new(0);
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(move |_: &wiremock::Request| {
            if request_count.fetch_add(1, Ordering::SeqCst) == 0 {
                tool_call_response.clone()
            } else {
                final_response.clone()
            }
        })
        .expect(2)
        .mount(&mock_server)
        .await;

    // `Server::new()` does not configure a master key.
    let server = Server::new().await;
    configure_chat_workspace(&server, &mock_server).await;

    let (task, code) = server
        .index("movies")
        .add_documents(
            json!([
                {
                    "id": 1,
                    "title": "The Godfather",
                    "overview": "A crime family is led by Don Vito Corleone.",
                }
            ]),
            Some("id"),
        )
        .await;
    assert_eq!(202, code, "could not add documents: {task}");
    server.wait_task(task.uid()).await.succeeded();

    // Deliberately do not set an `Authorization` header. Without a master key, Meilisearch
    // authorizes the request and must use an empty token for the internal search as well.
    let (response, code) = server
        .service
        .post(
            "/chats/my-workspace/chat/completions",
            json!({
                "model": "gpt-4o-mini",
                "stream": true,
                "messages": [{ "role": "user", "content": "Tell me about The Godfather." }],
            }),
        )
        .await;
    assert_eq!(
        200, code,
        "unauthenticated search tool call failed without a master key: {response}"
    );

    mock_server.verify().await;
    let requests = mock_server.received_requests().await.expect("request recording is enabled");
    assert_eq!(2, requests.len(), "expected one tool-call request and one follow-up request");

    let first_request: serde_json::Value =
        requests[0].body_json().expect("the tool-call request must be valid JSON");
    let tools = first_request["tools"].as_array().expect("the search tool must be advertised");
    let search_tool = tools
        .iter()
        .find(|tool| tool["function"]["name"] == "_meiliSearchInIndex")
        .expect("the request must advertise the internal search tool");
    let index_uids = search_tool["function"]["parameters"]["properties"]["index_uid"]["enum"]
        .as_array()
        .expect("the search tool must list the existing indexes");
    assert!(
        index_uids.iter().any(|uid| uid == "movies"),
        "the search tool must include the `movies` index: {index_uids:?}"
    );

    let second_request: serde_json::Value =
        requests[1].body_json().expect("the follow-up request must be valid JSON");
    let messages = second_request["messages"].as_array().expect("`messages` must be an array");
    let tool_result = messages
        .iter()
        .find(|message| message["role"] == "tool")
        .expect("the search result must be sent back to the LLM as a tool message");
    assert_eq!(serde_json::json!(CALL_ID), tool_result["tool_call_id"]);
    let tool_result =
        tool_result["content"].as_str().expect("the tool message content must be a string");
    assert!(
        tool_result.contains("The Godfather"),
        "the tool message must contain the matching document: {tool_result}"
    );
    assert!(
        !tool_result.contains("the search tool call failed"),
        "the internal search must succeed without a master key: {tool_result}"
    );
}
