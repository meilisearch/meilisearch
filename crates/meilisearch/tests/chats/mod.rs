use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::common::Server;
use crate::json;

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
