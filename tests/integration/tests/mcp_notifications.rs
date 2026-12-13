//! MCP Streamable HTTP: a JSON-RPC notification (no `id`) is answered `202 Accepted` with an empty
//! body. Strict clients (rmcp, used by goose) reject a 200 with a body on
//! `notifications/initialized` and fall back to an OAuth flow that stalls their start.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use ecphoria_core::{CoreConfig, EcphoriaEngine};
use tower::ServiceExt;

async fn router() -> axum::Router {
    let mut config = CoreConfig::in_memory();
    config.memory.episodic.db_path = ":memory:".into();
    config.memory.state.db_path = ":memory:".into();
    config.memory.cognition.db_path = ":memory:".into();
    let engine = Arc::new(EcphoriaEngine::new(config).await.unwrap());
    let gw = ecphoria_gateway::server::GatewayConfig::default();
    ecphoria_gateway::rest::router_with_engine_and_auth(engine, None, None, None, &gw)
}

async fn post_mcp(app: &axum::Router, body: &str) -> (StatusCode, Vec<u8>) {
    let req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .body(Body::from(body.to_owned()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, bytes.to_vec())
}

#[tokio::test]
async fn an_initialized_notification_is_accepted_with_an_empty_body() {
    let app = router().await;
    let (status, body) = post_mcp(
        &app,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(
        body.is_empty(),
        "a notification gets no body, got {:?}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn any_notification_is_accepted_and_a_request_still_gets_its_answer() {
    let app = router().await;
    let (status, body) = post_mcp(
        &app,
        r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.is_empty());

    // An unknown method WITH an id is still a request: it gets its JSON-RPC error.
    let (status, body) = post_mcp(
        &app,
        r#"{"jsonrpc":"2.0","id":7,"method":"nope","params":{}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["id"], 7);
    assert_eq!(v["error"]["code"], -32601);
}
