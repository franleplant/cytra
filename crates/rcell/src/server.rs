//! The two listeners: the public one (every request goes to the worker entry
//! point) and the internal one (peer dispatch and operator routes). Keep the
//! internal listener on a private network, as with celld.

use crate::node::Node;
use crate::types::{HttpReq, PeerDispatch};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use std::sync::Arc;

const MAX_BODY: usize = 100 << 20;

pub fn public_router(node: Arc<Node>) -> Router {
    Router::new()
        .fallback(public)
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(node)
}

async fn public(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    if node.is_fenced() {
        return (StatusCode::SERVICE_UNAVAILABLE, "node is fenced").into_response();
    }
    let Some(app) = node.app() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "no deployment loaded (run `rcell deploy`)").into_response();
    };
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, MAX_BODY).await {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let url = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "/".into());
    let headers = parts
        .headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();
    let req = HttpReq {
        method: parts.method.to_string(),
        url,
        headers,
        body: body.to_vec(),
    };
    match app.worker_fetch(&node, req).await {
        Ok(resp) => {
            let mut b = Response::builder().status(resp.status);
            for (k, v) in &resp.headers {
                b = b.header(k, v);
            }
            b.body(Body::from(resp.body))
                .unwrap_or_else(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response())
        }
        Err(e) => {
            tracing::warn!("worker failed: {e:#}");
            (StatusCode::INTERNAL_SERVER_ERROR, format!("worker failed: {e:#}")).into_response()
        }
    }
}

pub fn internal_router(node: Arc<Node>) -> Router {
    Router::new()
        .route("/peer/dispatch", post(peer_dispatch))
        .route("/healthz", get(|| async { "ok" }))
        .route("/state", get(state))
        .route("/workflow/:name/:id", get(workflow_status))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(node)
}

/// Operator route behind `rcell workflows status`: a workflow instance's
/// status, read from its cell wherever it lives.
async fn workflow_status(
    State(node): State<Arc<Node>>,
    axum::extract::Path((name, id)): axum::extract::Path<(String, String)>,
) -> Response {
    use crate::types::{Event, Reply, Scope, WorkflowOp};
    let scope = Scope::Workflow { name, id };
    let key = format!("cells/{}/own.json", scope.key());
    match node.bucket.get(&key).await {
        Ok(Some(_)) => {}
        Ok(None) => return (StatusCode::NOT_FOUND, "workflow instance not found").into_response(),
        Err(e) => return (StatusCode::BAD_GATEWAY, format!("{e:#}")).into_response(),
    }
    match node.dispatch(scope, Event::Workflow { op: WorkflowOp::Status }, vec![]).await {
        Ok(Reply::Bytes { data }) => ([("content-type", "application/json")], data).into_response(),
        Ok(Reply::Error { message }) => (StatusCode::NOT_FOUND, message).into_response(),
        Ok(other) => (StatusCode::INTERNAL_SERVER_ERROR, format!("unexpected reply {other:?}")).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")).into_response(),
    }
}

async fn peer_dispatch(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    if node.is_fenced() {
        return (StatusCode::SERVICE_UNAVAILABLE, "fenced").into_response();
    }
    let (parts, body) = req.into_parts();
    let header = |n: &str| parts.headers.get(n).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let Ok(body) = axum::body::to_bytes(body, MAX_BODY).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !node.verify(&header("x-rcell-ts"), &header("x-rcell-sig"), "/peer/dispatch", &body) {
        return (StatusCode::UNAUTHORIZED, "bad peer signature").into_response();
    }
    let d: PeerDispatch = match serde_json::from_slice(&body) {
        Ok(d) => d,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    axum::Json(node.handle_peer(d).await).into_response()
}

async fn state(State(node): State<Arc<Node>>) -> Response {
    axum::Json(serde_json::json!({
        "node": node.cfg.node_id,
        "session": node.session,
        "advertise": node.cfg.advertise,
        "fenced": node.is_fenced(),
        "deployment": node.app().map(|a| a.version),
        "classes": node.app().map(|a| a.classes.clone()),
        "resident": node.resident().iter().map(|s| s.display()).collect::<Vec<_>>(),
    }))
    .into_response()
}
