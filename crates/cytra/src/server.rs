//! The two listeners: the public one (every request goes to the worker entry
//! point) and the internal one (peer dispatch and operator routes). Keep the
//! internal listener on a private network, as with celld.
//!
//! Request bodies are streamed to the worker, and streamed responses are
//! sent as they are produced; neither listener buffers a body.

use crate::body::{self, BodyStream, SharedBody};
use crate::node::{Node, MAX_FRAME_HEAD};
use crate::types::{HttpReq, PeerDispatch, PeerReplyHead, PeerWsSend};
use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{FromRequestParts, State};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use futures_util::StreamExt;
use std::sync::Arc;

/// The response header an actor's accepted upgrade carries back to the edge.
pub const WS_ACCEPT_HEADER: &str = "x-cytra-websocket-accept";

/// Largest buffered peer request (`/peer/ws`).
const MAX_PEER_JSON: usize = 64 << 20;

pub fn public_router(node: Arc<Node>) -> Router {
    Router::new().fallback(public).with_state(node)
}

fn stream_of(body: Body) -> BodyStream {
    BodyStream::new(body.into_data_stream().map(|r| r.map_err(body::io_err)))
}

async fn public(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    if node.is_fenced() {
        return (StatusCode::SERVICE_UNAVAILABLE, "node is fenced").into_response();
    }
    let Some(app) = node.app() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "no deployment loaded (run `cytra deploy`)").into_response();
    };
    let (mut parts, body) = req.into_parts();
    // A WebSocket upgrade: register the connection now, so frames an actor
    // sends right after accepting wait for the socket instead of failing.
    let upgrade = if parts
        .headers
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
    {
        WebSocketUpgrade::from_request_parts(&mut parts, &()).await.ok()
    } else {
        None
    };
    let pending = upgrade.as_ref().map(|_| node.ws_offer());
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
        body: Vec::new(),
    };
    // Static assets answer before the worker (unless run_worker_first); an
    // upgrade request always goes to the worker.
    if upgrade.is_none() {
        if let (Some(cfg), Some(manifest)) = (&app.config.assets, &app.assets) {
            if !cfg.run_worker_first {
                match crate::assets::serve(&node.bucket, &node.asset_cache, cfg, manifest, &req, crate::assets::Caller::Public).await {
                    Ok(Some(resp)) => return to_response(resp),
                    Ok(None) => {}
                    // A body the bucket cannot supply never reaches the worker.
                    Err(e) => return (StatusCode::BAD_GATEWAY, format!("asset unavailable: {e:#}")).into_response(),
                }
            }
        }
    }
    let body = SharedBody::new(stream_of(body));
    let offer = pending.as_ref().map(|p| p.offer.clone());
    let out = match app.worker_fetch(&node, req, Some(body), offer).await {
        Ok(out) => out,
        Err(e) => {
            if let Some(p) = &pending {
                abandon(&node, &p.offer.conn);
            }
            tracing::warn!("worker failed: {e:#}");
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("worker failed: {e:#}")).into_response();
        }
    };
    if let (Some(upgrade), Some(pending)) = (upgrade, pending) {
        let conn = pending.offer.conn.clone();
        let accepted = out.resp.status == 101
            && out
                .resp
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case(WS_ACCEPT_HEADER) && *v == conn);
        match (accepted, out.ws_claim) {
            (true, Some(scope)) => {
                node.ws.bind(&conn, scope.clone());
                let (n1, n2, c2) = (node.clone(), node.clone(), conn.clone());
                return upgrade
                    .on_failed_upgrade(move |e| {
                        tracing::debug!("websocket upgrade failed: {e}");
                        abandon(&n2, &c2);
                    })
                    .on_upgrade(move |socket| crate::ws::run_socket(n1, scope, socket, pending))
                    .into_response();
            }
            (true, None) => {
                abandon(&node, &conn);
                return (StatusCode::INTERNAL_SERVER_ERROR, "websocket accepted outside this request").into_response();
            }
            (false, _) => abandon(&node, &conn),
        }
    } else if out.resp.status == 101 {
        return (StatusCode::INTERNAL_SERVER_ERROR, "status 101 without a websocket upgrade").into_response();
    }
    let mut b = Response::builder().status(out.resp.status);
    for (k, v) in &out.resp.headers {
        if !k.eq_ignore_ascii_case(WS_ACCEPT_HEADER) {
            b = b.header(k, v);
        }
    }
    let body = match out.body {
        Some(s) => Body::from_stream(s),
        None => Body::from(out.resp.body),
    };
    b.body(body)
        .unwrap_or_else(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response())
}

/// Forget a registered connection that will not be upgraded, and tell the
/// actor if it had accepted it.
fn abandon(node: &Arc<Node>, conn: &str) {
    if let Some(scope) = node.ws.abandon(conn) {
        let (node, conn) = (node.clone(), conn.to_string());
        tokio::spawn(async move {
            let ev = crate::types::Event::WsClose {
                conn,
                code: 1006,
                reason: "upgrade did not complete".into(),
                was_clean: false,
            };
            let _ = node.dispatch(scope, ev, vec![]).await;
        });
    }
}

fn to_response(resp: crate::types::HttpResp) -> Response {
    let mut b = Response::builder().status(resp.status);
    for (k, v) in &resp.headers {
        b = b.header(k, v);
    }
    b.body(Body::from(resp.body))
        .unwrap_or_else(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response())
}

pub fn internal_router(node: Arc<Node>) -> Router {
    Router::new()
        .route("/peer/dispatch", post(peer_dispatch))
        .route(crate::d1::ADMIN_PATH, post(admin_d1))
        .route("/peer/ws", post(peer_ws))
        .route("/peer/frame", post(peer_frame))
        .route("/peer/seal", post(peer_seal))
        .route("/peer/fetch", post(peer_fetch))
        .route("/peer/forget", post(peer_forget))
        .route("/peer/deliver", post(peer_deliver))
        .route("/healthz", get(|| async { "ok" }))
        .route("/state", get(state))
        .route("/workflow/:name/:id", get(workflow_status))
        .with_state(node)
}

/// Operator route behind `cytra workflows status`: a workflow instance's
/// status, read from its cell wherever it lives.
async fn workflow_status(
    State(node): State<Arc<Node>>,
    axum::extract::Path((name, id)): axum::extract::Path<(String, String)>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
) -> Response {
    use crate::types::{Event, Reply, Scope, WorkflowOp};
    if let Some(resp) = not_serving(&node) {
        return resp;
    }
    if !node.verify_headers(&headers, uri.path(), b"") {
        return (StatusCode::UNAUTHORIZED, "bad signature").into_response();
    }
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

/// Read and verify a signed JSON peer request.
async fn signed_json<T: serde::de::DeserializeOwned>(node: &Node, path: &str, req: Request<Body>) -> Result<T, Response> {
    if node.is_fenced() {
        return Err((StatusCode::SERVICE_UNAVAILABLE, "fenced").into_response());
    }
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, MAX_PEER_JSON).await else {
        return Err(StatusCode::BAD_REQUEST.into_response());
    };
    if !node.verify_headers(&parts.headers, path, &body) {
        return Err((StatusCode::UNAUTHORIZED, "bad peer signature").into_response());
    }
    serde_json::from_slice(&body).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()).into_response())
}

fn json_or_500<T: serde::Serialize>(r: anyhow::Result<T>) -> Response {
    match r {
        Ok(v) => axum::Json(v).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response(),
    }
}

/// Fleet durability: hold one frame for its owner (fsynced before the answer).
async fn peer_frame(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    use crate::follower::{FrameReq, FrameResp};
    use cytra_logic::fleet::Refusal;
    let r: FrameReq = match signed_json(&node, "/peer/frame", req).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    // Trace mode: the append and its step are one ordered event.
    let _order = match &node.spec_trace {
        Some(s) => Some(s.order.clone().lock_owned().await),
        None => None,
    };
    let res = tokio::task::block_in_place(|| node.follower.append(&r));
    json_or_500(res.map(|a| match a {
        Ok(a) => {
            if a.appended {
                if let Some(scope) = crate::types::Scope::from_key(&r.cell) {
                    let step = cytra_logic::trace::Step::new(
                        cytra_logic::trace::Action::StreamFrame { follower: node.cfg.node_id.clone() },
                        &r.owner,
                    );
                    node.trace(&scope, step);
                }
            }
            FrameResp::Held(a.end)
        }
        Err(Refusal::Sealed { .. }) => FrameResp::Sealed,
        Err(Refusal::Gap { end }) => FrameResp::Gap(end),
    }))
}

async fn peer_seal(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    let r: crate::follower::SealReq = match signed_json(&node, "/peer/seal", req).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    json_or_500(tokio::task::block_in_place(|| node.follower.seal(&r)))
}

async fn peer_fetch(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    let r: crate::follower::FetchReq = match signed_json(&node, "/peer/fetch", req).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    json_or_500(tokio::task::block_in_place(|| node.follower.fetch(&r)).map(|o| o.map(crate::types::Bytes64)))
}

async fn peer_forget(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    let r: crate::follower::ForgetReq = match signed_json(&node, "/peer/forget", req).await {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    json_or_500(tokio::task::block_in_place(|| node.follower.forget(&r)))
}

/// Run a queue batch another node leased (see `queue::spawn_delivery`).
/// Answers 200 once the batch has run (settled, or stopped when its lease
/// was lost), or 410 when it skipped the batch because its lease had
/// expired. Every refusal (503: still starting, another deployment version,
/// no consumer) comes before the batch starts, so the sender may run a
/// refused batch itself.
/// The batch runs in its own task: if the sender goes away, it still
/// finishes and settles.
async fn peer_deliver(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    let d: crate::queue::Delivery = match signed_json(&node, "/peer/deliver", req).await {
        Ok(d) => d,
        Err(resp) => return resp,
    };
    let app = match crate::queue::accept_delivery(&node, &d) {
        Ok(app) => app,
        Err(why) => return (StatusCode::SERVICE_UNAVAILABLE, why).into_response(),
    };
    match tokio::spawn(crate::queue::run_delivery(node.clone(), d, app, false)).await {
        Ok(crate::queue::Ran::Skipped) => {
            (StatusCode::from_u16(crate::queue::SKIPPED_STATUS).unwrap(), "lease expired, batch skipped").into_response()
        }
        _ => axum::Json(()).into_response(),
    }
}

/// 503 while the node is fenced or still starting (it has not loaded the
/// deployment): the sender treats it as not the owner and activates the
/// cell itself, instead of this node acquiring cells it cannot run yet.
fn not_serving(node: &Node) -> Option<Response> {
    if node.is_fenced() {
        return Some((StatusCode::SERVICE_UNAVAILABLE, "fenced").into_response());
    }
    if !node.is_serving() {
        return Some((StatusCode::SERVICE_UNAVAILABLE, "starting").into_response());
    }
    None
}

async fn peer_dispatch(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    if let Some(resp) = not_serving(&node) {
        return resp;
    }
    let (parts, body) = req.into_parts();
    let (head, rest) = match body::read_frame(stream_of(body), MAX_FRAME_HEAD).await {
        Ok(f) => f,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    if !node.verify_headers(&parts.headers, "/peer/dispatch", &head) {
        return (StatusCode::UNAUTHORIZED, "bad peer signature").into_response();
    }
    let d: PeerDispatch = match serde_json::from_slice(&head) {
        Ok(d) => d,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let body = d.stream.then(|| SharedBody::new(rest));
    let (outcome, stream) = node.handle_peer(d, body).await;
    let head = PeerReplyHead {
        outcome,
        stream: stream.is_some(),
    };
    match serde_json::to_vec(&head) {
        Ok(json) => Response::builder()
            .status(200)
            .header("content-type", "application/octet-stream")
            .body(Body::from_stream(body::frame(json, stream)))
            .unwrap_or_else(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn peer_ws(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    if node.is_fenced() {
        return (StatusCode::SERVICE_UNAVAILABLE, "fenced").into_response();
    }
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, MAX_PEER_JSON).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !node.verify_headers(&parts.headers, "/peer/ws", &body) {
        return (StatusCode::UNAUTHORIZED, "bad peer signature").into_response();
    }
    let send: PeerWsSend = match serde_json::from_slice(&body) {
        Ok(d) => d,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    axum::Json(node.ws_receive(send)).into_response()
}

/// `cytra d1`: run a D1 operation, routed to the database's owner. Signed
/// with the fleet secret like peer dispatch.
async fn admin_d1(State(node): State<Arc<Node>>, req: Request<Body>) -> Response {
    if let Some(resp) = not_serving(&node) {
        return resp;
    }
    let (parts, body) = req.into_parts();
    let Ok(body) = axum::body::to_bytes(body, MAX_PEER_JSON).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !node.verify_headers(&parts.headers, crate::d1::ADMIN_PATH, &body) {
        return (StatusCode::UNAUTHORIZED, "bad signature").into_response();
    }
    let r: crate::d1::AdminRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let scope = crate::types::Scope::D1 { database: r.database };
    match node.dispatch(scope, crate::types::Event::D1 { op: r.op }, vec![]).await {
        Ok(reply) => axum::Json(reply).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, format!("{e:#}")).into_response(),
    }
}

async fn state(State(node): State<Arc<Node>>, headers: axum::http::HeaderMap) -> Response {
    if !node.verify_headers(&headers, "/state", b"") {
        return (StatusCode::UNAUTHORIZED, "bad signature").into_response();
    }
    axum::Json(serde_json::json!({
        "node": node.cfg.node_id,
        "session": node.session,
        "advertise": node.cfg.advertise,
        "fenced": node.is_fenced(),
        "deployment": node.app().map(|a| a.version),
        "classes": node.app().map(|a| a.classes.clone()),
        "resident": node.resident().iter().map(|s| s.display()).collect::<Vec<_>>(),
        "websockets": node.ws.len(),
    }))
    .into_response()
}
