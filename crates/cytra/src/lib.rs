//! cytra: self-hosted, distributed actors written in Rust.
//!
//! A from-scratch re-implementation of celld's architecture (Apache-2.0,
//! github.com/denoland/celld) where the application is a WebAssembly
//! component built from Rust instead of a JavaScript Worker bundle. The
//! fleet model is celld's: nodes share only an S3-compatible bucket, a
//! conditional write gives a node ownership of a cell under a fencing epoch,
//! each cell is a SQLite database replicated to the bucket as LTX (via the
//! vendored `celld-ltx` crate), and a write is acknowledged only once it is
//! durable in the bucket and the ownership record still names the writer.

pub mod assets;
pub mod body;
pub mod bucket;
pub mod cell;
pub mod cells;
pub mod config;
pub mod d1;
pub mod deploy;
pub mod egress;
pub mod engine;
pub mod follower;
pub mod node;
pub mod queue;
pub mod replica;
pub mod spectrace;
pub mod sqlguard;
pub mod server;
pub mod types;
pub mod ws;
pub mod ws_client;
pub mod workflow;

use anyhow::{Context, Result};
use std::net::SocketAddr;
use std::sync::Arc;

pub use bucket::{Bucket, BucketOptions};
pub use node::{Node, NodeConfig};

/// A running node with its two listeners.
pub struct Running {
    pub node: Arc<Node>,
    pub public_addr: SocketAddr,
    pub internal_addr: SocketAddr,
}

/// Bind both listeners (port 0 picks a free port), join the fleet and serve.
/// When `cfg.advertise` is empty, the internal listener's address is used.
pub async fn start_node(
    mut cfg: NodeConfig,
    bucket: Bucket,
    engine: Arc<engine::Engine>,
    listen: SocketAddr,
    internal_listen: SocketAddr,
) -> Result<Running> {
    let public = tokio::net::TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    let internal = tokio::net::TcpListener::bind(internal_listen)
        .await
        .with_context(|| format!("binding {internal_listen}"))?;
    let public_addr = public.local_addr()?;
    let internal_addr = internal.local_addr()?;
    if cfg.advertise.is_empty() {
        cfg.advertise = internal_addr.to_string();
    }
    // Peers can reach the internal listener as soon as the lease names it:
    // serve it before the deployment compiles, so a starting node answers
    // (refusing queue batches) instead of leaving requests in the backlog.
    let node = Node::join(cfg, bucket, engine).await?;
    let i = server::internal_router(node.clone());
    tokio::spawn(async move {
        if let Err(e) = axum::serve(internal, i).await {
            tracing::error!("internal listener stopped: {e}");
        }
    });
    node.finish_start().await;
    let p = server::public_router(node.clone());
    tokio::spawn(async move {
        if let Err(e) = axum::serve(public, p).await {
            tracing::error!("public listener stopped: {e}");
        }
    });
    Ok(Running {
        node,
        public_addr,
        internal_addr,
    })
}
