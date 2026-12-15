use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use cytra::bucket::{Bucket, BucketOptions};
use cytra::engine::Engine;
use cytra::node::{Deployment, NodeConfig};
use cytra::types::{now_ms, NodeLease, OwnRecord, Scope};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// cytra: self-hosted, distributed actors written in Rust.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Args, Clone)]
struct BucketArgs {
    /// Fleet bucket: s3://NAME[/PREFIX]
    #[arg(long, env = "CYTRA_BUCKET")]
    bucket: String,
    /// S3-compatible endpoint (local-s3, R2, MinIO, ...). Omit for AWS.
    #[arg(long, env = "CYTRA_ENDPOINT")]
    endpoint: Option<String>,
    #[arg(long, env = "CYTRA_REGION")]
    region: Option<String>,
}

impl BucketArgs {
    fn open(&self) -> Result<Bucket> {
        Bucket::open(&BucketOptions {
            url: self.bucket.clone(),
            endpoint: self.endpoint.clone(),
            region: self.region.clone(),
        })
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a fleet node.
    Node {
        #[command(flatten)]
        bucket: BucketArgs,
        /// Public listener (the worker entry point).
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// Internal listener for peers and operators. Keep it private.
        #[arg(long, default_value = "127.0.0.1:8081")]
        internal_listen: SocketAddr,
        /// Address peers use to reach the internal listener.
        #[arg(long)]
        advertise: Option<String>,
        #[arg(long, env = "CYTRA_NODE")]
        node_id: Option<String>,
        #[arg(long, default_value = ".cytra/node")]
        data_dir: PathBuf,
        /// Node lease lifetime in milliseconds.
        #[arg(long, env = "CYTRA_TTL_MS", default_value_t = 10_000)]
        ttl_ms: u64,
        /// Evict a cell after this many idle seconds.
        #[arg(long, env = "CYTRA_IDLE_EVICT_S", default_value_t = 60)]
        idle_evict_s: u64,
        #[arg(long, env = "CYTRA_TICK_MS", default_value_t = 1000)]
        tick_ms: u64,
        #[command(flatten)]
        protocol: ProtocolArgs,
    },
    /// Run an application locally: an embedded S3 server, one node, and a
    /// rebuild + redeploy on every source change. No cloud, no Docker.
    Dev {
        /// Directory containing cytra.json (or the file itself).
        #[arg(default_value = ".")]
        path: PathBuf,
        #[arg(long, default_value_t = 9876)]
        port: u16,
        #[arg(long, default_value = "127.0.0.1")]
        host: std::net::IpAddr,
        /// Port for the embedded S3 server (0 = any free port).
        #[arg(long, default_value_t = 0)]
        s3_port: u16,
        /// Delete .cytra/dev before starting.
        #[arg(long)]
        clean: bool,
    },
    /// Build and publish the application to the fleet bucket.
    Deploy {
        #[arg(default_value = ".")]
        path: PathBuf,
        #[command(flatten)]
        bucket: BucketArgs,
        /// Skip the config's build command.
        #[arg(long)]
        no_build: bool,
    },
    /// Check the bucket (conditional writes, ranged reads) and every node.
    Diagnose {
        #[command(flatten)]
        bucket: BucketArgs,
    },
    /// List cells (actor instances, KV namespaces, D1 databases) in the bucket.
    Cells {
        #[command(flatten)]
        bucket: BucketArgs,
        /// Only this actor class.
        class: Option<String>,
    },
    /// Inspect workflow instances.
    Workflows {
        #[command(subcommand)]
        op: WorkflowsOp,
    },
    /// Read and write R2-binding objects directly in the bucket.
    R2 {
        #[command(subcommand)]
        op: R2Op,
    },
    /// Run SQL and migrations against a D1 database of a running fleet.
    D1 {
        #[command(subcommand)]
        op: D1Cmd,
    },
    /// Run the bundled local S3-compatible server.
    S3 {
        #[arg(long, default_value = ".local-s3")]
        data: PathBuf,
        #[arg(long, default_value = "127.0.0.1:9000")]
        listen: SocketAddr,
        #[arg(long = "create-bucket")]
        buckets: Vec<String>,
    },
}

#[derive(Subcommand)]
enum D1Cmd {
    /// Run SQL (one or more statements, one transaction) through a live node.
    Execute {
        /// The binding name from `d1_databases` (e.g. DB).
        binding: String,
        #[arg(long, conflicts_with = "file")]
        command: Option<String>,
        /// Read the SQL from a file.
        #[arg(long)]
        file: Option<PathBuf>,
        /// Print results as JSON.
        #[arg(long)]
        json: bool,
        /// Project directory (or cytra.json). Without one, the binding is
        /// looked up in the fleet's current deployment.
        #[arg(long, default_value = ".")]
        path: PathBuf,
        #[command(flatten)]
        bucket: BucketArgs,
    },
    /// Apply or list migrations.
    Migrations {
        #[command(subcommand)]
        op: MigrationsCmd,
    },
}

#[derive(Subcommand)]
enum MigrationsCmd {
    /// Apply every migration the database has not recorded, in order.
    Apply {
        binding: String,
        #[arg(long, default_value = ".")]
        path: PathBuf,
        #[command(flatten)]
        bucket: BucketArgs,
    },
}

#[derive(Subcommand)]
enum WorkflowsOp {
    /// Instances of the workflow bound as BINDING, with their owners.
    List {
        binding: String,
        #[command(flatten)]
        bucket: BucketArgs,
    },
    /// Status, output and steps of one instance (asks a live node).
    Status {
        binding: String,
        id: String,
        #[command(flatten)]
        bucket: BucketArgs,
    },
}

/// The coordination protocol's knobs (see docs/verification.md).
#[derive(clap::Args)]
struct ProtocolArgs {
    /// Followers per cell epoch for fleet durability (0: bucket proof only).
    #[arg(long, env = "CYTRA_FOLLOWERS", default_value_t = 1)]
    followers: usize,
    /// Restore paged (pages fault in on demand) above this many MiB.
    #[arg(long, env = "CYTRA_PAGED_RESTORE_MB", default_value_t = 64)]
    paged_restore_mb: u64,
    /// Snapshot a cell after this many frames.
    #[arg(long, env = "CYTRA_COMPACT_EVERY", default_value_t = 512)]
    compact_every: u64,
    /// Epoch GC leaves epochs younger than this many seconds.
    #[arg(long, env = "CYTRA_GC_GRACE_S", default_value_t = 60)]
    gc_grace_s: u64,
    /// Most resident cells (0: unlimited); the least recently used are shed.
    #[arg(long, env = "CYTRA_MAX_RESIDENT", default_value_t = 0)]
    max_resident: usize,
    /// Most MiB of actor memory (0: unlimited).
    #[arg(long, env = "CYTRA_MAX_MEMORY_MB", default_value_t = 0)]
    max_memory_mb: u64,
    /// Do not hand idle cells to less loaded nodes.
    #[arg(long)]
    no_rebalance: bool,
    /// Write spec traces of every protocol step here (everystate conform).
    #[arg(long, env = "CYTRA_TRACE_DIR")]
    trace_dir: Option<PathBuf>,
    /// Refuse application fetches and WebSocket dials to private addresses
    /// (loopback, RFC 1918, link-local, cloud metadata).
    #[arg(long, env = "CYTRA_DENY_PRIVATE_EGRESS")]
    deny_private_egress: bool,
}

impl ProtocolArgs {
    fn apply(&self, cfg: &mut NodeConfig) {
        cfg.followers = self.followers;
        cfg.paged_restore_bytes = self.paged_restore_mb << 20;
        cfg.compact_every = self.compact_every;
        cfg.gc_grace = Duration::from_secs(self.gc_grace_s);
        cfg.max_resident = self.max_resident;
        cfg.max_memory = self.max_memory_mb << 20;
        cfg.rebalance = !self.no_rebalance;
        cfg.trace_dir = self.trace_dir.clone();
        cfg.deny_private_egress = self.deny_private_egress;
    }
}

#[derive(Subcommand)]
enum R2Op {
    Put {
        bucket_name: String,
        key: String,
        #[arg(long)]
        path: PathBuf,
        #[command(flatten)]
        bucket: BucketArgs,
    },
    Get {
        bucket_name: String,
        key: String,
        #[command(flatten)]
        bucket: BucketArgs,
    },
    Ls {
        bucket_name: String,
        #[arg(default_value = "")]
        prefix: String,
        #[command(flatten)]
        bucket: BucketArgs,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "cytra=info,local_s3=warn".into()),
        )
        .init();
    match Cli::parse().cmd {
        Cmd::Node {
            bucket,
            listen,
            internal_listen,
            advertise,
            node_id,
            data_dir,
            ttl_ms,
            idle_evict_s,
            tick_ms,
            protocol,
        } => {
            let node_id = node_id.unwrap_or_else(default_node_id);
            let mut cfg = NodeConfig::new(node_id, data_dir);
            cfg.advertise = advertise.unwrap_or_default();
            cfg.ttl = Duration::from_millis(ttl_ms);
            cfg.idle_evict = Duration::from_secs(idle_evict_s);
            cfg.tick = Duration::from_millis(tick_ms);
            protocol.apply(&mut cfg);
            let running = cytra::start_node(cfg, bucket.open()?, Engine::new()?, listen, internal_listen).await?;
            eprintln!(
                "cytra node {} serving http://{} (internal {})",
                running.node.cfg.node_id, running.public_addr, running.internal_addr
            );
            tokio::signal::ctrl_c().await?;
            running.node.shutdown().await;
            Ok(())
        }
        Cmd::Dev { path, port, host, s3_port, clean } => dev(path, port, host, s3_port, clean).await,
        Cmd::Deploy { path, bucket, no_build } => {
            let (cfg, file) = cytra::deploy::find_config(&path)?;
            if !no_build {
                cytra::deploy::build(&cfg, &file)?;
            }
            let wasm = read_main(&cfg, &file)?;
            let dep = cytra::deploy::publish_app(&bucket.open()?, &Engine::new()?, cfg, &file, &wasm).await?;
            println!(
                "deployed {} version {} ({} bytes, {} assets)",
                dep.name,
                dep.version,
                wasm.len(),
                dep.assets.as_ref().map(|a| a.files.len()).unwrap_or(0)
            );
            Ok(())
        }
        Cmd::Diagnose { bucket } => diagnose(bucket.open()?).await,
        Cmd::Cells { bucket, class } => {
            let b = bucket.open()?;
            for (key, _) in b.list("cells/").await? {
                let Some(scope_key) = key.strip_prefix("cells/").and_then(|k| k.strip_suffix("/own.json")) else { continue };
                let Some(scope) = Scope::from_key(scope_key) else { continue };
                if !in_class(&scope, class.as_deref()) {
                    continue;
                }
                let rec = b.get_json::<OwnRecord>(&key).await?.map(|(r, _)| r);
                let owner = match &rec {
                    Some(r) if r.node.is_empty() => format!("released (epoch {})", r.epoch),
                    Some(r) => format!("{} (epoch {})", r.node, r.epoch),
                    None => "-".into(),
                };
                println!("{}\t{owner}", scope.display());
            }
            Ok(())
        }
        Cmd::Workflows { op } => workflows(op).await,
        Cmd::R2 { op } => match op {
            R2Op::Put { bucket_name, key, path, bucket } => {
                let data = std::fs::read(&path)?;
                bucket.open()?.put(&r2_key(&bucket_name, &key), data).await?;
                Ok(())
            }
            R2Op::Get { bucket_name, key, bucket } => {
                use std::io::Write;
                match bucket.open()?.get(&r2_key(&bucket_name, &key)).await? {
                    Some((b, _)) => std::io::stdout().write_all(&b)?,
                    None => bail!("no such object"),
                }
                Ok(())
            }
            R2Op::Ls { bucket_name, prefix, bucket } => {
                let base = r2_key(&bucket_name, "");
                for (k, size) in bucket.open()?.list(&format!("{base}{prefix}")).await? {
                    println!("{size}\t{}", &k[base.len()..]);
                }
                Ok(())
            }
        },
        Cmd::D1 { op } => d1_cli(op).await,
        Cmd::S3 { data, listen, buckets } => {
            let s3 = local_s3::LocalS3::new(&data)?;
            for b in &buckets {
                s3.create_bucket(b)?;
            }
            eprintln!("local-s3 serving {} on http://{listen}", data.display());
            s3.serve(listen).await
        }
    }
}

/// The D1 binding from the project config, or from the fleet's current
/// deployment when there is no project at `path`.
async fn d1_binding(bucket: &Bucket, path: &Path, binding: &str) -> Result<(cytra::config::D1Binding, Option<PathBuf>)> {
    let (cfg, file) = match cytra::deploy::find_config(path) {
        Ok((c, f)) => (c, Some(f)),
        Err(_) => match bucket.get_json::<Deployment>("deploy/current.json").await? {
            Some((d, _)) => (d.config, None),
            None => bail!("no cytra.json at {} and no deployment in the bucket", path.display()),
        },
    };
    let b = cfg
        .d1_binding(binding)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("no d1 database bound as {binding}"))?;
    Ok((b, file))
}

async fn d1_cli(op: D1Cmd) -> Result<()> {
    use cytra::types::{D1Op, Reply};
    match op {
        D1Cmd::Execute { binding, command, file, json, path, bucket } => {
            let b = bucket.open()?;
            let (db, _) = d1_binding(&b, &path, &binding).await?;
            let sql = match (command, file) {
                (Some(c), _) => c,
                (None, Some(f)) => std::fs::read_to_string(&f).with_context(|| format!("reading {}", f.display()))?,
                (None, None) => bail!("pass --command SQL or --file PATH"),
            };
            match cytra::d1::admin_dispatch(&b, db.identity(), D1Op::Exec { sql }).await? {
                Reply::D1Results { results } => {
                    if json {
                        let sets: Vec<_> = results
                            .iter()
                            .map(|r| {
                                let rows: Vec<serde_json::Map<String, serde_json::Value>> = r
                                    .rows
                                    .iter()
                                    .map(|row| r.columns.iter().cloned().zip(row.iter().map(|v| v.to_json())).collect())
                                    .collect();
                                serde_json::json!({ "results": rows, "meta": r.meta })
                            })
                            .collect();
                        println!("{}", serde_json::to_string_pretty(&sets)?);
                    } else {
                        print!("{}", cytra::d1::render(&results));
                        let changes: u64 = results.iter().map(|r| r.meta.changes).sum();
                        eprintln!("{} statement(s), {changes} row(s) changed", results.len());
                    }
                    Ok(())
                }
                Reply::Error { message } => bail!("{message}"),
                other => bail!("unexpected reply {other:?}"),
            }
        }
        D1Cmd::Migrations { op: MigrationsCmd::Apply { binding, path, bucket } } => {
            let b = bucket.open()?;
            let (db, file) = d1_binding(&b, &path, &binding).await?;
            let file = file.ok_or_else(|| anyhow::anyhow!("migrations need the project directory (cytra.json)"))?;
            let dir = file.parent().unwrap_or(Path::new(".")).join(db.migrations_dir());
            let identity = db.identity().to_string();
            let applied = cytra::d1::apply_migrations(&dir, |op| {
                let (b, identity) = (b.clone(), identity.clone());
                async move { cytra::d1::admin_dispatch(&b, &identity, op).await }
            })
            .await?;
            if applied.is_empty() {
                println!("No migrations to apply.");
            }
            for name in applied {
                println!("Applied {name}");
            }
            Ok(())
        }
    }
}

/// The workflow name a binding refers to in the current deployment.
async fn workflow_name(bucket: &Bucket, binding: &str) -> Result<String> {
    let Some((dep, _)) = bucket.get_json::<Deployment>("deploy/current.json").await? else {
        bail!("no deployment in the bucket");
    };
    match dep.config.workflow(binding) {
        Some(w) => Ok(w.name.clone()),
        None => bail!("the deployment has no workflow bound as {binding}"),
    }
}

async fn workflows(op: WorkflowsOp) -> Result<()> {
    match op {
        WorkflowsOp::List { binding, bucket } => {
            let b = bucket.open()?;
            let name = workflow_name(&b, &binding).await?;
            let prefix = format!("cells/workflow/{}/", cytra::types::enc(&name));
            for (key, _) in b.list(&prefix).await? {
                let Some(scope_key) = key.strip_prefix("cells/").and_then(|k| k.strip_suffix("/own.json")) else { continue };
                let Some(Scope::Workflow { id, .. }) = Scope::from_key(scope_key) else { continue };
                let owner = match b.get_json::<OwnRecord>(&key).await?.map(|(r, _)| r) {
                    Some(r) if r.node.is_empty() => format!("released (epoch {})", r.epoch),
                    Some(r) => format!("{} (epoch {})", r.node, r.epoch),
                    None => "-".into(),
                };
                println!("{id}\t{owner}");
            }
            Ok(())
        }
        WorkflowsOp::Status { binding, id, bucket } => {
            let b = bucket.open()?;
            let name = workflow_name(&b, &binding).await?;
            let http = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
            for (key, _) in b.list("nodes/").await? {
                let Some((lease, _)) = b.get_json::<NodeLease>(&key).await? else { continue };
                if lease.expires_ms <= now_ms() {
                    continue;
                }
                let url = format!(
                    "http://{}/workflow/{}/{}",
                    lease.advertise,
                    percent_encoding::utf8_percent_encode(&name, percent_encoding::NON_ALPHANUMERIC),
                    percent_encoding::utf8_percent_encode(&id, percent_encoding::NON_ALPHANUMERIC)
                );
                let path = url.trim_start_matches("http://").split_once('/').map(|(_, p)| format!("/{p}")).unwrap_or_default();
                let Ok(r) = signed_get(&http, &b, &lease.advertise, &path).await else { continue };
                let status = r.status();
                let body = r.text().await.unwrap_or_default();
                if status.is_success() {
                    let v: serde_json::Value = serde_json::from_str(&body)?;
                    println!("{}", serde_json::to_string_pretty(&v)?);
                    return Ok(());
                }
                bail!("{status}: {body}");
            }
            bail!("no live node answered (is the fleet running?)")
        }
    }
}

/// `cytra cells [CLASS]`: with a class, only that class's actors (not the
/// KV, D1, queue and workflow cells, which have no class).
fn in_class(scope: &Scope, class: Option<&str>) -> bool {
    match (class, scope) {
        (None, _) => true,
        (Some(want), Scope::Actor { class, .. }) => class == want,
        (Some(_), _) => false,
    }
}

fn r2_key(bucket: &str, key: &str) -> String {
    format!("r2/{}/{key}", cytra::types::enc(bucket))
}

fn default_node_id() -> String {
    let host = std::env::var("HOSTNAME")
        .ok()
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        })
        .unwrap_or_else(|| "node".into());
    format!("{host}-{}", &uuid::Uuid::new_v4().simple().to_string()[..6])
}

fn read_main(cfg: &cytra::config::AppConfig, file: &Path) -> Result<Vec<u8>> {
    let main = cfg.main_path(file);
    std::fs::read(&main).with_context(|| format!("reading component {}", main.display()))
}

async fn diagnose(bucket: Bucket) -> Result<()> {
    match bucket.self_test().await {
        Ok(()) => println!("ok bucket conditional write (create, reject-create, update, reject-stale) and ranged read"),
        Err(e) => bail!("bucket {} failed the storage test: {e:#}", bucket.name),
    }
    match bucket.get_json::<Deployment>("deploy/current.json").await? {
        Some((d, _)) => println!("ok deployment {} version {}", d.name, d.version),
        None => println!("-- no deployment"),
    }
    let http = reqwest::Client::builder().timeout(Duration::from_secs(3)).build()?;
    let mut failures = 0;
    for (key, _) in bucket.list("nodes/").await? {
        let Some((lease, _)) = bucket.get_json::<NodeLease>(&key).await? else { continue };
        if lease.expires_ms <= now_ms() {
            println!("-- node {} lease expired {}ms ago", lease.node, now_ms() - lease.expires_ms);
            continue;
        }
        match signed_get(&http, &bucket, &lease.advertise, "/state").await {
            Ok(r) if r.status().is_success() => {
                let s: serde_json::Value = r.json().await.unwrap_or_default();
                println!(
                    "ok node {} at {} deployment {} resident {}",
                    lease.node,
                    lease.advertise,
                    s["deployment"],
                    s["resident"].as_array().map(|a| a.len()).unwrap_or(0)
                );
            }
            Ok(r) => {
                failures += 1;
                println!("!! node {} at {} answered {}", lease.node, lease.advertise, r.status());
            }
            Err(e) => {
                failures += 1;
                println!("!! node {} at {} unreachable: {e}", lease.node, lease.advertise);
            }
        }
    }
    if failures > 0 {
        bail!("{failures} live node(s) failed the probe");
    }
    Ok(())
}

/// The newest modification time under the watched paths.
fn newest_mtime(root: &Path, paths: &[String]) -> std::time::SystemTime {
    fn walk(p: &Path, best: &mut std::time::SystemTime) {
        let Ok(meta) = std::fs::metadata(p) else { return };
        if meta.is_dir() {
            if let Ok(rd) = std::fs::read_dir(p) {
                for e in rd.flatten() {
                    walk(&e.path(), best);
                }
            }
        } else if let Ok(m) = meta.modified() {
            if m > *best {
                *best = m;
            }
        }
    }
    let mut best = std::time::UNIX_EPOCH;
    for p in paths {
        walk(&root.join(p), &mut best);
    }
    best
}

/// `cytra dev` applies every D1 binding's pending migrations.
async fn dev_migrate(node: &std::sync::Arc<cytra::Node>, cfg: &cytra::config::AppConfig, file: &Path) {
    for db in &cfg.d1_databases {
        let dir = cfg.resolve(file, db.migrations_dir());
        match cytra::d1::apply_migrations_local(node, db.identity(), &dir).await {
            Ok(applied) => {
                for name in applied {
                    eprintln!("  d1 {}: applied migration {name}", db.binding);
                }
            }
            Err(e) => eprintln!("  d1 {}: migrations failed: {e:#}", db.binding),
        }
    }
}

async fn dev(path: PathBuf, port: u16, host: std::net::IpAddr, s3_port: u16, clean: bool) -> Result<()> {
    let (cfg, file) = cytra::deploy::find_config(&path)?;
    let root = file.parent().unwrap_or(Path::new(".")).to_path_buf();
    let state = root.join(".cytra/dev");
    if clean {
        let _ = std::fs::remove_dir_all(&state);
    }
    std::fs::create_dir_all(&state)?;

    // 1. A local S3 server, embedded in this process.
    let s3 = local_s3::LocalS3::new(state.join("s3"))?;
    s3.create_bucket("cytra-dev")?;
    let s3_addr = s3.spawn(SocketAddr::new([127, 0, 0, 1].into(), s3_port)).await?;
    // The AWS builder reads these when no other credentials are set.
    if std::env::var("AWS_ACCESS_KEY_ID").is_err() {
        std::env::set_var("AWS_ACCESS_KEY_ID", "cytra");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "cytra-local-secret");
    }
    let bucket = Bucket::open(&BucketOptions {
        url: "s3://cytra-dev".into(),
        endpoint: Some(format!("http://{s3_addr}")),
        region: Some("us-east-1".into()),
    })?;
    let engine = Engine::new()?;

    // 2. Build and deploy.
    cytra::deploy::build(&cfg, &file)?;
    cytra::deploy::publish_app(&bucket, &engine, cfg.clone(), &file, &read_main(&cfg, &file)?).await?;

    // 3. One node.
    let mut ncfg = NodeConfig::new("dev", state.join("node"));
    ncfg.tick = Duration::from_millis(250);
    let running = cytra::start_node(
        ncfg,
        bucket.clone(),
        engine.clone(),
        SocketAddr::new(host, port),
        SocketAddr::new([127, 0, 0, 1].into(), 0),
    )
    .await?;
    eprintln!("\n  cytra dev: {}  ->  http://{}\n", cfg.name, running.public_addr);
    eprintln!("  local S3:  http://{s3_addr} (bucket cytra-dev, data in {})", state.join("s3").display());
    eprintln!("  internal:  http://{} (signed requests only; `cytra diagnose` reads /state)\n", running.internal_addr);
    dev_migrate(&running.node, &cfg, &file).await;

    // 4. Rebuild and redeploy on change (sources, assets, migrations).
    let watch_list = |cfg: &cytra::config::AppConfig| {
        let mut w = if cfg.watch.is_empty() {
            vec!["src".to_string(), "Cargo.toml".to_string(), "cytra.json".to_string()]
        } else {
            cfg.watch.clone()
        };
        w.extend(cfg.assets.iter().map(|a| a.directory.clone()));
        w.extend(cfg.d1_databases.iter().map(|d| d.migrations_dir().to_string()));
        w
    };
    let mut watch = watch_list(&cfg);
    let mut seen = newest_mtime(&root, &watch);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = tokio::time::sleep(Duration::from_millis(700)) => {}
        }
        let now = newest_mtime(&root, &watch);
        if now <= seen {
            continue;
        }
        seen = now;
        eprintln!("  change detected, rebuilding...");
        let result = async {
            let (cfg, file) = cytra::deploy::find_config(&path)?;
            cytra::deploy::build(&cfg, &file)?;
            let wasm = read_main(&cfg, &file)?;
            let d = cytra::deploy::publish_app(&bucket, &engine, cfg.clone(), &file, &wasm).await?;
            anyhow::Ok((d, cfg, file))
        }
        .await;
        match result {
            Ok((d, cfg, file)) => {
                eprintln!("  deployed version {} (state kept)", d.version);
                // Wait for the node to load it, then apply new migrations.
                for _ in 0..100 {
                    if running.node.app().map(|a| a.version) >= Some(d.version) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                dev_migrate(&running.node, &cfg, &file).await;
                watch = watch_list(&cfg);
                seen = newest_mtime(&root, &watch).max(seen);
            }
            Err(e) => eprintln!("  build failed, still serving the previous version: {e:#}"),
        }
    }
    running.node.shutdown().await;
    Ok(())
}

/// A GET to a node's internal listener, signed with the fleet secret
/// (`fleet/peer-auth.json`).
async fn signed_get(http: &reqwest::Client, bucket: &Bucket, addr: &str, path: &str) -> Result<reqwest::Response> {
    let (auth, _) = bucket
        .get_json::<cytra::node::PeerAuth>("fleet/peer-auth.json")
        .await?
        .ok_or_else(|| anyhow::anyhow!("fleet/peer-auth.json is missing (start a node first)"))?;
    let secret = hex::decode(auth.secret)?;
    let mut rb = http.get(format!("http://{addr}{path}"));
    for (k, v) in cytra::node::signed_headers(&secret, addr, path, b"") {
        rb = rb.header(k, v);
    }
    Ok(rb.send().await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cells_class_filter() {
        let section = Scope::actor("Section", "fl");
        let board = Scope::actor("Board", "main");
        let workflow = Scope::Workflow { name: "checkout".into(), id: "o-1".into() };
        let queue = Scope::Queue { name: "jobs".into() };
        assert!(in_class(&section, None) && in_class(&workflow, None));
        assert!(in_class(&section, Some("Section")));
        assert!(!in_class(&board, Some("Section")));
        assert!(!in_class(&workflow, Some("Section")));
        assert!(!in_class(&queue, Some("Section")));
    }
}
