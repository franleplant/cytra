use clap::Parser;
use std::net::SocketAddr;

/// A local S3-compatible server for developing and testing rcell offline.
#[derive(Parser)]
struct Args {
    /// Directory that holds the buckets.
    #[arg(long, default_value = ".local-s3")]
    data: std::path::PathBuf,
    /// Listen address. Keep it on loopback: signatures are not verified.
    #[arg(long, default_value = "127.0.0.1:9000")]
    listen: SocketAddr,
    /// Buckets to create at startup.
    #[arg(long = "bucket")]
    buckets: Vec<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let s3 = local_s3::LocalS3::new(&args.data)?;
    for b in &args.buckets {
        s3.create_bucket(b)?;
    }
    eprintln!(
        "local-s3 serving {} on http://{} (buckets: {})",
        args.data.display(),
        args.listen,
        if args.buckets.is_empty() { "-".into() } else { args.buckets.join(", ") }
    );
    s3.serve(args.listen).await
}
