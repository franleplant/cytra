//! `cytra deploy`: build, validate and publish a deployment to the bucket.

use crate::bucket::{Bucket, Cas};
use crate::config::AppConfig;
use crate::engine::Engine;
use crate::node::Deployment;
use crate::types::now_ms;
use anyhow::{anyhow, bail, Context, Result};
use sha2::Digest;
use std::path::Path;

/// Run the config's `build` command in the config's directory.
pub fn build(config: &AppConfig, config_path: &Path) -> Result<()> {
    let Some(cmd) = &config.build else { return Ok(()) };
    let dir = config_path.parent().unwrap_or(Path::new("."));
    let status = std::process::Command::new("sh")
        .arg("-c")
        .arg(cmd)
        .current_dir(dir)
        .status()
        .with_context(|| format!("running build command {cmd:?}"))?;
    if !status.success() {
        bail!("build command failed: {cmd}");
    }
    Ok(())
}

/// Publish an application from its project directory: upload the static
/// assets the config names (relative to `config_path`), then the component.
pub async fn publish_app(
    bucket: &Bucket,
    engine: &std::sync::Arc<Engine>,
    config: AppConfig,
    config_path: &Path,
    wasm: &[u8],
) -> Result<Deployment> {
    let assets = match &config.assets {
        Some(a) => Some(crate::assets::upload(bucket, &config.resolve(config_path, &a.directory)).await?),
        None => None,
    };
    publish_with_assets(bucket, engine, config, wasm, assets).await
}

/// Publish `wasm` with `config` as the fleet's next deployment. The component
/// is compiled and checked against the `cytra:app` world first, so a bad
/// build never reaches the nodes. A config with `assets` needs
/// [`publish_app`] or [`publish_with_assets`].
pub async fn publish(bucket: &Bucket, engine: &std::sync::Arc<Engine>, config: AppConfig, wasm: &[u8]) -> Result<Deployment> {
    if config.assets.is_some() {
        bail!("the config declares assets: publish it with publish_app");
    }
    publish_with_assets(bucket, engine, config, wasm, None).await
}

/// Publish with an already uploaded asset manifest.
pub async fn publish_with_assets(
    bucket: &Bucket,
    engine: &std::sync::Arc<Engine>,
    config: AppConfig,
    wasm: &[u8],
    assets: Option<crate::assets::AssetManifest>,
) -> Result<Deployment> {
    config.validate()?;
    if config.assets.is_some() != assets.is_some() {
        bail!("an asset manifest must accompany exactly the configs that declare assets");
    }
    let app = engine
        .load(0, wasm, config.clone())
        .await
        .context("the component failed validation")?;
    for w in &config.workflows {
        if !app.workflow_classes.contains(&w.class_name) {
            bail!(
                "workflow {} names class {:?}, which the component does not implement (it has {:?})",
                w.binding,
                w.class_name,
                app.workflow_classes
            );
        }
    }
    let sha = hex::encode(sha2::Sha256::digest(wasm));
    let wasm_key = format!("deploy-blobs/{sha}.wasm");
    if bucket.get(&wasm_key).await?.is_none() {
        bucket.put(&wasm_key, wasm.to_vec()).await?;
    }
    for _ in 0..10 {
        let current = bucket.get_json::<Deployment>("deploy/current.json").await?;
        let dep = Deployment {
            version: current.as_ref().map(|(d, _)| d.version + 1).unwrap_or(1),
            name: config.name.clone(),
            wasm_key: wasm_key.clone(),
            wasm_sha256: sha.clone(),
            config: config.clone(),
            created_ms: now_ms(),
            assets: assets.clone(),
        };
        let cas = match &current {
            None => bucket.create_json("deploy/current.json", &dep).await?,
            Some((_, etag)) => bucket.update_json("deploy/current.json", etag, &dep).await?,
        };
        if let Cas::Applied(_) = cas {
            bucket
                .put_json(&format!("deploy/history/{:010}.json", dep.version), &dep)
                .await?;
            tracing::info!(
                version = dep.version,
                classes = ?app.classes,
                assets = dep.assets.as_ref().map(|a| a.files.len()).unwrap_or(0),
                "deployed"
            );
            return Ok(dep);
        }
    }
    Err(anyhow!("deploy/current.json is contended"))
}

/// Load `cytra.json` from a path that is either the file or its directory.
pub fn find_config(path: &Path) -> Result<(AppConfig, std::path::PathBuf)> {
    let file = if path.is_dir() { path.join("cytra.json") } else { path.to_path_buf() };
    let cfg = AppConfig::load(&file)?;
    Ok((cfg, file))
}
