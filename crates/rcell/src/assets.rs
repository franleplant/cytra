//! Static assets, following Cloudflare Workers Static Assets.
//!
//! `rcell deploy` uploads every file of `assets.directory` once, content
//! addressed (`deploy-assets/<sha256>`), and records a manifest (path → digest,
//! size, content type, ETag) in the deployment record. A node answers a
//! matching `GET` or `HEAD` before the worker runs (unless `run_worker_first`),
//! fetching bodies from the bucket into a bounded in-memory cache.
//!
//! `_headers` and `_redirects` at the top of the directory are parsed at
//! deploy time ([`rules`]) and stored in the manifest: redirects run before
//! the file lookup, and header rules apply to every asset response, from
//! the public listener and through the binding alike.

pub mod rules;

use crate::bucket::Bucket;
use crate::config::{AssetsConfig, HtmlHandling, NotFoundHandling};
use crate::types::{HttpReq, HttpResp};
use rules::{HeaderRule, RedirectRule, Redirected};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// The largest file `rcell deploy` accepts, as on Cloudflare.
pub const MAX_FILE_BYTES: u64 = 25 << 20;
/// Files the asset directory may hold that are never served.
const RESERVED: &[&str] = &["/_headers", "/_redirects", "/.assetsignore"];

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct AssetManifest {
    /// Keyed by the URL path, e.g. `/docs/index.html`.
    pub files: BTreeMap<String, AssetEntry>,
    /// The parsed `_redirects`, in file order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redirects: Vec<RedirectRule>,
    /// The parsed `_headers`, in file order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<HeaderRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AssetEntry {
    pub sha256: String,
    pub size: u64,
    /// `None` for an unknown extension: the response has no Content-Type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Strong ETag (quoted), derived from the digest.
    pub etag: String,
}

pub fn blob_key(sha256: &str) -> String {
    format!("deploy-assets/{sha256}")
}

/// Every servable file under `dir`, as (URL path, file path), sorted.
pub fn collect(dir: &Path) -> Result<Vec<(String, PathBuf)>> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<()> {
        for e in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
            let e = e?;
            let path = e.path();
            let ft = e.file_type()?;
            if ft.is_symlink() {
                bail!("assets: refusing the symbolic link {}", path.display());
            }
            if ft.is_dir() {
                walk(root, &path, out)?;
                continue;
            }
            if !ft.is_file() {
                bail!("assets: refusing the special file {}", path.display());
            }
            let rel = path.strip_prefix(root)?;
            let mut url = String::new();
            for c in rel.components() {
                let s = c
                    .as_os_str()
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("assets: {} has a non-UTF-8 name", path.display()))?;
                url.push('/');
                url.push_str(s);
            }
            if RESERVED.contains(&url.as_str()) {
                continue;
            }
            out.push((url, path));
        }
        Ok(())
    }
    if !dir.is_dir() {
        bail!("assets.directory {} is not a directory", dir.display());
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out)?;
    out.sort();
    Ok(out)
}

/// Parse `_redirects` and `_headers` at the top of `dir`, when present.
pub fn read_rules(dir: &Path) -> Result<(Vec<RedirectRule>, Vec<HeaderRule>)> {
    let read = |name: &str| -> Result<Option<String>> {
        let path = dir.join(name);
        let Ok(meta) = std::fs::symlink_metadata(&path) else { return Ok(None) };
        if !meta.is_file() {
            bail!("assets: {} is not a regular file", path.display());
        }
        if meta.len() > rules::MAX_FILE_BYTES as u64 {
            bail!("assets: {name} is {} bytes; the limit is {}", meta.len(), rules::MAX_FILE_BYTES);
        }
        let text = std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        Ok(Some(text))
    };
    let redirects = match read("_redirects")? {
        Some(t) => rules::parse_redirects(&t).context("assets: invalid _redirects")?,
        None => Vec::new(),
    };
    let headers = match read("_headers")? {
        Some(t) => rules::parse_headers(&t).context("assets: invalid _headers")?,
        None => Vec::new(),
    };
    Ok((redirects, headers))
}

/// Upload the bodies the bucket does not hold yet and build the manifest.
/// Invalid `_redirects` or `_headers` files fail before anything uploads.
pub async fn upload(bucket: &Bucket, dir: &Path) -> Result<AssetManifest> {
    let files = collect(dir)?;
    let (redirects, headers) = read_rules(dir)?;
    let existing: HashSet<String> = bucket
        .list("deploy-assets/")
        .await?
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    let mut manifest = AssetManifest { redirects, headers, ..Default::default() };
    let mut uploaded = 0usize;
    for (url, path) in files {
        let bytes = std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
        if bytes.len() as u64 > MAX_FILE_BYTES {
            bail!(
                "asset {url} is {} bytes; the limit is {MAX_FILE_BYTES} bytes",
                bytes.len()
            );
        }
        let sha = hex::encode(sha2::Sha256::digest(&bytes));
        let key = blob_key(&sha);
        if !existing.contains(&key) {
            bucket.put(&key, bytes.clone()).await?;
            uploaded += 1;
        }
        manifest.files.insert(
            url.clone(),
            AssetEntry {
                etag: format!("\"{sha}\""),
                sha256: sha,
                size: bytes.len() as u64,
                content_type: content_type(&url).map(String::from),
            },
        );
    }
    tracing::info!(
        files = manifest.files.len(),
        uploaded,
        redirects = manifest.redirects.len(),
        header_rules = manifest.headers.len(),
        "assets uploaded"
    );
    Ok(manifest)
}

/// The Content-Type for a path's extension, or `None` when unknown.
pub fn content_type(path: &str) -> Option<&'static str> {
    let ext = path.rsplit_once('.')?.1.to_ascii_lowercase();
    Some(match ext.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" | "cjs" => "text/javascript; charset=utf-8",
        "json" | "map" => "application/json",
        "webmanifest" => "application/manifest+json",
        "txt" => "text/plain; charset=utf-8",
        "md" => "text/markdown; charset=utf-8",
        "csv" => "text/csv; charset=utf-8",
        "xml" => "application/xml",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "wasm" => "application/wasm",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        _ => return None,
    })
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    /// Serve this manifest path.
    Asset(String),
    /// Redirect (307) to this canonical path.
    Redirect(String),
    NotFound,
}

/// Map a decoded request path to an asset, as Cloudflare's `html_handling`
/// does. `auto-trailing-slash` serves `/about` from `/about.html` and `/docs/`
/// from `/docs/index.html`, and redirects the other spellings to those.
pub fn resolve(m: &AssetManifest, handling: HtmlHandling, path: &str) -> Resolved {
    let exists = |p: &str| m.files.contains_key(p);
    if handling == HtmlHandling::None {
        return if exists(path) { Resolved::Asset(path.into()) } else { Resolved::NotFound };
    }
    // Redirect only to a destination that is not itself a file, so a
    // redirect can never loop.
    let redirect = |file: &str, dest: &str| -> Option<Resolved> {
        (!dest.is_empty() && exists(file) && !exists(dest)).then(|| Resolved::Redirect(dest.into()))
    };
    if let Some(base) = path.strip_suffix("/index") {
        if exists(path) {
            return Resolved::Asset(path.into());
        }
        if let Some(r) = redirect(&format!("{path}.html"), &format!("{base}/")) {
            return r;
        }
        if let Some(r) = redirect(&format!("{base}.html"), base) {
            return r;
        }
    } else if let Some(base) = path.strip_suffix("/index.html") {
        if let Some(r) = redirect(path, &format!("{base}/")) {
            return r;
        }
        if let Some(r) = redirect(&format!("{base}.html"), base) {
            return r;
        }
    } else if let Some(base) = path.strip_suffix('/') {
        let index = format!("{path}index.html");
        if exists(&index) {
            return Resolved::Asset(index);
        }
        if let Some(r) = redirect(&format!("{base}.html"), base) {
            return r;
        }
    } else if let Some(base) = path.strip_suffix(".html") {
        if let Some(r) = redirect(path, base) {
            return r;
        }
        if let Some(r) = redirect(&format!("{base}/index.html"), &format!("{base}/")) {
            return r;
        }
    }
    if exists(path) {
        return Resolved::Asset(path.into());
    }
    let html = format!("{path}.html");
    if exists(&html) {
        return Resolved::Asset(html);
    }
    if let Some(r) = redirect(&format!("{path}/index.html"), &format!("{path}/")) {
        return r;
    }
    Resolved::NotFound
}

/// The `not_found_handling` fallback for a miss: (asset path, status).
pub fn not_found_fallback(m: &AssetManifest, handling: NotFoundHandling, path: &str) -> Option<(String, u16)> {
    match handling {
        NotFoundHandling::None => None,
        NotFoundHandling::SinglePageApplication => {
            m.files.contains_key("/index.html").then(|| ("/index.html".to_string(), 200))
        }
        NotFoundHandling::NotFoundPage => {
            // The nearest 404.html, walking up from the request's directory.
            let mut dir = &path[..path.rfind('/').map(|i| i + 1).unwrap_or(0)];
            loop {
                let candidate = format!("{dir}404.html");
                if m.files.contains_key(&candidate) {
                    return Some((candidate, 404));
                }
                if dir.len() <= 1 {
                    return None;
                }
                let trimmed = &dir[..dir.len() - 1];
                dir = &trimmed[..trimmed.rfind('/').map(|i| i + 1).unwrap_or(0)];
            }
        }
    }
}

/// A request URL without its query and fragment: (target, query with its
/// `?`, or empty). The query is split off first, so a `://` inside it never
/// makes the URL look absolute.
fn split_query(url: &str) -> (&str, &str) {
    let url = url.split_once('#').map_or(url, |(u, _)| u);
    match url.find('?') {
        Some(i) => (&url[..i], &url[i..]),
        None => (url, ""),
    }
}

/// What follows `http://` or `https://` (any case) when `target` is an
/// absolute URL; `None` for an origin-form target such as `/a?b`.
fn strip_scheme(target: &str) -> Option<&str> {
    ["http://", "https://"].into_iter().find_map(|scheme| {
        target
            .get(..scheme.len())
            .filter(|p| p.eq_ignore_ascii_case(scheme))
            .map(|_| &target[scheme.len()..])
    })
}

/// The host a request names, lowercase and without a port: the URL's own
/// when it is absolute, otherwise the `Host` header.
fn request_host(req: &HttpReq) -> Option<String> {
    let authority = match strip_scheme(split_query(&req.url).0) {
        Some(after) => &after[..after.find('/').unwrap_or(after.len())],
        None => header(req, "host")?,
    };
    let authority = authority.rsplit_once('@').map(|(_, h)| h).unwrap_or(authority);
    let host = if let Some(v6) = authority.strip_prefix('[') {
        v6.split_once(']').map(|(h, _)| h).unwrap_or(v6)
    } else {
        authority
            .rsplit_once(':')
            .filter(|(_, port)| port.bytes().all(|b| b.is_ascii_digit()))
            .map(|(h, _)| h)
            .unwrap_or(authority)
    };
    (!host.is_empty()).then(|| host.to_ascii_lowercase())
}

/// The decoded path and the raw query (with its `?`) of a request URL,
/// which may be absolute (`http://` or `https://`).
fn split_url(url: &str) -> (String, String) {
    let (target, query) = split_query(url);
    let path = match strip_scheme(target) {
        Some(after) => after.find('/').map(|j| &after[j..]).unwrap_or("/"),
        None => target,
    };
    let query = query.to_string();
    let decoded = percent_encoding::percent_decode_str(path).decode_utf8_lossy().into_owned();
    let path = if decoded.starts_with('/') { decoded } else { format!("/{decoded}") };
    (path, query)
}

fn header<'a>(req: &'a HttpReq, name: &str) -> Option<&'a str> {
    req.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// Who is asking: the node's public listener, or the worker through the
/// binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caller {
    Public,
    Binding,
}

/// What the router decided, before any body is read.
#[derive(Debug, PartialEq, Eq)]
enum Plan {
    Serve { path: String, status: u16 },
    /// Answer `status` with this `Location`.
    Redirect { status: u16, location: String },
    Pass,
    NotFound,
}

/// A `_redirects` destination with the request's query (`?...`, or empty)
/// carried over, as Cloudflare does: a destination with a query of its own
/// keeps it instead. A fragment stays last.
fn keep_query(location: String, query: &str) -> String {
    if query.len() <= 1 {
        return location;
    }
    let (before, fragment) = location.split_at(location.find('#').unwrap_or(location.len()));
    match before.split_once('?') {
        Some((_, own)) if !own.is_empty() => location,
        Some((path, _)) => format!("{path}{query}{fragment}"),
        None => format!("{before}{query}{fragment}"),
    }
}

fn plan(cfg: &AssetsConfig, m: &AssetManifest, req: &HttpReq, host: Option<&str>, caller: Caller) -> Plan {
    let (path, query) = split_url(&req.url);
    // `_redirects` runs first, whether or not a file matches the path.
    let (lookup, rewritten) = match rules::redirect(&m.redirects, host, &path) {
        Some(Redirected::Location { status, location }) => {
            return Plan::Redirect { status, location: keep_query(location, &query) }
        }
        Some(Redirected::Rewrite(to)) => (to, true),
        None => (path, false),
    };
    match resolve(m, cfg.html_handling, &lookup) {
        Resolved::Asset(p) => Plan::Serve { path: p, status: 200 },
        Resolved::Redirect(to) => Plan::Redirect {
            status: 307,
            location: format!("{}{query}", rules::encode_local_path(&to)),
        },
        Resolved::NotFound => {
            // With a worker, a public miss falls back only for a browser
            // navigation; everything else goes to the worker (Cloudflare's
            // navigation-prefers-asset-serving behaviour). A 200 rewrite
            // to a missing asset always falls back, as in celld.
            let navigation = header(req, "sec-fetch-mode").is_some_and(|v| v.eq_ignore_ascii_case("navigate"));
            if caller == Caller::Binding || navigation || rewritten {
                if let Some((p, status)) = not_found_fallback(m, cfg.not_found_handling, &lookup) {
                    return Plan::Serve { path: p, status };
                }
            }
            match caller {
                Caller::Public => Plan::Pass,
                Caller::Binding => Plan::NotFound,
            }
        }
    }
}

/// Answer `req` from the assets. `Ok(None)` means the request belongs to the
/// worker.
pub async fn serve(
    bucket: &Bucket,
    cache: &AssetCache,
    cfg: &AssetsConfig,
    m: &AssetManifest,
    req: &HttpReq,
    caller: Caller,
) -> Result<Option<HttpResp>> {
    let method = req.method.to_ascii_uppercase();
    if method != "GET" && method != "HEAD" {
        return Ok(match caller {
            Caller::Public => None,
            Caller::Binding => Some(HttpResp {
                status: 405,
                headers: vec![("allow".into(), "GET, HEAD".into())],
                body: Vec::new(),
            }),
        });
    }
    let host = request_host(req);
    let (path, status) = match plan(cfg, m, req, host.as_deref(), caller) {
        Plan::Pass => return Ok(None),
        Plan::NotFound => return Ok(Some(HttpResp::text(404, "not found"))),
        Plan::Redirect { status, location } => {
            return Ok(Some(HttpResp {
                status,
                headers: vec![("location".into(), location)],
                body: Vec::new(),
            }))
        }
        Plan::Serve { path, status } => (path, status),
    };
    // Header rules match the requested path, not the file it resolved to.
    let requested = split_url(&req.url).0;
    let entry = &m.files[&path];
    let mut headers = vec![
        ("etag".to_string(), entry.etag.clone()),
        ("cache-control".to_string(), "public, max-age=0, must-revalidate".to_string()),
    ];
    if let Some(ct) = &entry.content_type {
        headers.push(("content-type".into(), ct.clone()));
    }
    rules::apply_headers(&m.headers, host.as_deref(), &requested, &mut headers);
    if status == 200 && header(req, "if-none-match").is_some_and(|v| etag_matches(v, &entry.etag)) {
        return Ok(Some(HttpResp { status: 304, headers, body: Vec::new() }));
    }
    let body = cache.get_or_fetch(bucket, &entry.sha256).await?;
    // The public listener drops a HEAD body itself and keeps the real
    // Content-Length; through the binding the body is simply empty.
    let body = if method == "HEAD" && caller == Caller::Binding { Vec::new() } else { body.to_vec() };
    Ok(Some(HttpResp { status, headers, body }))
}

/// `If-None-Match`: `*`, or a list of (possibly weak) tags.
fn etag_matches(header: &str, etag: &str) -> bool {
    let want = etag.trim_start_matches("W/");
    header
        .split(',')
        .map(str::trim)
        .any(|t| t == "*" || t.trim_start_matches("W/") == want)
}

// ---------------------------------------------------------------------------
// Cache
// ---------------------------------------------------------------------------

/// Asset bodies by digest, bounded by total bytes, least recently used out.
pub struct AssetCache {
    cap: usize,
    inner: Mutex<CacheInner>,
}

#[derive(Default)]
struct CacheInner {
    map: HashMap<String, (bytes::Bytes, u64)>,
    total: usize,
    clock: u64,
    hits: u64,
    misses: u64,
}

impl AssetCache {
    pub fn new(cap: usize) -> Self {
        AssetCache { cap, inner: Mutex::default() }
    }

    /// (entries, bytes, hits, misses).
    pub fn stats(&self) -> (usize, usize, u64, u64) {
        let g = self.inner.lock().unwrap();
        (g.map.len(), g.total, g.hits, g.misses)
    }

    fn get(&self, sha: &str) -> Option<bytes::Bytes> {
        let mut g = self.inner.lock().unwrap();
        g.clock += 1;
        let now = g.clock;
        let found = g.map.get_mut(sha).map(|(b, used)| {
            *used = now;
            b.clone()
        });
        if found.is_some() {
            g.hits += 1;
        } else {
            g.misses += 1;
        }
        found
    }

    fn insert(&self, sha: &str, body: bytes::Bytes) {
        // A body larger than a quarter of the cache would evict too much.
        if body.len() > self.cap / 4 {
            return;
        }
        let mut g = self.inner.lock().unwrap();
        if g.map.contains_key(sha) {
            return;
        }
        while g.total + body.len() > self.cap {
            let Some(oldest) = g.map.iter().min_by_key(|(_, (_, used))| *used).map(|(k, _)| k.clone()) else {
                break;
            };
            if let Some((b, _)) = g.map.remove(&oldest) {
                g.total -= b.len();
            }
        }
        g.clock += 1;
        let now = g.clock;
        g.total += body.len();
        g.map.insert(sha.to_string(), (body, now));
    }

    pub async fn get_or_fetch(&self, bucket: &Bucket, sha: &str) -> Result<bytes::Bytes> {
        if let Some(b) = self.get(sha) {
            return Ok(b);
        }
        let (body, _) = bucket
            .get(&blob_key(sha))
            .await?
            .ok_or_else(|| anyhow::anyhow!("asset body {sha} is missing from the bucket"))?;
        self.insert(sha, body.clone());
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(paths: &[&str]) -> AssetManifest {
        AssetManifest {
            redirects: Vec::new(),
            headers: Vec::new(),
            files: paths
                .iter()
                .map(|p| {
                    (
                        p.to_string(),
                        AssetEntry { sha256: String::new(), size: 0, content_type: None, etag: String::new() },
                    )
                })
                .collect(),
        }
    }

    #[test]
    fn auto_trailing_slash() {
        let m = manifest(&["/index.html", "/about.html", "/docs/index.html", "/style.css", "/a/404.html", "/404.html"]);
        let r = |p| resolve(&m, HtmlHandling::AutoTrailingSlash, p);
        assert_eq!(r("/"), Resolved::Asset("/index.html".into()));
        assert_eq!(r("/index.html"), Resolved::Redirect("/".into()));
        assert_eq!(r("/about"), Resolved::Asset("/about.html".into()));
        assert_eq!(r("/about.html"), Resolved::Redirect("/about".into()));
        assert_eq!(r("/about/"), Resolved::Redirect("/about".into()));
        assert_eq!(r("/docs"), Resolved::Redirect("/docs/".into()));
        assert_eq!(r("/docs/"), Resolved::Asset("/docs/index.html".into()));
        assert_eq!(r("/docs/index.html"), Resolved::Redirect("/docs/".into()));
        assert_eq!(r("/docs.html"), Resolved::Redirect("/docs/".into()));
        assert_eq!(r("/style.css"), Resolved::Asset("/style.css".into()));
        assert_eq!(r("/nope"), Resolved::NotFound);
        let n = |p| resolve(&m, HtmlHandling::None, p);
        assert_eq!(n("/"), Resolved::NotFound);
        assert_eq!(n("/about"), Resolved::NotFound);
        assert_eq!(n("/about.html"), Resolved::Asset("/about.html".into()));
    }

    #[test]
    fn not_found_page_is_the_nearest() {
        let m = manifest(&["/index.html", "/a/404.html", "/404.html"]);
        let f = |p| not_found_fallback(&m, NotFoundHandling::NotFoundPage, p);
        assert_eq!(f("/a/b/c"), Some(("/a/404.html".into(), 404)));
        assert_eq!(f("/a/x"), Some(("/a/404.html".into(), 404)));
        assert_eq!(f("/b/x"), Some(("/404.html".into(), 404)));
        assert_eq!(f("/x"), Some(("/404.html".into(), 404)));
        assert_eq!(
            not_found_fallback(&m, NotFoundHandling::SinglePageApplication, "/x/y"),
            Some(("/index.html".into(), 200))
        );
        assert_eq!(not_found_fallback(&m, NotFoundHandling::None, "/x"), None);
    }

    #[test]
    fn redirects_run_before_the_lookup() {
        let mut m = manifest(&["/index.html", "/about.html", "/people/ana.html", "/404.html"]);
        m.redirects = rules::parse_redirects(
            "/about /index.html 301\n/u/:id /people/:id 200\n/gone/* /missing/:splat 200\n",
        )
        .unwrap();
        let cfg = AssetsConfig {
            directory: "public".into(),
            binding: None,
            not_found_handling: NotFoundHandling::NotFoundPage,
            html_handling: HtmlHandling::AutoTrailingSlash,
            run_worker_first: false,
        };
        let req = |url: &str| HttpReq { method: "GET".into(), url: url.into(), headers: vec![], body: vec![] };
        let p = |url: &str| plan(&cfg, &m, &req(url), None, Caller::Public);
        // A redirect wins although /about.html exists, and keeps the
        // request's query (Cloudflare's asset worker does).
        assert_eq!(p("/about?x=1"), Plan::Redirect { status: 301, location: "/index.html?x=1".into() });
        assert_eq!(p("/about"), Plan::Redirect { status: 301, location: "/index.html".into() });
        // A 200 rewrite goes through html_handling to the file.
        assert_eq!(p("/u/ana"), Plan::Serve { path: "/people/ana.html".into(), status: 200 });
        // A rewrite to a missing asset gets the not-found page.
        assert_eq!(p("/gone/x"), Plan::Serve { path: "/404.html".into(), status: 404 });
        // No rule: the usual routing (a non-navigation miss is the worker's).
        assert_eq!(p("/nope"), Plan::Pass);
    }

    #[test]
    fn redirects_keep_the_query_unless_the_destination_has_one() {
        let k = |l: &str, q: &str| keep_query(l.to_string(), q);
        assert_eq!(k("/new", "?a=1"), "/new?a=1");
        assert_eq!(k("/new", ""), "/new");
        assert_eq!(k("/new", "?"), "/new");
        assert_eq!(k("/new?b=2", "?a=1"), "/new?b=2");
        assert_eq!(k("/new?", "?a=1"), "/new?a=1");
        assert_eq!(k("/new#top", "?a=1"), "/new?a=1#top");
        assert_eq!(k("/new?b=2#top", "?a=1"), "/new?b=2#top");
        assert_eq!(k("https://example.com/x", "?a=1"), "https://example.com/x?a=1");
    }

    #[test]
    fn html_handling_locations_are_encoded() {
        let m = manifest(&["/a b.html", "/caf\u{e9}/index.html", "/x\r\ny.html"]);
        let cfg = AssetsConfig {
            directory: "public".into(),
            binding: None,
            not_found_handling: NotFoundHandling::None,
            html_handling: HtmlHandling::AutoTrailingSlash,
            run_worker_first: false,
        };
        let req = |url: &str| HttpReq { method: "GET".into(), url: url.into(), headers: vec![], body: vec![] };
        let p = |url: &str| plan(&cfg, &m, &req(url), None, Caller::Public);
        assert_eq!(p("/a%20b.html?q=1"), Plan::Redirect { status: 307, location: "/a%20b?q=1".into() });
        assert_eq!(p("/caf%C3%A9"), Plan::Redirect { status: 307, location: "/caf%C3%A9/".into() });
        // A decoded CR LF never reaches the Location raw.
        assert_eq!(p("/x%0D%0Ay.html"), Plan::Redirect { status: 307, location: "/x%0D%0Ay".into() });
    }

    #[test]
    fn request_hosts() {
        let req = |url: &str, host: Option<&str>| HttpReq {
            method: "GET".into(),
            url: url.into(),
            headers: host.map(|h| vec![("Host".to_string(), h.to_string())]).unwrap_or_default(),
            body: vec![],
        };
        assert_eq!(request_host(&req("/x", Some("Example.COM:8080"))).as_deref(), Some("example.com"));
        assert_eq!(request_host(&req("https://a.example/x", Some("b.example"))).as_deref(), Some("a.example"));
        assert_eq!(request_host(&req("http://[::1]:80/", None)).as_deref(), Some("::1"));
        assert_eq!(request_host(&req("/x", None)), None);
        // A URL in the query does not make the request URL absolute.
        let q = req("/auth/callback?redirect_uri=https://evil.example/", Some("app.example"));
        assert_eq!(request_host(&q).as_deref(), Some("app.example"));
        assert_eq!(request_host(&req("HTTPS://A.example/x", None)).as_deref(), Some("a.example"));
        assert_eq!(request_host(&req("/x://y.example/", Some("h.example"))).as_deref(), Some("h.example"));
    }

    #[test]
    fn a_url_in_the_query_keeps_the_worker_route() {
        assert_eq!(
            split_url("/auth/callback?redirect_uri=https://example.com/"),
            ("/auth/callback".into(), "?redirect_uri=https://example.com/".into())
        );
        assert_eq!(split_url("/a://b/c"), ("/a://b/c".into(), String::new()));
        assert_eq!(split_url("/p#frag://x"), ("/p".into(), String::new()));
        // The request goes to the worker, not to index.html.
        let m = manifest(&["/index.html"]);
        let cfg = AssetsConfig {
            directory: "public".into(),
            binding: None,
            not_found_handling: NotFoundHandling::SinglePageApplication,
            html_handling: HtmlHandling::AutoTrailingSlash,
            run_worker_first: false,
        };
        let req = HttpReq {
            method: "GET".into(),
            url: "/auth/callback?redirect_uri=https://example.com/".into(),
            headers: vec![],
            body: vec![],
        };
        assert_eq!(plan(&cfg, &m, &req, None, Caller::Public), Plan::Pass);
    }

    #[test]
    fn urls_and_etags() {
        assert_eq!(split_url("/a%20b?x=1"), ("/a b".into(), "?x=1".into()));
        assert_eq!(split_url("https://h.example/p/q"), ("/p/q".into(), String::new()));
        assert_eq!(split_url("https://h.example"), ("/".into(), String::new()));
        assert!(etag_matches("\"x\"", "\"x\""));
        assert!(etag_matches("W/\"y\", \"x\"", "\"x\""));
        assert!(etag_matches("*", "\"x\""));
        assert!(!etag_matches("\"y\"", "\"x\""));
    }

    #[test]
    fn cache_is_bounded() {
        let c = AssetCache::new(100);
        c.insert("a", bytes::Bytes::from(vec![0; 20]));
        c.insert("b", bytes::Bytes::from(vec![0; 20]));
        assert!(c.get("a").is_some()); // a is now more recent than b
        for k in ["c", "d", "e", "f"] {
            c.insert(k, bytes::Bytes::from(vec![0; 20]));
        }
        let (n, total, _, _) = c.stats();
        assert!(total <= 100 && n <= 5, "{n} entries, {total} bytes");
        assert!(c.get("b").is_none(), "least recently used evicted first");
        c.insert("big", bytes::Bytes::from(vec![0; 60]));
        assert!(c.get("big").is_none(), "a body over a quarter of the cache is not kept");
    }
}
