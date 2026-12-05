//! D1 databases: SQL databases reached through a binding.
//!
//! A D1 database is a host-implemented cell (`Scope::D1`), like a KV
//! namespace: its own SQLite file, replicated to the bucket, one owner
//! fleet-wide, every write acknowledged only after the bucket proof. This
//! module holds what runs inside that cell ([`run`]), the migration files
//! ([`read_migrations`]), and the operator path used by `rcell d1`
//! ([`admin_dispatch`]).

use crate::bucket::Bucket;
use crate::node::Node;
use crate::types::{now_ms, D1Meta, D1Op, D1Result, D1Statement, Event, NodeLease, Reply, Scope, SqlVal};
use anyhow::{anyhow, bail, Context, Result};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::types::{Value as SqlV, ValueRef};
use rusqlite::Connection;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// D1's limits: statement length, bound parameters, result rows.
const MAX_SQL_BYTES: usize = 100_000;
const MAX_PARAMS: usize = 100;
const MAX_ROWS: usize = 100_000;

/// The bookkeeping table, with wrangler's columns.
pub const MIGRATIONS_TABLE: &str = "d1_migrations";

// ---------------------------------------------------------------------------
// Inside the cell
// ---------------------------------------------------------------------------

/// Run one D1 operation on the database cell's connection. Returns the reply
/// and whether the database changed (then the cell makes it durable before
/// answering). A read-only operation never changes it, so it never uploads.
pub fn run(conn: &Connection, op: D1Op) -> (Reply, bool) {
    let out = match op {
        D1Op::Batch { statements } => in_transaction(conn, |c| {
            statements
                .iter()
                .map(|s| run_one(c, &s.sql, &s.params))
                .collect::<Result<Vec<_>, String>>()
                .map(|results| Reply::D1Results { results })
        }),
        D1Op::Exec { sql } => in_transaction(conn, |c| run_many(c, &sql).map(|results| Reply::D1Results { results })),
        D1Op::Migrate { name, sql } => in_transaction(conn, |c| {
            c.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS {MIGRATIONS_TABLE}(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE,
                    applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)"
            ))
            .map_err(|e| e.to_string())?;
            let seen: i64 = c
                .query_row(&format!("SELECT count(*) FROM {MIGRATIONS_TABLE} WHERE name = ?"), [&name], |r| r.get(0))
                .map_err(|e| e.to_string())?;
            if seen > 0 {
                return Ok(Reply::D1Migrated { applied: false });
            }
            run_many(c, &sql).map_err(|e| format!("migration {name}: {e}"))?;
            c.execute(&format!("INSERT INTO {MIGRATIONS_TABLE}(name) VALUES (?)"), [&name])
                .map_err(|e| e.to_string())?;
            Ok(Reply::D1Migrated { applied: true })
        }),
    };
    match out {
        Ok((reply, wrote)) => (reply, wrote),
        Err(message) => (Reply::Error { message }, false),
    }
}

/// What changes when a transaction writes: row changes, the schema cookie,
/// and the user version.
fn write_marks(c: &Connection) -> (i64, i64, i64) {
    let pragma = |p: &str| c.query_row(&format!("PRAGMA {p}"), [], |r| r.get::<_, i64>(0)).unwrap_or(0);
    (crate::engine::total_changes(c), pragma("schema_version"), pragma("user_version"))
}

fn in_transaction<T>(conn: &Connection, f: impl FnOnce(&Connection) -> Result<T, String>) -> Result<(T, bool), String> {
    let before = write_marks(conn);
    conn.execute_batch("BEGIN IMMEDIATE").map_err(|e| e.to_string())?;
    let out = f(conn);
    conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    match out {
        Ok(v) => {
            if let Err(e) = conn.execute_batch("COMMIT") {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e.to_string());
            }
            Ok((v, write_marks(conn) != before))
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Statements application SQL may not contain: the host owns the
/// transaction and the journal, and a database cannot reach other files.
fn authorize(ctx: AuthContext<'_>) -> Authorization {
    use AuthAction::*;
    let reserved = |t: &str| t.starts_with("_litestream_");
    let denied = match ctx.action {
        Transaction { .. } | Savepoint { .. } | Attach { .. } | Detach { .. } => true,
        CreateTempIndex { .. } | CreateTempTable { .. } | CreateTempTrigger { .. } | CreateTempView { .. } => true,
        Function { function_name } => function_name.eq_ignore_ascii_case("load_extension"),
        Pragma { pragma_name, .. } => matches!(
            pragma_name.to_ascii_lowercase().as_str(),
            "journal_mode" | "locking_mode" | "synchronous" | "wal_checkpoint" | "wal_autocheckpoint" | "writable_schema"
        ),
        Read { table_name, .. }
        | Insert { table_name }
        | Update { table_name, .. }
        | Delete { table_name }
        | CreateTable { table_name, .. }
        | DropTable { table_name, .. }
        | AlterTable { table_name, .. } => reserved(table_name),
        _ => false,
    };
    if denied {
        Authorization::Deny
    } else {
        Authorization::Allow
    }
}

fn sql_error(e: rusqlite::Error) -> String {
    let m = e.to_string();
    if m.contains("not authorized") {
        format!("{m}: D1 SQL cannot use BEGIN, COMMIT, ROLLBACK, SAVEPOINT, ATTACH, DETACH, load_extension(), temporary objects, journal pragmas, or _litestream_ tables")
    } else {
        m
    }
}

fn to_sqlite(v: &SqlVal) -> SqlV {
    match v {
        SqlVal::Null => SqlV::Null,
        SqlVal::Integer(i) => SqlV::Integer(*i),
        SqlVal::Real(f) => SqlV::Real(*f),
        SqlVal::Text(s) => SqlV::Text(s.clone()),
        SqlVal::Blob(b) => SqlV::Blob(b.clone()),
    }
}

/// Execute a prepared statement and collect its rows and meta.
fn execute(c: &Connection, stmt: &mut rusqlite::Statement<'_>, params: &[SqlVal]) -> Result<D1Result, String> {
    if params.len() > MAX_PARAMS {
        return Err(format!("too many bound parameters ({}; the limit is {MAX_PARAMS})", params.len()));
    }
    if params.len() != stmt.parameter_count() {
        return Err(format!(
            "wrong number of bound parameters: the statement takes {}, got {}",
            stmt.parameter_count(),
            params.len()
        ));
    }
    for (i, p) in params.iter().enumerate() {
        stmt.raw_bind_parameter(i + 1, to_sqlite(p)).map_err(sql_error)?;
    }
    let started = Instant::now();
    let changed_db = !stmt.readonly();
    let columns: Vec<String> = stmt.column_names().into_iter().map(String::from).collect();
    let before = crate::engine::total_changes(c);
    let mut out = Vec::new();
    {
        let mut rows = stmt.raw_query();
        while let Some(row) = rows.next().map_err(sql_error)? {
            if out.len() >= MAX_ROWS {
                return Err(format!("the result has more than {MAX_ROWS} rows"));
            }
            let mut vals = Vec::with_capacity(columns.len());
            for i in 0..columns.len() {
                vals.push(match row.get_ref(i).map_err(sql_error)? {
                    ValueRef::Null => SqlVal::Null,
                    ValueRef::Integer(i) => SqlVal::Integer(i),
                    ValueRef::Real(f) => SqlVal::Real(f),
                    ValueRef::Text(t) => SqlVal::Text(String::from_utf8_lossy(t).into_owned()),
                    ValueRef::Blob(b) => SqlVal::Blob(b.to_vec()),
                });
            }
            out.push(vals);
        }
    }
    let written = (crate::engine::total_changes(c) - before).max(0) as u64;
    Ok(D1Result {
        columns,
        rows: out,
        meta: D1Meta {
            changes: if written > 0 { c.changes() } else { 0 },
            last_row_id: if written > 0 { c.last_insert_rowid() } else { 0 },
            duration_ms: started.elapsed().as_secs_f64() * 1000.0,
            rows_written: written,
            changed_db,
        },
    })
}

/// A prepared statement: exactly one statement, with parameters.
fn run_one(c: &Connection, sql: &str, params: &[SqlVal]) -> Result<D1Result, String> {
    if sql.len() > MAX_SQL_BYTES {
        return Err(format!("the statement is longer than {MAX_SQL_BYTES} bytes"));
    }
    c.authorizer(Some(authorize));
    let mut batch = rusqlite::Batch::new(c, sql);
    let mut stmt = batch
        .next()
        .map_err(sql_error)?
        .ok_or_else(|| "the statement is empty".to_string())?;
    if batch.next().map_err(sql_error)?.is_some() {
        return Err("A prepared SQL statement must contain only one statement.".into());
    }
    let out = execute(c, &mut stmt, params);
    c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    out
}

/// Several statements without parameters, one result each.
fn run_many(c: &Connection, sql: &str) -> Result<Vec<D1Result>, String> {
    c.authorizer(Some(authorize));
    let mut results = Vec::new();
    let mut batch = rusqlite::Batch::new(c, sql);
    let out = loop {
        match batch.next() {
            Ok(Some(mut stmt)) => match execute(c, &mut stmt, &[]) {
                Ok(r) => results.push(r),
                Err(e) => break Err(e),
            },
            Ok(None) => break Ok(results),
            Err(e) => break Err(sql_error(e)),
        }
    };
    c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    out
}

// ---------------------------------------------------------------------------
// Migrations
// ---------------------------------------------------------------------------

/// The `.sql` files of a migrations directory, in wrangler's order (by the
/// numeric prefix of the name, e.g. `0001_init.sql`).
pub fn read_migrations(dir: &Path) -> Result<Vec<(String, String)>> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = e?.path();
        if path.extension().and_then(|x| x.to_str()) != Some("sql") || !path.is_file() {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow!("migration {} has a non-UTF-8 name", path.display()))?
            .to_string();
        let digits: String = name.chars().take_while(|c| c.is_ascii_digit()).collect();
        let n: u64 = digits
            .parse()
            .map_err(|_| anyhow!("migration {name:?} has no numeric prefix (expected e.g. 0001_init.sql)"))?;
        let sql = std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        out.push((n, name, sql));
    }
    out.sort();
    Ok(out.into_iter().map(|(_, n, s)| (n, s)).collect())
}

/// Apply every migration in `dir` to `database` through `dispatch`, in order.
/// Returns the names that were newly applied.
pub async fn apply_migrations<F, Fut>(dir: &Path, mut dispatch: F) -> Result<Vec<String>>
where
    F: FnMut(D1Op) -> Fut,
    Fut: std::future::Future<Output = Result<Reply>>,
{
    let mut applied = Vec::new();
    for (name, sql) in read_migrations(dir)? {
        match dispatch(D1Op::Migrate { name: name.clone(), sql }).await? {
            Reply::D1Migrated { applied: true } => applied.push(name),
            Reply::D1Migrated { applied: false } => {}
            Reply::Error { message } => bail!("{message}"),
            other => bail!("unexpected reply {other:?}"),
        }
    }
    Ok(applied)
}

/// Apply migrations through a node of this process (`rcell dev`, tests).
pub async fn apply_migrations_local(node: &Arc<Node>, database: &str, dir: &Path) -> Result<Vec<String>> {
    let scope = Scope::D1 { database: database.to_string() };
    apply_migrations(dir, |op| node.dispatch(scope.clone(), Event::D1 { op }, vec![])).await
}

// ---------------------------------------------------------------------------
// Operator access (`rcell d1`)
// ---------------------------------------------------------------------------

/// The internal route that runs a D1 operation on behalf of an operator. It
/// is signed with the fleet's peer secret, like peer dispatch, and forwards
/// to the database's owner.
pub const ADMIN_PATH: &str = "/admin/d1";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AdminRequest {
    pub database: String,
    pub op: D1Op,
}

/// Send `op` to a live node of the fleet, found through the node leases in
/// the bucket, the way `rcell diagnose` finds nodes. The CLI holds no
/// ownership logic: the node routes to the owner as for a worker's binding.
pub async fn admin_dispatch(bucket: &Bucket, database: &str, op: D1Op) -> Result<Reply> {
    let (auth, _) = bucket
        .get_json::<crate::node::PeerAuth>("fleet/peer-auth.json")
        .await?
        .ok_or_else(|| anyhow!("the fleet has no peer secret yet (no node has started)"))?;
    let secret = hex::decode(auth.secret)?;
    let body = serde_json::to_vec(&AdminRequest { database: database.to_string(), op })?;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(120)).build()?;
    let mut last_err = anyhow!("no live node in the fleet (run `rcell node`)");
    for (key, _) in bucket.list("nodes/").await? {
        let Some((lease, _)) = bucket.get_json::<NodeLease>(&key).await? else { continue };
        if lease.expires_ms <= now_ms() {
            continue;
        }
        let ts = now_ms().to_string();
        let sig = crate::node::sign(&secret, &ts, ADMIN_PATH, &body);
        let sent = http
            .post(format!("http://{}{ADMIN_PATH}", lease.advertise))
            .header("x-rcell-ts", &ts)
            .header("x-rcell-sig", sig)
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await;
        match sent {
            Ok(r) if r.status().is_success() => return Ok(r.json::<Reply>().await?),
            Ok(r) => {
                let status = r.status();
                last_err = anyhow!("node {} answered {status}: {}", lease.node, r.text().await.unwrap_or_default());
                // The node ran nothing when it refused; try another.
                if status != reqwest::StatusCode::SERVICE_UNAVAILABLE {
                    return Err(last_err);
                }
            }
            Err(e) if e.is_connect() => last_err = anyhow!("node {} unreachable: {e}", lease.node),
            Err(e) => return Err(anyhow!("lost the connection to node {}: {e}", lease.node)),
        }
    }
    Err(last_err)
}

/// Render results as tab-separated text (header line per result set).
pub fn render(results: &[D1Result]) -> String {
    let mut out = String::new();
    for (i, r) in results.iter().enumerate() {
        if r.columns.is_empty() {
            continue;
        }
        if i > 0 && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&r.columns.join("\t"));
        out.push('\n');
        for row in &r.rows {
            let cells: Vec<String> = row
                .iter()
                .map(|v| match v {
                    SqlVal::Null => "NULL".to_string(),
                    SqlVal::Text(s) => s.clone(),
                    other => other.to_json().to_string(),
                })
                .collect();
            out.push_str(&cells.join("\t"));
            out.push('\n');
        }
    }
    out
}

/// A statement list for a batch from plain SQL strings, for callers that
/// bind nothing.
pub fn statements(sqls: &[&str]) -> Vec<D1Statement> {
    sqls.iter().map(|s| D1Statement { sql: s.to_string(), params: vec![] }).collect()
}
