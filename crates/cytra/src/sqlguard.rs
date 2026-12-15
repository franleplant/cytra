//! What application SQL may do, for actors (`storage::sql`) and D1.
//!
//! Enforced by SQLite itself, not by inspecting the text: an authorizer
//! installed while application SQL runs, a progress handler that interrupts
//! a statement past its time limit, and a limit on string and blob sizes
//! while application SQL runs. The host's own statements (alarms, the KV API, WebSocket
//! bookkeeping) run on the same connection without the authorizer.

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::Connection;
use std::time::{Duration, Instant};

/// Longest a single application statement may run.
pub const STATEMENT_TIME_LIMIT: Duration = Duration::from_secs(10);
/// Most rows one statement may return.
pub const MAX_ROWS: usize = 100_000;
/// Most bytes of values one statement may return.
pub const MAX_RESULT_BYTES: usize = 64 << 20;
/// Largest string or blob a value may hold.
pub const MAX_VALUE_BYTES: i32 = 16 << 20;
/// Longest SQL text of one application statement (checked by the caller:
/// a connection-wide `SQLITE_LIMIT_SQL_LENGTH` would also bound a whole
/// multi-statement batch, since SQLite checks the full remaining text on
/// each prepare).
pub const MAX_SQL_BYTES: usize = 100_000;

/// Pragmas application SQL may use (as Cloudflare D1, an allowlist).
const PRAGMAS: &[&str] = &[
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
    "foreign_keys",
    "defer_foreign_keys",
    "case_sensitive_like",
    "ignore_check_constraints",
    "recursive_triggers",
    "reverse_unordered_selects",
    "legacy_alter_table",
    "integrity_check",
    "quick_check",
    "optimize",
    "data_version",
    "page_count",
    "page_size",
    "freelist_count",
];

/// Virtual table modules application SQL may use.
const VTABLE_MODULES: &[&str] = &["fts3", "fts4", "fts5", "rtree"];

/// Tables only the host may touch.
pub fn reserved(table: &str) -> bool {
    let t = table.to_ascii_lowercase();
    t.starts_with("_litestream_") || t.starts_with("_cytra_")
}

/// The authorizer for application SQL.
pub fn authorize(ctx: AuthContext<'_>) -> Authorization {
    use AuthAction::*;
    let denied = match ctx.action {
        Transaction { .. } | Savepoint { .. } | Attach { .. } | Detach { .. } => true,
        CreateTempIndex { .. } | CreateTempTable { .. } | CreateTempTrigger { .. } | CreateTempView { .. } => true,
        // Full-text search and R-Tree, as Cloudflare D1 and Durable Object
        // SQLite offer; no other virtual table module.
        CreateVtable { table_name, module_name } | DropVtable { table_name, module_name } => {
            reserved(table_name) || !VTABLE_MODULES.contains(&module_name.to_ascii_lowercase().as_str())
        }
        Function { function_name } => function_name.eq_ignore_ascii_case("load_extension"),
        Pragma { pragma_name, .. } => !PRAGMAS.contains(&pragma_name.to_ascii_lowercase().as_str()),
        Read { table_name, .. }
        | Insert { table_name }
        | Update { table_name, .. }
        | Delete { table_name }
        | CreateTable { table_name, .. }
        | DropTable { table_name, .. }
        | AlterTable { table_name, .. } => {
            ALTERED.with(|a| a.borrow_mut().push(table_name.to_string()));
            reserved(table_name)
        }
        CreateIndex { table_name, .. } | DropIndex { table_name, .. } => reserved(table_name),
        CreateTrigger { table_name, .. } | DropTrigger { table_name, .. } => reserved(table_name),
        _ => false,
    };
    if denied {
        Authorization::Deny
    } else {
        Authorization::Allow
    }
}

/// Connection limits for every cell database connection.
pub fn configure(conn: &Connection) {
    conn.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0);
}

/// Run application SQL under the authorizer, the time limit and the value
/// size limit; all are removed afterwards, whatever `f` returns. The size
/// limit is not connection-wide: the host's own statements (a KV value up
/// to Cloudflare's 25 MiB, say) must not be bound by it.
pub fn guarded<T>(conn: &Connection, f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    // The authorizer sees only the old name of `ALTER TABLE .. RENAME TO`;
    // a rename into the reserved namespace is caught by comparing the
    // reserved tables before and after, and undone.
    ALTERED.with(|a| a.borrow_mut().clear());
    let before = reserved_tables(conn);
    let out = guarded_inner(conn, f);
    let altered: Vec<String> = ALTERED.with(|a| a.borrow_mut().drain(..).collect());
    if altered.is_empty() {
        return out;
    }
    let after = reserved_tables(conn);
    let new: Vec<&String> = after.iter().filter(|t| !before.contains(t)).collect();
    if new.is_empty() {
        return out;
    }
    for (name, old) in new.iter().zip(altered.iter()) {
        let _ = conn.execute_batch(&format!("ALTER TABLE \"{}\" RENAME TO \"{}\"", name.replace('"', "\"\""), old.replace('"', "\"\"")));
    }
    Err(format!("not authorized: table names starting with _cytra_ or _litestream_ are reserved ({})", new.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")))
}

thread_local! {
    /// Tables an application statement on this thread altered (old names).
    static ALTERED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn reserved_tables(conn: &Connection) -> Vec<String> {
    let Ok(mut stmt) = conn.prepare("SELECT name FROM sqlite_schema WHERE type = 'table'") else { return vec![] };
    let names = stmt.query_map([], |r| r.get::<_, String>(0));
    names.map(|it| it.filter_map(|n| n.ok()).filter(|n| reserved(n)).collect()).unwrap_or_default()
}

fn guarded_inner<T>(conn: &Connection, f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    /// Removes the guard when dropped, so a panic inside `f` cannot leave
    /// the authorizer on the host's own statements.
    struct Reset<'c> {
        conn: &'c Connection,
        length: i32,
    }
    impl Drop for Reset<'_> {
        fn drop(&mut self) {
            self.conn.progress_handler(0, None::<fn() -> bool>);
            self.conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, self.length);
            self.conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        }
    }
    conn.authorizer(Some(authorize));
    let _reset = Reset { conn, length: conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, MAX_VALUE_BYTES) };
    let deadline = Instant::now() + STATEMENT_TIME_LIMIT;
    conn.progress_handler(10_000, Some(move || Instant::now() > deadline));
    f()
}

/// A readable error for a refused or interrupted statement.
pub fn explain(e: rusqlite::Error) -> String {
    let m = e.to_string();
    if m.contains("not authorized") {
        format!(
            "{m}: application SQL cannot use BEGIN, COMMIT, ROLLBACK, SAVEPOINT, ATTACH, DETACH, \
             temporary tables, virtual tables other than fts3/fts4/fts5/rtree, load_extension(), \
             pragmas outside the allowlist, or the \
             host's _cytra_ and _litestream_ tables"
        )
    } else if m.contains("interrupted") {
        format!("statement stopped after {STATEMENT_TIME_LIMIT:?}")
    } else {
        m
    }
}

/// Exactly one statement: a tail after the first `;` is refused (SQLite
/// would otherwise ignore it silently).
pub fn single_statement<'c>(conn: &'c Connection, sql: &str) -> Result<rusqlite::Statement<'c>, String> {
    let mut batch = rusqlite::Batch::new(conn, sql);
    let first = batch.next().map_err(explain)?.ok_or("empty statement")?;
    if batch.next().map_err(explain)?.is_some() {
        return Err("one statement per call: the SQL has more than one".into());
    }
    Ok(first)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        configure(&c);
        c.execute_batch("CREATE TABLE _cytra_kv(k); CREATE TABLE t(x);").unwrap();
        c
    }

    fn run(c: &Connection, sql: &str) -> Result<(), String> {
        guarded(c, || {
            let mut s = single_statement(c, sql)?;
            let mut rows = s.raw_query();
            while rows.next().map_err(explain)?.is_some() {}
            Ok(())
        })
    }

    #[test]
    fn comments_do_not_hide_refused_statements() {
        let c = conn();
        c.execute_batch("BEGIN").unwrap();
        for sql in [
            "/**/COMMIT",
            "/**/ROLLBACK",
            "/* x */ ATTACH DATABASE '/tmp/x.db' AS x",
            "-- c\nPRAGMA journal_mode=DELETE",
            "PRAGMA query_only=1",
            "SELECT * FROM _cytra_kv",
            "DROP TABLE _cytra_kv",
            "CREATE TEMP TABLE z(a)",
        ] {
            assert!(run(&c, sql).is_err(), "{sql} was allowed");
        }
        assert!(run(&c, "SELECT * FROM t").is_ok());
        // Full-text search works; other virtual table modules do not.
        assert!(run(&c, "CREATE VIRTUAL TABLE docs USING fts5(body)").is_ok());
        assert!(run(&c, "INSERT INTO docs(body) VALUES ('hello world')").is_ok());
        assert!(run(&c, "SELECT * FROM docs WHERE docs MATCH 'hello'").is_ok());
        assert!(run(&c, "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1)").is_ok());
        assert!(run(&c, "CREATE VIRTUAL TABLE z USING dbstat").is_err());
        // A rename into the reserved namespace is refused and undone.
        assert!(run(&c, "CREATE TABLE mine(x)").is_ok());
        assert!(run(&c, "ALTER TABLE mine RENAME TO _cytra_evil").is_err());
        assert!(run(&c, "SELECT * FROM mine").is_ok());
        assert!(run(&c, "ALTER TABLE mine RENAME TO yours").is_ok());
        assert!(run(&c, "PRAGMA table_info(t)").is_ok());
        // The host's own statements are not guarded.
        assert!(c.execute("INSERT INTO _cytra_kv VALUES (1)", []).is_ok());
    }

    #[test]
    fn multiple_statements_runaway_queries_and_huge_values_are_refused() {
        let c = conn();
        assert!(run(&c, "CREATE TABLE a(x); CREATE TABLE b(x)").unwrap_err().contains("one statement"));
        assert!(run(&c, "SELECT zeroblob(1000000000)").is_err());
        let started = Instant::now();
        let e = run(&c, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c").unwrap_err();
        assert!(e.contains("stopped after"), "{e}");
        assert!(started.elapsed() < STATEMENT_TIME_LIMIT + Duration::from_secs(5));
    }
}
