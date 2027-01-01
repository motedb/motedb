//! 🔴 0.18.9 — a database closed (or dropped) with a transaction still open
//! reopens without that transaction's changes — an `INSERT … ON CONFLICT DO
//! UPDATE` on a stored row used to survive it.
//!
//! ```sql
//! BEGIN;
//! INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v;
//! -- the handle is dropped here (close() runs: the transaction is rolled back)
//! -- reopened:
//! SELECT v FROM t WHERE id = 1;   -- 10, the stored value
//! ```
//!
//! The `DO UPDATE` of a stored row is one of the writes a transaction makes
//! to storage itself, with an undo delta. The undo replay of a close (and of
//! the API's `rollback_transaction`) restores a row only when storage holds
//! the transaction's snapshot or a value this executor wrote — anything else
//! is taken for a concurrent committer's and kept. This write was not
//! recorded as the executor's own, so the replay kept the uncommitted value
//! and the close's checkpoint made it durable. The SQL `ROLLBACK` replays
//! without that guard, so it was not affected.
//!
//! Close also rolls the transaction back through the engine now (the WAL's
//! rollback record, the coordinator's state), as `rollback_transaction` does,
//! instead of the undo replay and the context alone.
//!
//! Each script also runs on SQLite (with a ROLLBACK where the handle is
//! dropped); the table after the reopen must agree.

use motedb::types::Value;
use motedb::{Database, QueryResult};

fn setup() -> (tempfile::TempDir, Database, rusqlite::Connection) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)",
        "INSERT INTO t (id, v) VALUES (1, 10), (2, 20), (3, 30)",
    ] {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    (dir, db, conn)
}

fn run(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Integer(i) => i.to_string(),
                    Value::Null => "NULL".into(),
                    other => panic!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    use rusqlite::types::ValueRef;
    let mut st = conn.prepare(sql).unwrap();
    let n = st.column_count();
    let mut rs = st.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(r) = rs.next().unwrap() {
        let mut cells = Vec::with_capacity(n);
        for i in 0..n {
            cells.push(match r.get_ref(i).unwrap() {
                ValueRef::Null => "NULL".into(),
                ValueRef::Integer(i) => i.to_string(),
                ValueRef::Text(t) => String::from_utf8_lossy(t).to_string(),
                other => panic!("{other:?}"),
            });
        }
        out.push(cells);
    }
    out
}

const STATE: &str = "SELECT id FROM t ORDER BY id";
const V1: &str = "SELECT v FROM t WHERE id = 1";

/// `writes` run inside a transaction on both engines; then the MoteDB handle
/// goes away (`close()` when `explicit_close`, a plain drop otherwise) with
/// the transaction open, SQLite rolls back; the reopened table must agree
/// with SQLite's.
fn dropped_with_open_transaction(writes: &[&str], explicit_close: bool) -> Database {
    let (dir, db, conn) = setup();
    db.execute("BEGIN").unwrap();
    conn.execute_batch("BEGIN").unwrap();
    for sql in writes {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        conn.execute_batch(sql).unwrap();
    }
    conn.execute_batch("ROLLBACK").unwrap();
    if explicit_close {
        db.close().unwrap();
    }
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(run(&db, STATE), sqlite_rows(&conn, STATE));
    db
}

#[test]
fn do_update_of_a_stored_row() {
    let db = dropped_with_open_transaction(
        &["INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v"],
        false,
    );
    assert_eq!(run(&db, V1), vec![vec!["10".to_string()]]);
}

#[test]
fn do_update_then_explicit_close() {
    let db = dropped_with_open_transaction(
        &["INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1"],
        true,
    );
    assert_eq!(run(&db, V1), vec![vec!["10".to_string()]]);
}

#[test]
fn every_kind_of_write_in_the_open_transaction() {
    // the direct writes (DO UPDATE, INSERT OR REPLACE, a changed primary
    // key) and the buffered ones (an UPDATE, a DELETE, an INSERT)
    let db = dropped_with_open_transaction(
        &[
            "INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
            "INSERT OR REPLACE INTO t (id, v) VALUES (2, 299)",
            "UPDATE t SET id = 9 WHERE id = 3",
            "UPDATE t SET v = v + 1000 WHERE id = 2",
            "DELETE FROM t WHERE id = 9",
            "INSERT INTO t (id, v) VALUES (4, 40), (5, 50)",
            "INSERT INTO t (id, v) VALUES (5, 59) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
            "UPDATE t SET v = (SELECT COUNT(*) FROM t) WHERE id = 1",
        ],
        false,
    );
    assert_eq!(
        run(&db, "SELECT id, v FROM t ORDER BY id"),
        vec![
            vec!["1".to_string(), "10".into()],
            vec!["2".to_string(), "20".into()],
            vec!["3".to_string(), "30".into()],
        ]
    );
}

#[test]
fn a_committed_transaction_before_the_dropped_one_stays() {
    let (dir, db, conn) = setup();
    let db = db;
    db.execute("BEGIN").unwrap();
    conn.execute_batch("BEGIN").unwrap();
    let sql = "INSERT INTO t (id, v) VALUES (1, 11) ON CONFLICT (id) DO UPDATE SET v = excluded.v";
    db.execute(sql).unwrap();
    conn.execute_batch(sql).unwrap();
    db.execute("COMMIT").unwrap();
    conn.execute_batch("COMMIT").unwrap();
    // … and the next one is not committed
    db.execute("BEGIN").unwrap();
    conn.execute_batch("BEGIN").unwrap();
    let sql = "INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v";
    db.execute(sql).unwrap();
    conn.execute_batch(sql).unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    let want = vec![
        vec!["1".to_string(), "11".into()],
        vec!["2".to_string(), "20".into()],
        vec!["3".to_string(), "30".into()],
    ];
    assert_eq!(run(&db, "SELECT id, v FROM t ORDER BY id"), want);
    assert_eq!(sqlite_rows(&conn, "SELECT id, v FROM t ORDER BY id"), want);
}

#[test]
fn the_next_transaction_starts_cleanly() {
    let (dir, db, conn) = setup();
    let db = db;
    db.execute("BEGIN").unwrap();
    conn.execute_batch("BEGIN").unwrap();
    let sql = "INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v";
    db.execute(sql).unwrap();
    conn.execute_batch(sql).unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    // no transaction is active any more, and a new one works as usual
    db.execute("BEGIN").unwrap();
    conn.execute_batch("BEGIN").unwrap();
    for sql in [
        "INSERT INTO t (id, v) VALUES (1, 77) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        "INSERT INTO t (id, v) VALUES (4, 44)",
    ] {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    db.execute("COMMIT").unwrap();
    conn.execute_batch("COMMIT").unwrap();
    let got = run(&db, "SELECT id, v FROM t ORDER BY id");
    assert_eq!(got.first(), Some(&vec!["1".to_string(), "77".into()]));
    assert_eq!(got.len(), 4);
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(run(&db, "SELECT id, v FROM t ORDER BY id"), got);
}

#[test]
fn api_rollback_of_the_same_write() {
    // `rollback_transaction` replays the undo log with the same guard
    let (_dir, db, conn) = setup();
    let tid = db.begin_transaction().unwrap();
    conn.execute_batch("BEGIN").unwrap();
    let sql = "INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v";
    db.execute(sql).unwrap();
    conn.execute_batch(sql).unwrap();
    assert_eq!(run(&db, V1), vec![vec!["99".to_string()]]);
    db.rollback_transaction(tid).unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(run(&db, V1), vec![vec!["10".to_string()]]);
    assert_eq!(
        run(&db, "SELECT id, v FROM t ORDER BY id"),
        sqlite_rows(&conn, "SELECT id, v FROM t ORDER BY id")
    );
}

#[test]
fn sql_rollback_then_close_keeps_the_stored_value() {
    // the SQL ROLLBACK was not affected — it stays that way, also across a
    // reopen
    let (dir, db, conn) = setup();
    db.execute("BEGIN").unwrap();
    conn.execute_batch("BEGIN").unwrap();
    let sql = "INSERT INTO t (id, v) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v";
    db.execute(sql).unwrap();
    conn.execute_batch(sql).unwrap();
    db.execute("ROLLBACK").unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    assert_eq!(run(&db, V1), vec![vec!["10".to_string()]]);
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(run(&db, V1), vec![vec!["10".to_string()]]);
}
